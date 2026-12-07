use std::collections::BTreeMap;
use std::sync::Arc;

use delta_kernel::arrow::datatypes::DataType;

use super::Kind;
use super::node::qualify;
use super::source;
use super::view::View;
use crate::lint::{Fact, Location, PathSegment, RawValue, Subject};

/// Prepared certainty and cached typed cells retain their original occurrence identities.
#[derive(Clone)]
pub(super) struct Handle {
    index: usize,
    entries: Arc<Vec<Entry>>,
}

struct Entry {
    fact: Fact<()>,
    view: Option<View>,
    object: bool,
    complete: bool,
    fields: BTreeMap<String, usize>,
    members: Vec<(String, usize)>,
    elements: Vec<usize>,
}

impl Handle {
    pub fn prepare_typed(source: &source::Node, view: Option<&View>) -> Self {
        let value = match &source.fact {
            Fact::Usable { value, .. } => Some(value),
            _ => None,
        };
        let mut entries = Vec::new();
        let index = append_source(&mut entries, value, qualify(&source.fact, |_| ()), view);
        Self {
            index,
            entries: Arc::new(entries),
        }
    }

    pub fn native(view: &View, origins: &[Location]) -> Self {
        let mut entries = Vec::new();
        let index = append_native(&mut entries, view, origins);
        Self {
            index,
            entries: Arc::new(entries),
        }
    }
    pub fn fact(&self) -> &Fact<()> {
        &self.entries[self.index].fact
    }
    pub fn view(&self) -> Option<&View> {
        self.entries[self.index].view.as_ref()
    }
    pub fn complete(&self) -> bool {
        self.entries[self.index].complete
    }
    pub fn object(&self) -> bool {
        self.entries[self.index].object
    }
    pub fn field(&self, key: &str) -> Option<Self> {
        self.entries[self.index].fields.get(key).map(|index| Self {
            index: *index,
            entries: self.entries.clone(),
        })
    }
    pub fn members(&self) -> Vec<(String, Self)> {
        self.entries[self.index]
            .members
            .iter()
            .map(|(key, index)| {
                (
                    key.clone(),
                    Self {
                        index: *index,
                        entries: self.entries.clone(),
                    },
                )
            })
            .collect()
    }
    pub fn elements(&self) -> Vec<Self> {
        self.entries[self.index]
            .elements
            .iter()
            .map(|index| Self {
                index: *index,
                entries: self.entries.clone(),
            })
            .collect()
    }
}

fn append_source(
    entries: &mut Vec<Entry>,
    value: Option<&RawValue>,
    fact: Fact<()>,
    view: Option<&View>,
) -> usize {
    let index = entries.len();
    let origins = fact.origins().to_vec();
    // Arrow JSON can coerce strings and fractional numbers into signed integer columns.
    let fact = if matches!(fact, Fact::Usable { .. })
        && matches!(view, Some(View::Arrow { array, .. })
            if matches!(array.data_type(), DataType::Int32 | DataType::Int64))
        && !value.is_some_and(|value| {
            matches!(value, RawValue::Null)
                || match (value, view) {
                    (RawValue::Number(number), Some(View::Arrow { array, .. })) => {
                        number.as_i64().is_some_and(|number| {
                            array.data_type() == &DataType::Int64 || i32::try_from(number).is_ok()
                        })
                    }
                    _ => false,
                }
        }) {
        Fact::Malformed {
            origins: origins.clone(),
        }
    } else {
        fact
    };
    let view = view.filter(|_| matches!(fact, Fact::Usable { .. }));
    entries.push(Entry {
        fact,
        view: view.cloned(),
        object: matches!(value, Some(RawValue::Object(_))),
        complete: false,
        fields: BTreeMap::new(),
        members: Vec::new(),
        elements: Vec::new(),
    });
    // Unprojected or ambiguous cells cannot supply semantic descendants.
    if view.is_none() {
        return index;
    }
    let expected_members = view.map(View::members).unwrap_or_default();
    let expected_elements = view.map(View::elements).unwrap_or_default();
    let member_count = expected_members.len();
    let element_count = expected_elements.len();
    match value {
        Some(RawValue::Object(members)) => {
            let mut typed: BTreeMap<String, Option<View>> = BTreeMap::new();
            for (key, view) in expected_members {
                typed
                    .entry(key)
                    .and_modify(|value| *value = None)
                    .or_insert(Some(view));
            }
            let mut counts = BTreeMap::new();
            for (key, _) in members {
                *counts.entry(key).or_insert(0) += 1;
            }
            for (key, value) in members {
                let unique = counts.get(key).copied() == Some(1);
                let located = child_origins(&origins, PathSegment::Key(key.clone()), unique);
                let certainty = if unique {
                    Fact::Usable {
                        value: (),
                        origins: located,
                    }
                } else {
                    Fact::Ambiguous { origins: located }
                };
                let typed = if unique {
                    typed.remove(key).flatten()
                } else {
                    None
                };
                let child = append_source(entries, Some(value), certainty, typed.as_ref());
                entries[index].members.push((key.clone(), child));
                entries[index].fields.insert(key.clone(), child);
            }
        }
        Some(RawValue::Array(values)) => {
            let typed = expected_elements;
            for (ordinal, value) in values.iter().enumerate() {
                let child = append_source(
                    entries,
                    Some(value),
                    Fact::Usable {
                        value: (),
                        origins: child_origins(&origins, PathSegment::Index(ordinal), true),
                    },
                    typed.get(ordinal),
                );
                entries[index].elements.push(child);
            }
        }
        _ => {}
    }
    complete_entry(entries, index, member_count, element_count);
    index
}

fn append_native(entries: &mut Vec<Entry>, view: &View, origins: &[Location]) -> usize {
    let index = entries.len();
    entries.push(Entry {
        fact: Fact::Usable {
            value: (),
            origins: origins.to_vec(),
        },
        view: Some(view.clone()),
        object: view.kind(Kind::Object),
        complete: false,
        fields: BTreeMap::new(),
        members: Vec::new(),
        elements: Vec::new(),
    });
    let members = view.members();
    let member_count = members.len();
    let elements = view.elements();
    let element_count = elements.len();
    let mut counts = BTreeMap::new();
    for (key, _) in &members {
        *counts.entry(key.as_str()).or_insert(0) += 1;
    }
    let mut fields = BTreeMap::new();
    for (key, member) in &members {
        let unique = counts.get(key.as_str()).copied() == Some(1);
        let located = child_origins(origins, PathSegment::Key(key.clone()), unique);
        let child = append_native(entries, member, &located);
        entries[index].members.push((key.clone(), child));
        if unique {
            fields.insert(key.clone(), child);
        } else {
            fields.entry(key.clone()).or_insert_with(|| {
                let mut origins = origins.to_vec();
                for origin in &mut origins {
                    origin.unique = false;
                    origin.span = None;
                }
                let ambiguous = entries.len();
                entries.push(Entry {
                    fact: Fact::Ambiguous { origins },
                    view: None,
                    object: false,
                    complete: false,
                    fields: BTreeMap::new(),
                    members: Vec::new(),
                    elements: Vec::new(),
                });
                ambiguous
            });
        }
    }
    entries[index].fields = fields;
    for (ordinal, element) in elements.iter().enumerate() {
        let located = child_origins(origins, PathSegment::Index(ordinal), true);
        let child = append_native(entries, element, &located);
        entries[index].elements.push(child);
    }
    complete_entry(entries, index, member_count, element_count);
    index
}

fn child_origins(origins: &[Location], segment: PathSegment, unique: bool) -> Vec<Location> {
    origins
        .iter()
        .map(|origin| {
            let mut origin = origin.clone();
            origin.path.push(segment.clone());
            origin.span = None;
            origin.unique &= unique;
            origin
        })
        .collect()
}
fn child_subject(
    subject: &Subject,
    segment: PathSegment,
    ordinal: Option<usize>,
    unique: bool,
) -> Subject {
    match subject {
        Subject::Occurrence(evidence) => {
            let mut evidence = evidence.clone();
            evidence.origin.path.push(segment);
            evidence.origin.span = None;
            evidence.origin.unique &= unique;
            if let Some(ordinal) = ordinal {
                evidence.ordinals.push(ordinal);
            }
            Subject::Occurrence(evidence)
        }
        Subject::ActionField { action, path } => {
            let mut path = path.clone();
            path.push(segment);
            Subject::ActionField {
                action: action.clone(),
                path,
            }
        }
        Subject::MetadataField(path) => {
            let mut path = path.clone();
            path.push(segment);
            Subject::MetadataField(path)
        }
        _ => Subject::MetadataField(vec![segment]),
    }
}
pub(super) fn missing_subject(subject: &Subject, key: &str) -> Subject {
    match subject {
        Subject::Occurrence(action) => Subject::ActionField {
            action: action.clone(),
            path: vec![PathSegment::Key(key.into())],
        },
        _ => child_subject(subject, PathSegment::Key(key.into()), None, true),
    }
}

pub(super) fn embedded_subject(subject: &Subject) -> Subject {
    child_subject(subject, PathSegment::Embedded, None, true)
}

fn complete_entry(entries: &mut [Entry], index: usize, members: usize, elements: usize) {
    let entry = &entries[index];
    let complete = matches!(entry.fact, Fact::Usable { .. })
        && entry.view.is_some()
        && entry.members.len() == members
        && entry.elements.len() == elements
        && entry
            .members
            .iter()
            .all(|(_, child)| entries[*child].complete)
        && entry.elements.iter().all(|child| entries[*child].complete)
        && entry
            .fields
            .values()
            .all(|child| matches!(entries[*child].fact, Fact::Usable { .. }));
    entries[index].complete = complete;
}
