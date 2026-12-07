use std::collections::BTreeMap;
use std::sync::Arc;

use super::qualification::{self, Handle};
use super::source;
use super::view::View;
use super::{Disposition, Fact, PathSegment, Subject};
use crate::lint::rules::RuleRun;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::lint) enum Kind {
    String,
    Integer,
    Boolean,
    Object,
    Array,
}

/// Parsed documents are prepared once, before any semantic evaluator runs.
#[derive(Clone)]
pub(super) struct Document {
    pub fact: Fact<View>,
    pub qualification: Handle,
    pub subject: Subject,
}

pub(super) type Documents = Arc<BTreeMap<Subject, Document>>;

#[derive(Clone)]
pub(in crate::lint) struct Value {
    pub view: View,
    pub(super) qualification: Option<Handle>,
    pub(super) documents: Documents,
}

/// A qualified typed cell and its original occurrence identity.
#[derive(Clone)]
pub(in crate::lint) struct Node {
    pub fact: Fact<Value>,
    pub subject: Subject,
}

impl Node {
    /// Qualifies a standard-reader projection against its original JSON document.
    pub(in crate::lint) fn from_document(
        array: delta_kernel::arrow::array::ArrayRef,
        row: usize,
        original: &crate::lint::RawValue,
        origin: crate::lint::Location,
    ) -> Option<Self> {
        let view = View::arrow(array, row)?;
        let source = source::Node {
            fact: Fact::Usable {
                value: original.clone(),
                origins: vec![origin.clone()],
            },
            subject: Subject::Occurrence(crate::lint::EvidenceRef {
                origin,
                ordinals: Vec::new(),
            }),
        };
        Some(Self::present(view, source, Arc::default()))
    }

    /// Qualifies an original typed action without replacing its source occurrence identity.
    pub(in crate::lint) fn from_original(
        array: delta_kernel::arrow::array::ArrayRef,
        row: usize,
        action: &crate::lint::ActionOccurrence,
    ) -> Option<Self> {
        let view = View::arrow(array, row)?;
        Some(Self::present(
            view,
            source::Node::action(action),
            Arc::default(),
        ))
    }

    /// Qualifies an artifact cell at its real row location, without inventing JSON spans.
    pub(in crate::lint) fn from_arrow(
        array: delta_kernel::arrow::array::ArrayRef,
        row: usize,
        origin: crate::lint::Location,
    ) -> Option<Self> {
        let view = View::arrow(array, row)?;
        let qualification = Handle::native(&view, std::slice::from_ref(&origin));
        Some(Self {
            fact: Fact::Usable {
                value: Value {
                    view,
                    qualification: Some(qualification),
                    documents: Arc::default(),
                },
                origins: vec![origin.clone()],
            },
            subject: Subject::Occurrence(crate::lint::EvidenceRef {
                origin,
                ordinals: Vec::new(),
            }),
        })
    }

    pub(super) fn present(view: View, source: source::Node, documents: Documents) -> Self {
        let subject = source.subject.clone();
        let qualification = Handle::prepare_typed(&source, Some(&view));
        let fact = qualify(&source.fact, |_| Value {
            view,
            qualification: Some(qualification),
            documents,
        });
        Self { fact, subject }
    }

    pub fn clock(value: i64, origins: Vec<crate::lint::Location>, subject: Subject) -> Self {
        Self {
            fact: Fact::Usable {
                value: Value {
                    view: View::Clock(value),
                    qualification: None,
                    documents: Arc::default(),
                },
                origins,
            },
            subject,
        }
    }

    pub fn value(&self) -> Option<&Value> {
        match &self.fact {
            Fact::Usable { value, .. } => Some(value),
            _ => None,
        }
    }

    /// Attaches a prepared document while retaining the action's original typed qualification.
    pub(in crate::lint) fn with_document(mut self, key: Subject, document: &Self) -> Self {
        if let Fact::Usable { value, .. } = &mut self.fact {
            let qualification = document
                .value()
                .and_then(|value| value.qualification.clone())
                .or_else(|| value.qualification.clone());
            if let Some(qualification) = qualification {
                if let Some(nested) = document.value() {
                    // Other cache entries belong to the caller, not to this source document.
                    Arc::make_mut(&mut value.documents).extend(
                        nested
                            .documents
                            .iter()
                            .filter(|(key, _)| {
                                let Subject::Occurrence(evidence) = key else {
                                    return false;
                                };
                                document.origins().iter().any(|parent| {
                                    evidence.origin.source == parent.source
                                        && evidence.origin.path.len() > parent.path.len()
                                        && evidence.origin.path.starts_with(&parent.path)
                                })
                            })
                            .map(|(key, document)| (key.clone(), document.clone())),
                    );
                }
                Arc::make_mut(&mut value.documents).insert(
                    key,
                    Document {
                        fact: qualify(&document.fact, |value| value.view.clone()),
                        qualification,
                        subject: document.subject.clone(),
                    },
                );
            }
        }
        self
    }

    pub(in crate::lint) fn document(&self, key: &Subject) -> Option<Self> {
        let value = self.value()?;
        let document = value.documents.get(key)?;
        Some(Self {
            fact: qualify(&document.fact, |view| Value {
                view: view.clone(),
                qualification: Some(document.qualification.clone()),
                documents: value.documents.clone(),
            }),
            subject: document.subject.clone(),
        })
    }

    pub(in crate::lint) fn documents(&self) -> Vec<Self> {
        self.value()
            .map(|value| {
                value
                    .documents
                    .keys()
                    .filter_map(|key| self.document(key))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Shares prepared child documents with an enclosing typed collection.
    pub(in crate::lint) fn with_documents_from(mut self, other: &Self) -> Self {
        if let Some(other) = other.value()
            && let Fact::Usable { value, .. } = &mut self.fact
        {
            Arc::make_mut(&mut value.documents).extend(
                other
                    .documents
                    .iter()
                    .map(|(key, document)| (key.clone(), document.clone())),
            );
        }
        self
    }

    /// Represents a decoded partition scalar at the actual serialized value's origin.
    pub(in crate::lint) fn parsed_scalar(&self, scalar: delta_kernel::expressions::Scalar) -> Self {
        let view = View::Scalar(scalar);
        let qualification = Handle::native(&view, self.origins());
        Self {
            fact: qualify(&self.fact, |_| Value {
                view,
                qualification: Some(qualification),
                documents: Arc::default(),
            }),
            subject: self.subject.clone(),
        }
    }

    pub(in crate::lint) fn scalar(&self) -> Option<delta_kernel::expressions::Scalar> {
        self.value()?.view.scalar()
    }
    /// Borrows a canonical struct only when its complete source subtree is qualified.
    pub fn struct_type(&self) -> Option<&delta_kernel::schema::StructType> {
        let value = self.value()?;
        value
            .qualification
            .as_ref()
            .filter(|handle| handle.complete())?;
        let View::Kernel(super::kernel_view::KernelView::Type(data_type)) = &value.view else {
            return None;
        };
        let delta_kernel::schema::DataType::Struct(schema) = data_type.as_ref() else {
            return None;
        };
        Some(schema.as_ref())
    }

    pub fn kind(&self, kind: Kind) -> bool {
        self.value().is_some_and(|value| value.view.kind(kind))
    }
    pub fn null(&self) -> bool {
        self.value().is_some_and(|value| value.view.null())
    }
    pub fn string(&self) -> Option<&str> {
        self.value()?.view.string()
    }
    pub fn integer(&self) -> Option<i64> {
        self.value()?.view.integer()
    }
    pub fn boolean(&self) -> Option<bool> {
        self.value()?.view.boolean()
    }
    pub fn origins(&self) -> &[crate::lint::Location] {
        self.fact.origins()
    }
    pub fn absent(&self) -> bool {
        matches!(self.fact, Fact::Absent { .. })
    }
    pub fn uncertain(&self) -> bool {
        matches!(self.fact, Fact::Ambiguous { .. } | Fact::Unavailable { .. })
    }

    fn subject_child(&self, segment: PathSegment, ordinal: Option<usize>) -> Subject {
        match &self.subject {
            Subject::Occurrence(evidence) => {
                let mut evidence = evidence.clone();
                evidence.origin.path.push(segment);
                evidence.origin.span = None;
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

    pub fn field(&self, key: &str) -> Self {
        let segment = PathSegment::Key(key.into());
        let Some(value) = self.value() else {
            return Self {
                fact: qualify(&self.fact, |_| unreachable_value()),
                subject: qualification::missing_subject(&self.subject, key),
            };
        };
        if let Some(handle) = &value.qualification {
            if !handle.object() {
                return Self {
                    fact: Fact::Malformed {
                        origins: self.origins().to_vec(),
                    },
                    subject: qualification::missing_subject(&self.subject, key),
                };
            }
            let Some(child) = handle.field(key) else {
                return Self {
                    fact: Fact::Absent {
                        origins: self.origins().to_vec(),
                    },
                    subject: qualification::missing_subject(&self.subject, key),
                };
            };
            let subject = if matches!(child.fact(), Fact::Usable { .. }) {
                self.subject_child(segment, None)
            } else {
                qualification::missing_subject(&self.subject, key)
            };
            return self.child(child, subject);
        }
        let mut origins = self.origins().to_vec();
        for origin in &mut origins {
            origin.path.push(segment.clone());
            origin.span = None;
        }
        let fact = value.view.field(key).map_or_else(
            || Fact::Absent {
                origins: self.origins().to_vec(),
            },
            |view| Fact::Usable {
                value: Value {
                    view,
                    qualification: None,
                    documents: value.documents.clone(),
                },
                origins,
            },
        );
        Self {
            fact,
            subject: self.subject_child(segment, None),
        }
    }

    fn child(&self, handle: Handle, subject: Subject) -> Self {
        let documents = self
            .value()
            .map(|value| value.documents.clone())
            .unwrap_or_default();
        let fact = match handle.fact() {
            Fact::Usable { origins, .. } => match handle.view() {
                Some(view) => Fact::Usable {
                    value: Value {
                        view: view.clone(),
                        qualification: Some(handle.clone()),
                        documents,
                    },
                    origins: origins.clone(),
                },
                None => Fact::Unavailable {
                    reason: "typed projection cannot supply this observed member".into(),
                    origins: origins.clone(),
                },
            },
            fact => qualify(fact, |_| unreachable_value()),
        };
        Self { fact, subject }
    }

    pub fn elements(&self) -> Vec<Self> {
        let Some(value) = self.value() else {
            return Vec::new();
        };
        let Some(handle) = &value.qualification else {
            return Vec::new();
        };
        handle
            .elements()
            .into_iter()
            .enumerate()
            .map(|(index, child)| {
                self.child(child, self.subject_child(PathSegment::Index(index), None))
            })
            .collect()
    }

    pub fn members(&self) -> Vec<(String, Self)> {
        let Some(value) = self.value() else {
            return Vec::new();
        };
        let Some(handle) = &value.qualification else {
            return Vec::new();
        };
        handle
            .members()
            .into_iter()
            .enumerate()
            .map(|(ordinal, (key, child))| {
                let mut subject = self.subject_child(PathSegment::Key(key.clone()), Some(ordinal));
                if let Subject::Occurrence(evidence) = &mut subject {
                    evidence.origin.unique &=
                        child.fact().origins().iter().all(|origin| origin.unique);
                }
                let node = self.child(child, subject);
                (key, node)
            })
            .collect()
    }

    pub fn embedded(&self) -> Self {
        if let Some(value) = self.value()
            && let Some(document) = value.documents.get(&self.subject)
        {
            return Self {
                fact: qualify(&document.fact, |view| Value {
                    view: view.clone(),
                    qualification: Some(document.qualification.clone()),
                    documents: value.documents.clone(),
                }),
                subject: document.subject.clone(),
            };
        }
        Self {
            fact: match &self.fact {
                Fact::Unavailable { .. }
                | Fact::Ambiguous { .. }
                | Fact::Absent { .. }
                | Fact::Malformed { .. } => qualify(&self.fact, |_| unreachable_value()),
                Fact::Usable { .. } => Fact::Unavailable {
                    reason: "typed embedded document is unavailable from shared preparation".into(),
                    origins: self.origins().to_vec(),
                },
            },
            subject: if let Subject::Occurrence(action) = &self.subject {
                Subject::ActionField {
                    action: action.clone(),
                    path: vec![PathSegment::Embedded],
                }
            } else {
                self.subject_child(PathSegment::Embedded, None)
            },
        }
    }

    pub fn require(&self, kind: Kind, required: bool, run: &mut RuleRun<'_>) -> bool {
        run.start_subject(self.subject.clone());
        if self.uncertain() {
            self.block(run, "required fact is ambiguous or unavailable");
            return false;
        }
        if !required && (self.absent() || self.null()) {
            self.inapplicable(run);
            return false;
        }
        if self.kind(kind) {
            self.evaluated(run);
            true
        } else {
            self.violation(
                run,
                &format!(
                    "{} {kind:?}",
                    if required { "required" } else { "optional" }
                ),
                if self.absent() {
                    "absent"
                } else {
                    "incompatible typed value"
                },
            );
            false
        }
    }
    pub fn usable(&self, kind: Kind, run: &mut RuleRun<'_>) -> bool {
        run.start_subject(self.subject.clone());
        if self.kind(kind) {
            self.evaluated(run);
            true
        } else {
            let reason = match &self.fact {
                Fact::Unavailable { reason, .. } => {
                    format!("required unambiguous {kind:?} fact is unavailable: {reason}")
                }
                _ => format!("required unambiguous {kind:?} fact is unavailable"),
            };
            self.block(run, reason);
            false
        }
    }
    pub fn violation(&self, run: &mut RuleRun<'_>, expected: &str, observed: impl Into<String>) {
        run.violation(
            self.subject.clone(),
            self.origins(),
            expected,
            observed.into(),
        );
        self.evaluated(run);
    }
    pub fn block(&self, run: &mut RuleRun<'_>, reason: impl Into<String>) {
        run.block(self.subject.clone(), self.origins(), reason);
    }
    pub fn evaluated(&self, run: &mut RuleRun<'_>) {
        run.finish_subject(self.subject.clone(), Disposition::Evaluated);
    }
    pub fn inapplicable(&self, run: &mut RuleRun<'_>) {
        run.finish_subject(self.subject.clone(), Disposition::Inapplicable);
    }
}

pub(super) fn qualify<T, U>(fact: &Fact<T>, map: impl FnOnce(&T) -> U) -> Fact<U> {
    match fact {
        Fact::Usable { value, origins } => Fact::Usable {
            value: map(value),
            origins: origins.clone(),
        },
        Fact::Absent { origins } => Fact::Absent {
            origins: origins.clone(),
        },
        Fact::Malformed { origins } => Fact::Malformed {
            origins: origins.clone(),
        },
        Fact::Ambiguous { origins } => Fact::Ambiguous {
            origins: origins.clone(),
        },
        Fact::Unavailable { reason, origins } => Fact::Unavailable {
            reason: reason.clone(),
            origins: origins.clone(),
        },
    }
}

fn unreachable_value() -> Value {
    Value {
        view: View::Clock(0),
        qualification: None,
        documents: Arc::default(),
    }
}
