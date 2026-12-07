//! Retains source qualification and original witnesses for hint and CRC documents.

use std::collections::BTreeMap;

use crate::lint::rules::RuleRun;
use crate::lint::{
    DiagnosticKind, Disposition, EvidenceRef, Fact, Location, PathSegment, RawValue, Subject,
};

use super::{crc, hint};
use crate::lint::acquire::Artifact;

pub(in crate::lint) struct Prepared {
    pub(in crate::lint) hints: Vec<(usize, hint::Hint)>,
    pub(in crate::lint) crcs: Vec<(usize, crc::Crc)>,
    hints_by_version: BTreeMap<u64, Vec<usize>>,
    crcs_by_version: BTreeMap<u64, Vec<usize>>,
}

impl Prepared {
    pub fn new(artifacts: &[Artifact]) -> Self {
        let mut hints = Vec::new();
        let mut crcs = Vec::new();
        for (index, artifact) in artifacts.iter().enumerate() {
            let Some(bytes) = &artifact.bytes else {
                continue;
            };
            let origin = Location {
                source: crate::lint::SourceId {
                    version: artifact.version.unwrap_or(0),
                    source: artifact.source.clone(),
                    occurrence: 0,
                    first_line: 1,
                    byte_offset: 0,
                },
                path: Vec::new(),
                unique: true,
                span: None,
            };
            match artifact.kind.as_str() {
                "hint" => hints.push((index, hint::prepare(bytes, origin))),
                "checksum" => crcs.push((index, crc::prepare(bytes, origin))),
                _ => {}
            }
        }
        let mut hints_by_version = BTreeMap::<_, Vec<_>>::new();
        let mut crcs_by_version = BTreeMap::<_, Vec<_>>::new();
        for (index, (_, hint)) in hints.iter().enumerate() {
            if let Fact::Usable { value, .. } = hint.version {
                hints_by_version.entry(value).or_default().push(index);
            }
        }
        for (index, (artifact, _)) in crcs.iter().enumerate() {
            if let Some(version) = artifacts[*artifact].version {
                crcs_by_version.entry(version).or_default().push(index);
            }
        }
        Self {
            hints,
            crcs,
            hints_by_version,
            crcs_by_version,
        }
    }
    pub fn hints_at(&self, version: u64) -> impl Iterator<Item = &hint::Hint> {
        self.hints_by_version
            .get(&version)
            .into_iter()
            .flatten()
            .map(|index| &self.hints[*index].1)
    }
    pub fn crcs_at(&self, version: u64) -> impl Iterator<Item = &crc::Crc> {
        self.crcs_by_version
            .get(&version)
            .into_iter()
            .flatten()
            .map(|index| &self.crcs[*index].1)
    }
}

#[derive(Clone)]
pub(in crate::lint) struct Issue {
    pub kind: DiagnosticKind,
    pub subject: Subject,
    pub origin: Location,
    pub expected: String,
    pub observed: String,
}

pub(super) struct Document {
    pub root: Fact<RawValue>,
    pub origin: Location,
    pub issues: Vec<Issue>,
}

impl Document {
    pub fn parse(bytes: &[u8], origin: Location) -> Self {
        let mut issues = Vec::new();
        let root = match serde_json::from_slice::<RawValue>(bytes) {
            Ok(value @ RawValue::Object(_)) => {
                duplicates(&value, &origin, &mut Vec::new(), &mut issues);
                Fact::Usable {
                    value,
                    origins: vec![origin.clone()],
                }
            }
            Ok(_) => {
                issues.push(issue(&origin, &[], "one JSON object", "nonobject JSON"));
                Fact::Malformed {
                    origins: vec![origin.clone()],
                }
            }
            Err(error) => {
                issues.push(issue(
                    &origin,
                    &[],
                    "one complete JSON object",
                    &error.to_string(),
                ));
                Fact::Malformed {
                    origins: vec![origin.clone()],
                }
            }
        };
        Self {
            root,
            origin,
            issues,
        }
    }

    pub fn field(&self, key: &str) -> Fact<RawValue> {
        crate::lint::facts::field(&self.root, key)
    }

    pub fn typed<T>(
        &mut self,
        key: &str,
        required: bool,
        expected: &str,
        parse: impl Fn(&RawValue) -> Option<T>,
    ) -> Fact<T> {
        let fact = self.field(key);
        match fact {
            Fact::Usable { value, origins } => match parse(&value) {
                Some(value) => Fact::Usable { value, origins },
                None => {
                    for origin in &origins {
                        self.issues.push(issue(
                            origin,
                            &[key],
                            expected,
                            "wrong value kind or range",
                        ));
                    }
                    Fact::Malformed { origins }
                }
            },
            Fact::Absent { origins } => {
                if required {
                    self.issues.push(issue(
                        &self.origin,
                        &[key],
                        expected,
                        "required field absent",
                    ));
                }
                Fact::Absent { origins }
            }
            Fact::Ambiguous { origins } => {
                // Independent malformed occurrences remain observable despite ambiguity.
                if let Fact::Usable {
                    value: RawValue::Object(members),
                    ..
                } = &self.root
                {
                    for (ordinal, (name, value)) in members.iter().enumerate() {
                        if name == key && parse(value).is_none() {
                            let mut origin = self.origin.clone();
                            origin.path.push(PathSegment::Key(key.into()));
                            origin.unique = false;
                            let mut issue =
                                issue(&origin, &[key], expected, "wrong value kind or range");
                            issue.subject = Subject::Occurrence(EvidenceRef {
                                origin,
                                ordinals: vec![ordinal],
                            });
                            self.issues.push(issue);
                        }
                    }
                }
                Fact::Ambiguous { origins }
            }
            Fact::Malformed { origins } => Fact::Malformed { origins },
            Fact::Unavailable { reason, origins } => Fact::Unavailable { reason, origins },
        }
    }
}

pub(super) fn unsigned(value: &RawValue) -> Option<u64> {
    let RawValue::Number(number) = value else {
        return None;
    };
    number.as_i64().and_then(|value| u64::try_from(value).ok())
}

pub(super) fn string(value: &RawValue) -> Option<String> {
    if let RawValue::String(value) = value {
        Some(value.clone())
    } else {
        None
    }
}

/// Identifies an original claim field without inventing source spans.
pub(in crate::lint) fn subject(origin: &Location, path: &[&str]) -> Subject {
    Subject::ActionField {
        action: EvidenceRef {
            origin: origin.clone(),
            ordinals: Vec::new(),
        },
        path: path
            .iter()
            .map(|key| PathSegment::Key((*key).into()))
            .collect(),
    }
}

pub(super) fn issue(origin: &Location, path: &[&str], expected: &str, observed: &str) -> Issue {
    Issue {
        kind: DiagnosticKind::Violation,
        subject: subject(origin, path),
        origin: origin.clone(),
        expected: expected.into(),
        observed: observed.into(),
    }
}

/// Emits cached original-document issues and closes their artifact source obligation.
pub(in crate::lint) fn emit(issues: &[Issue], origin: &Location, run: &mut RuleRun<'_>) {
    for issue in issues {
        if issue.kind == DiagnosticKind::Blocked {
            run.block(
                issue.subject.clone(),
                std::slice::from_ref(&issue.origin),
                &issue.observed,
            );
            continue;
        }
        run.violation(
            issue.subject.clone(),
            &issue_origins(&issue.subject, &issue.origin),
            &issue.expected,
            issue.observed.clone(),
        );
    }
    run.finish_subject(
        Subject::Artifact(origin.source.source.clone()),
        Disposition::Evaluated,
    );
}

/// Reports recommendation-only absence of an optional CRC field.
pub(in crate::lint) fn advice(origin: &Location, field: &str, run: &mut RuleRun<'_>) {
    let subject = subject(origin, &[field]);
    run.builder.diagnostic(
        run.id,
        subject.clone(),
        DiagnosticKind::Advice,
        std::slice::from_ref(origin),
        (
            "optional CRC evidence recommended",
            format!("optional field {field} is absent"),
        ),
        Vec::new(),
    );
    run.finish_subject(subject, Disposition::Evaluated);
}

pub(super) fn action_issues(
    name: &str,
    value: &RawValue,
    origin: Location,
    ordinal: usize,
) -> Vec<Issue> {
    if name != "commitInfo"
        && !matches!(value, RawValue::Object(_))
        && crate::lint::structure::action_schema()
            .is_ok_and(|schema| schema.field_with_name(name).is_ok())
    {
        let mut issue = issue(&origin, &[], "action object", "nonobject action payload");
        issue.subject = Subject::Occurrence(EvidenceRef {
            origin,
            ordinals: vec![ordinal],
        });
        return vec![issue];
    }
    let action = crate::lint::ActionOccurrence {
        name: name.into(),
        value: value.clone(),
        origin,
        ordinal,
    };
    crate::lint::structure::source_issues(&action)
        .into_iter()
        .map(|issue| Issue {
            kind: issue.kind,
            subject: issue.subject,
            origin: issue.origin,
            expected: issue.expected,
            observed: issue.observed,
        })
        .collect()
}

pub(super) fn feature_issues(value: &RawValue, origin: &Location, ordinal: usize) -> Vec<Issue> {
    let RawValue::Object(fields) = value else {
        return Vec::new();
    };
    let mut issues = Vec::new();
    for (field_index, (field, value)) in fields.iter().enumerate() {
        if !matches!(field.as_str(), "readerFeatures" | "writerFeatures") {
            continue;
        }
        let RawValue::Array(entries) = value else {
            continue;
        };
        let unique = fields.iter().filter(|(key, _)| key == field).count() == 1;
        let entries = entries.iter().enumerate().filter_map(|(index, value)| {
            let RawValue::String(value) = value else {
                return None;
            };
            let mut origin = origin.clone();
            origin
                .path
                .extend([PathSegment::Key(field.clone()), PathSegment::Index(index)]);
            origin.unique &= unique;
            origin.span = None;
            Some((
                value.clone(),
                EvidenceRef {
                    origin,
                    ordinals: vec![ordinal, field_index, index],
                },
            ))
        });
        issues.extend(feature_repetitions(entries));
    }
    issues
}

pub(super) fn typed_feature_issues(protocol: &crate::lint::metadata::Node) -> Vec<Issue> {
    let mut issues = Vec::new();
    for field in ["readerFeatures", "writerFeatures"] {
        let entries = protocol
            .field(field)
            .elements()
            .into_iter()
            .filter_map(|entry| {
                Some((
                    entry.string()?.to_owned(),
                    EvidenceRef {
                        origin: entry.origins().first()?.clone(),
                        ordinals: Vec::new(),
                    },
                ))
            });
        issues.extend(feature_repetitions(entries));
    }
    issues
}

pub(super) fn issue_origins(subject: &Subject, origin: &Location) -> Vec<Location> {
    if let Subject::Relation { left, right } = subject {
        vec![left.origin.clone(), right.origin.clone()]
    } else {
        vec![origin.clone()]
    }
}

pub(super) fn prefix_ordinals(issues: &mut [Issue], prefix: &[usize]) {
    for issue in issues {
        let prepend = |evidence: &mut EvidenceRef| {
            evidence.ordinals.splice(0..0, prefix.iter().copied());
        };
        match &mut issue.subject {
            Subject::Occurrence(evidence)
            | Subject::ActionField {
                action: evidence, ..
            } => {
                prepend(evidence);
            }
            Subject::Relation { left, right } => {
                prepend(left);
                prepend(right);
            }
            _ => {}
        }
    }
}

fn duplicates(
    value: &RawValue,
    origin: &Location,
    ordinals: &mut Vec<usize>,
    issues: &mut Vec<Issue>,
) {
    match value {
        RawValue::Object(members) => {
            let mut counts = BTreeMap::<&str, usize>::new();
            for (key, _) in members {
                *counts.entry(key).or_default() += 1;
            }
            for (index, (key, value)) in members.iter().enumerate() {
                let mut child = origin.clone();
                child.path.push(PathSegment::Key(key.clone()));
                child.unique &= counts[key.as_str()] == 1;
                ordinals.push(index);
                if counts[key.as_str()] > 1 {
                    issues.push(Issue {
                        kind: DiagnosticKind::Violation,
                        subject: Subject::Occurrence(EvidenceRef {
                            origin: child.clone(),
                            ordinals: ordinals.clone(),
                        }),
                        origin: child.clone(),
                        expected: "unique JSON object key".into(),
                        observed: format!("repeated key {key}"),
                    });
                }
                duplicates(value, &child, ordinals, issues);
                ordinals.pop();
            }
        }
        RawValue::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                let mut child = origin.clone();
                child.path.push(PathSegment::Index(index));
                ordinals.push(index);
                duplicates(value, &child, ordinals, issues);
                ordinals.pop();
            }
        }
        _ => {}
    }
}

fn feature_repetitions(entries: impl Iterator<Item = (String, EvidenceRef)>) -> Vec<Issue> {
    let mut seen = BTreeMap::<String, EvidenceRef>::new();
    let mut issues = Vec::new();
    for (name, evidence) in entries {
        if let Some(first) = seen.get(&name) {
            issues.push(Issue {
                kind: DiagnosticKind::Violation,
                subject: Subject::Relation {
                    left: evidence.clone(),
                    right: first.clone(),
                },
                origin: evidence.origin,
                expected: "unique feature names within each feature list".into(),
                observed: format!("repeated feature {name}"),
            });
        } else {
            seen.insert(name, evidence);
        }
    }
    issues
}
