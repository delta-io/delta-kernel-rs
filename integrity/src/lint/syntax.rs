//! Shared structural checks over retained original log evidence.

use std::collections::BTreeMap;

use super::facts::CommitEvidence;
use super::rules::RuleRun;
use super::{
    DiagnosticKind, Disposition, EvidenceRef, Location, PathSegment, RawValue, Subject,
    VersionEnvironment,
};

pub(super) fn json(
    env: &VersionEnvironment,
    commits: &[CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    for source in commits
        .iter()
        .filter(|c| c.version == env.version)
        .flat_map(|c| &c.sources)
    {
        for (origin, _) in &source.parsed {
            run.finish_subject(line_subject(origin), Disposition::Evaluated);
        }
        for (origin, observation) in &source.unclassified {
            let envelope = observation == "expected a nonempty action object"
                || observation == "multiple known actions in one original line";
            let subject = line_subject(origin);
            if !envelope {
                run.start_subject(subject.clone());
                run.violation(
                    subject.clone(),
                    std::slice::from_ref(origin),
                    "valid JSON",
                    observation.clone(),
                );
                run.finish_subject(subject, Disposition::Evaluated);
            }
        }
    }
    run.finish_commit();
}

pub(super) fn action(
    env: &VersionEnvironment,
    commits: &[CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    for source in commits
        .iter()
        .filter(|c| c.version == env.version)
        .flat_map(|c| &c.sources)
    {
        for (origin, observation) in &source.unclassified {
            let envelope = observation == "expected a nonempty action object"
                || observation == "multiple known actions in one original line";
            let subject = line_subject(origin);
            if envelope {
                run.start_subject(subject.clone());
                run.violation(
                    subject.clone(),
                    std::slice::from_ref(origin),
                    "one known action per nonempty JSON object",
                    observation.clone(),
                );
                run.finish_subject(subject, Disposition::Evaluated);
            } else {
                run.block(
                    subject,
                    std::slice::from_ref(origin),
                    "original line is not valid JSON",
                );
            }
        }
    }
    for action in &env.actions {
        let subject = Subject::Occurrence(EvidenceRef {
            origin: action.origin.clone(),
            ordinals: vec![action.ordinal],
        });
        run.start_subject(subject.clone());
        if known_action(&action.name) {
            if action.name != "commitInfo" && !matches!(action.value, RawValue::Object(_)) {
                run.violation(
                    subject.clone(),
                    std::slice::from_ref(&action.origin),
                    "known action payload is a non-null JSON object",
                    format!("{} payload is {:?}", action.name, action.value),
                );
            }
            run.finish_subject(subject, Disposition::Evaluated);
        } else {
            run.block(
                subject,
                std::slice::from_ref(&action.origin),
                format!(
                    "unknown action {:?} semantics are not implemented",
                    action.name
                ),
            );
        }
    }
    run.finish_commit();
}

pub(super) fn duplicate_key(
    env: &VersionEnvironment,
    commits: &[CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    for source in commits
        .iter()
        .filter(|c| c.version == env.version)
        .flat_map(|c| &c.sources)
    {
        for (origin, value) in &source.parsed {
            let evidence = EvidenceRef {
                origin: origin.clone(),
                ordinals: Vec::new(),
            };
            run.start_subject(Subject::Occurrence(evidence.clone()));
            duplicates(value, &evidence, run);
            run.finish_subject(Subject::Occurrence(evidence), Disposition::Evaluated);
        }
        for (origin, observation) in &source.unclassified {
            let envelope = observation == "expected a nonempty action object"
                || observation == "multiple known actions in one original line";
            let subject = line_subject(origin);
            if !envelope {
                run.block(
                    subject,
                    std::slice::from_ref(origin),
                    "original line is not valid JSON",
                );
            }
        }
    }
    run.finish_commit();
}

pub(super) fn unknown_field(
    env: &VersionEnvironment,
    commits: &[CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    for source in commits
        .iter()
        .filter(|c| c.version == env.version)
        .flat_map(|c| &c.sources)
    {
        for (origin, value) in &source.parsed {
            let evidence = EvidenceRef {
                origin: origin.clone(),
                ordinals: Vec::new(),
            };
            if let RawValue::Object(actions) = value {
                let counts = member_counts(actions);
                for (index, (name, payload)) in actions.iter().enumerate() {
                    let unique = counts.get(name.as_str()).copied().unwrap_or(1) == 1;
                    let action = member(&evidence, name, index, unique);
                    unknown_fields(payload, &action, name, run);
                }
            }
            run.finish_subject(Subject::Occurrence(evidence), Disposition::Evaluated);
        }
        for (origin, observation) in &source.unclassified {
            let envelope = observation == "expected a nonempty action object"
                || observation == "multiple known actions in one original line";
            let subject = line_subject(origin);
            if !envelope {
                run.block(
                    subject,
                    std::slice::from_ref(origin),
                    "original line is not valid JSON",
                );
            }
        }
    }
    run.finish_commit();
}

fn line_subject(origin: &Location) -> Subject {
    Subject::Occurrence(EvidenceRef {
        origin: origin.clone(),
        ordinals: Vec::new(),
    })
}

fn duplicates(value: &RawValue, evidence: &EvidenceRef, run: &mut RuleRun<'_>) {
    match value {
        RawValue::Object(members) => {
            let counts = member_counts(members);
            for (index, (key, value)) in members.iter().enumerate() {
                let count = counts.get(key.as_str()).copied().unwrap_or(1);
                let child = member(evidence, key, index, count == 1);
                if count > 1 {
                    let origins = [child.origin.clone(), child.origin.clone()];
                    run.block(
                        Subject::Occurrence(child.clone()),
                        &origins,
                        format!(
                            "duplicate decoded object key {key:?}: {count} original occurrences"
                        ),
                    );
                }
                duplicates(value, &child, run);
            }
        }
        RawValue::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                let mut child = evidence.clone();
                child.origin.path.push(PathSegment::Index(index));
                child.origin.span = None;
                duplicates(value, &child, run);
            }
        }
        _ => {}
    }
}

fn member(parent: &EvidenceRef, key: &str, ordinal: usize, unique: bool) -> EvidenceRef {
    let mut child = parent.clone();
    child.origin.path.push(PathSegment::Key(key.into()));
    child.origin.span = None;
    child.origin.unique &= unique;
    child.ordinals.push(ordinal);
    child
}

fn member_counts(members: &[(String, RawValue)]) -> BTreeMap<&str, usize> {
    let mut counts = BTreeMap::new();
    for (key, _) in members {
        *counts.entry(key.as_str()).or_insert(0) += 1;
    }
    counts
}

fn unknown_fields(value: &RawValue, evidence: &EvidenceRef, shape: &str, run: &mut RuleRun<'_>) {
    let Some(fields) = fieldset(shape) else {
        return;
    };
    let RawValue::Object(members) = value else {
        return;
    };
    let counts = member_counts(members);
    for (index, (key, value)) in members.iter().enumerate() {
        let unique = counts.get(key.as_str()).copied().unwrap_or(1) == 1;
        let child = member(evidence, key, index, unique);
        if !fields.contains(&key.as_str()) {
            let subject = Subject::Occurrence(child.clone());
            run.start_subject(subject.clone());
            run.builder.diagnostic(
                run.id,
                subject.clone(),
                DiagnosticKind::Advice,
                std::slice::from_ref(&child.origin),
                (
                    "recognized field in a structurally specified action",
                    format!("unexpected field {key:?}"),
                ),
                Vec::new(),
            );
            run.finish_subject(subject, Disposition::Evaluated);
        } else {
            match (shape, key.as_str()) {
                ("metaData", "format") => unknown_fields(value, &child, "format", run),
                ("add" | "remove", "deletionVector") => {
                    unknown_fields(value, &child, "deletionVector", run)
                }
                ("add" | "remove", "backReference") => {
                    unknown_fields(value, &child, "backReference", run)
                }
                _ => {}
            }
        }
    }
}

fn fieldset(shape: &str) -> Option<&'static [&'static str]> {
    // Recognition is independent of feature activation and this build's enabled features.
    Some(match shape {
        "protocol" => &[
            "minReaderVersion",
            "minWriterVersion",
            "readerFeatures",
            "writerFeatures",
        ],
        "metaData" => &[
            "id",
            "name",
            "description",
            "format",
            "schemaString",
            "partitionColumns",
            "createdTime",
            "configuration",
        ],
        "format" => &["provider", "options"],
        "domainMetadata" => &["domain", "configuration", "removed"],
        "txn" => &["appId", "version", "lastUpdated"],
        "add" => &[
            "path",
            "partitionValues",
            "size",
            "modificationTime",
            "dataChange",
            "stats",
            "tags",
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
            "clusteringProvider",
            "backReference",
            "stats_parsed",
            "partitionValues_parsed",
        ],
        "remove" => &[
            "path",
            "deletionTimestamp",
            "dataChange",
            "extendedFileMetadata",
            "partitionValues",
            "size",
            "stats",
            "tags",
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
            "backReference",
        ],
        "cdc" => &["path", "partitionValues", "size", "dataChange", "tags"],
        "deletionVector" => &[
            "storageType",
            "pathOrInlineDv",
            "offset",
            "sizeInBytes",
            "cardinality",
        ],
        "backReference" => &["manifest", "pos"],
        "sidecar" => &["path", "sizeInBytes", "modificationTime", "tags"],
        "checkpointMetadata" => &["version", "tags"],
        _ => return None,
    })
}

fn known_action(name: &str) -> bool {
    matches!(
        name,
        "protocol"
            | "metaData"
            | "commitInfo"
            | "add"
            | "remove"
            | "cdc"
            | "txn"
            | "domainMetadata"
            | "sidecar"
            | "checkpointMetadata"
    )
}
