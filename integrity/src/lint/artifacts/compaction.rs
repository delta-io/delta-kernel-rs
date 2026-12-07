//! Inclusive range effects over independently observed original events.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use delta_kernel::path::{LogPathFileType, ParsedLogPath};

use super::actions::{FileKey, complete_object, file_key};
use super::{Action, Artifact, Decoded};
use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, Location, Subject};
use delta_kernel::arrow::datatypes::{DataType, Field};

/// One observed replacement; it never becomes an original commit or replay root.
pub(in crate::lint) struct Compaction {
    pub range: RangeInclusive<u64>,
    pub actions: Vec<Action>,
    pub complete: bool,
    pub origin: Location,
    pub artifact: usize,
}

/// Shared original-event analysis, fed once by the existing ordered cursor.
#[derive(Default)]
pub(in crate::lint) struct Index {
    events: BTreeMap<Key, Vec<Event>>,
    touched: BTreeMap<u64, Vec<Key>>,
    versions: Vec<u64>,
    unclosed: BTreeSet<u64>,
    barriers: BTreeMap<&'static str, BTreeSet<u64>>,
}

/// One resolved range query; retained values share the prepared original Arrow storage.
pub(in crate::lint) struct Effects {
    winners: BTreeMap<Key, Action>,
    blocked: BTreeMap<Key, Vec<Location>>,
    closed: bool,
    barriers: BTreeSet<&'static str>,
}

/// Checks the actual range and independently available artifact declarations.
pub(in crate::lint) fn fields(compaction: &Compaction, decoded: &[Decoded], run: &mut RuleRun<'_>) {
    if compaction.range.start() >= compaction.range.end() {
        anchor(compaction).violation(
            run,
            "compaction start is less than inclusive end",
            "empty or reversed range",
        );
    }
    if let Some(decoded) = super::decode::find(decoded, compaction.artifact) {
        for issue in &decoded.issues {
            // These are shared container/JSON/schema analyses; checkpoint-only policies stay
            // separate.
            let protocol_issue = issue.rule == "checkpoint.fields"
                && issue.origin.path.iter().find_map(|segment| match segment {
                    crate::lint::PathSegment::Key(key) => Some(key.as_str()),
                    _ => None,
                }) == Some("protocol");
            if matches!(
                issue.rule,
                "checkpoint.container" | "checkpoint.actions" | "checkpoint.schema"
            ) || protocol_issue
            {
                issue.emit(run);
            }
        }
    }
    for action in &compaction.actions {
        match action.name.as_str() {
            "commitInfo" => {
                action.node.violation(
                    run,
                    "reconciled table actions only in a compacted range",
                    &action.name,
                );
            }
            "cdc" | "checkpointMetadata" | "sidecar" => action.node.block(
                run,
                "producer-specific compacted non-state action semantics are not established",
            ),
            name if family(name).is_some() => {
                if name == "add" {
                    crate::lint::stats::source_issues(&action.node, false, run);
                    crate::lint::stats::source_issues(&action.node, true, run);
                    crate::lint::stats::nonnegative(
                        &action.node.field("stats").embedded().field("numRecords"),
                        run,
                    );
                }
                if matches!(name, "add" | "remove") {
                    let size = action.node.field("size");
                    if size.require(Kind::Integer, name == "add", run)
                        && size.integer().is_some_and(|size| size < 0)
                    {
                        size.violation(run, "nonnegative file size", "negative size");
                    }
                }
                action.node.evaluated(run);
            }
            _ => action.node.block(run, "unknown compacted action semantics"),
        }
    }
    if !compaction.complete {
        anchor(compaction).block(
            run,
            "compaction action enumeration or source decoding is incomplete",
        );
    }
}

/// Compares original range winners, including tombstones, rather than ending live state.
pub(in crate::lint) fn compare(compaction: &Compaction, expected: &Effects, run: &mut RuleRun<'_>) {
    let mut actual = BTreeMap::<Key, Vec<&Action>>::new();
    let mut actual_open = BTreeSet::new();
    for action in &compaction.actions {
        if let Some(family) = family(&action.name) {
            if let Some(key) = key(action) {
                if !literal_identity(&key) {
                    actual_open.insert(family);
                }
                actual.entry(key).or_default().push(action);
            } else {
                actual_open.insert(family);
                action
                    .node
                    .block(run, "compaction reconciliation key is unavailable");
            }
        }
    }
    for (key, actions) in &actual {
        if actions.len() != 1 {
            let origins: Vec<_> = actions
                .iter()
                .flat_map(|a| a.node.origins().to_vec())
                .collect();
            run.violation(
                actions[0].node.subject.clone(),
                &origins,
                "one compacted winner per reconciliation key",
                format!("{} actions", actions.len()),
            );
        }
        for action in actions {
            if !literal_identity(key) {
                action.node.block(
                    run,
                    "URI/DV object identity needs a qualified producer interpretation",
                );
                continue;
            }
            if let Some(prior) = expected.winners.get(key) {
                if prior.name != action.name {
                    let mut origins = action.node.origins().to_vec();
                    origins.extend_from_slice(prior.node.origins());
                    run.violation(
                        action.node.subject.clone(),
                        &origins,
                        "compacted action has the original range winner kind",
                        format!("{} instead of {}", action.name, prior.name),
                    );
                } else {
                    compare_payload(&action.name, &prior.node, &action.node, run);
                }
                action.node.evaluated(run);
            } else if let Some(origins) = expected.blocked.get(key) {
                run.block(
                    action.node.subject.clone(),
                    origins,
                    "original range winner is ambiguous or interrupted",
                );
            } else if expected.closed && !expected.barriers.contains(key_family(key)) {
                action.node.violation(
                    run,
                    "compacted winner occurs in the original inclusive range",
                    "unexpected range effect",
                );
            } else {
                action
                    .node
                    .block(run, "original range cannot establish absence of this key");
            }
        }
    }
    for (key, action) in &expected.winners {
        if actual.contains_key(key) {
            continue;
        }
        if compaction.complete && !actual_open.contains(key_family(key)) {
            let mut origins = vec![compaction.origin.clone()];
            origins.extend_from_slice(action.node.origins());
            run.violation(
                anchor(compaction).subject,
                &origins,
                "every original range winner is preserved",
                format!("missing {} range effect", action.name),
            );
        } else {
            action.node.block(
                run,
                "compaction population cannot establish an omitted winner",
            );
        }
    }
    for origins in expected.blocked.values() {
        run.block(
            anchor(compaction).subject,
            origins,
            "original range has an unresolved key winner",
        );
    }
    if !expected.closed || !expected.barriers.is_empty() {
        anchor(compaction).block(
            run,
            "original inclusive range is incomplete or has unknown reconciliation keys",
        );
    }
    if !compaction.complete {
        anchor(compaction).block(run, "compaction effect enumeration is incomplete");
    }
    anchor(compaction).evaluated(run);
}

impl Effects {
    /// Whether all original keys in the inclusive range can be enumerated.
    pub fn enumeration_closed(&self) -> bool {
        self.closed && self.barriers.is_empty()
    }
}

/// Locates container obligations in the owned original artifact.
pub(in crate::lint) fn anchor(compaction: &Compaction) -> Node {
    Node {
        subject: Subject::Artifact(compaction.origin.source.source.clone()),
        fact: Fact::Absent {
            origins: vec![compaction.origin.clone()],
        },
    }
}

pub(in crate::lint) fn prepare(artifacts: &[Artifact], decoded: &[Decoded]) -> Vec<Compaction> {
    artifacts
        .iter()
        .enumerate()
        .filter_map(|(index, artifact)| {
            if artifact.kind != "compaction" {
                return None;
            }
            let path = ParsedLogPath::new(artifact.file.location.clone())?;
            let LogPathFileType::CompactedCommit { hi } = path.file_type else {
                return None;
            };
            let decoded = super::decode::find(decoded, index);
            Some(Compaction {
                range: path.version..=hi,
                actions: decoded.map_or_else(Vec::new, |d| d.actions.clone()),
                complete: decoded.is_some_and(|d| d.complete && !d.unsupported),
                origin: artifact.origin(),
                artifact: index,
            })
        })
        .collect()
}

impl Index {
    /// Records all occurrences before any range queries, without applying another table replay.
    pub fn observe(&mut self, version: u64, actions: &[Action], closed: bool) {
        self.versions.push(version);
        if !closed {
            self.unclosed.insert(version);
        }
        let mut grouped = BTreeMap::<Key, Vec<Action>>::new();
        for action in actions {
            let Some(family) = family(&action.name) else {
                continue;
            };
            if let Some(key) = key(action) {
                if !literal_identity(&key) {
                    self.barriers.entry(family).or_default().insert(version);
                }
                grouped.entry(key).or_default().push(action.clone());
            } else {
                self.barriers.entry(family).or_default().insert(version);
            }
        }
        for (key, actions) in grouped {
            self.touched.entry(version).or_default().push(key.clone());
            self.events
                .entry(key)
                .or_default()
                .push(Event { version, actions });
        }
    }

    /// Resolves each original key by binary bounds once for this actual inclusive range.
    pub fn effects(&self, range: &RangeInclusive<u64>) -> Effects {
        if range.start() > range.end() {
            return Effects {
                winners: BTreeMap::new(),
                blocked: BTreeMap::new(),
                closed: false,
                barriers: BTreeSet::new(),
            };
        }
        let closed = self.closed(*range.start(), *range.end());
        let barriers = self
            .barriers
            .iter()
            .filter_map(|(family, versions)| versions.range(range.clone()).next().map(|_| *family))
            .collect();
        let mut result = Effects {
            winners: BTreeMap::new(),
            blocked: BTreeMap::new(),
            closed,
            barriers,
        };
        let keys: BTreeSet<_> = self
            .touched
            .range(range.clone())
            .flat_map(|(_, keys)| keys)
            .collect();
        for key in keys {
            let Some(events) = self.events.get(key) else {
                continue;
            };
            let end = events.partition_point(|event| event.version <= *range.end());
            let Some(event) = end.checked_sub(1).map(|i| &events[i]) else {
                continue;
            };
            if event.version < *range.start() {
                continue;
            }
            let family = key_family(key);
            let later_barrier = self.barriers.get(family).is_some_and(|versions| {
                versions
                    .range(event.version..=*range.end())
                    .next()
                    .is_some()
            }) || !self.closed(event.version, *range.end());
            let duplicates = event.actions.iter().enumerate().any(|(i, action)| {
                event.actions[..i]
                    .iter()
                    .any(|prior| prior.name == action.name)
            });
            if later_barrier
                || duplicates
                || event.actions.iter().any(|a| !complete_object(&a.node))
            {
                result.blocked.insert(
                    key.clone(),
                    event
                        .actions
                        .iter()
                        .flat_map(|a| a.node.origins().to_vec())
                        .collect(),
                );
            } else if let Some(action) = event.actions.last() {
                // The pinned producer appends each original sequence in source order, including
                // pairs.
                result.winners.insert(key.clone(), action.clone());
            }
        }
        result
    }
    fn closed(&self, start: u64, end: u64) -> bool {
        let first = self.versions.partition_point(|version| *version < start);
        let last = self.versions.partition_point(|version| *version <= end);
        end.checked_sub(start).and_then(|v| v.checked_add(1)) == Some((last - first) as u64)
            && self.unclosed.range(start..=end).next().is_none()
    }
}

/// Reuses the established producer-key interpretation without guessing URI/DV equivalence.
pub(in crate::lint) fn file_identity_known(node: &Node) -> bool {
    file_key(node).is_some_and(|key| literal_identity(&Key::File(key)))
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    File(FileKey),
    Protocol,
    Metadata,
    Domain(String),
    Transaction(String),
}

struct Event {
    version: u64,
    actions: Vec<Action>,
}

fn family(name: &str) -> Option<&'static str> {
    match name {
        "add" | "remove" => Some("file"),
        "protocol" => Some("protocol"),
        "metaData" => Some("metaData"),
        "domainMetadata" => Some("domainMetadata"),
        "txn" => Some("txn"),
        _ => None,
    }
}
fn key_family(key: &Key) -> &'static str {
    match key {
        Key::File(_) => "file",
        Key::Protocol => "protocol",
        Key::Metadata => "metaData",
        Key::Domain(_) => "domainMetadata",
        Key::Transaction(_) => "txn",
    }
}
fn key(action: &Action) -> Option<Key> {
    if !complete_object(&action.node) {
        return None;
    }
    match action.name.as_str() {
        "add" | "remove" => file_key(&action.node).map(Key::File),
        "protocol" => Some(Key::Protocol),
        "metaData" => Some(Key::Metadata),
        "domainMetadata" => action
            .node
            .field("domain")
            .string()
            .map(|v| Key::Domain(v.into())),
        "txn" => action
            .node
            .field("appId")
            .string()
            .map(|v| Key::Transaction(v.into())),
        _ => None,
    }
}

fn compare_payload(name: &str, expected: &Node, actual: &Node, run: &mut RuleRun<'_>) {
    let Ok(schema) = crate::lint::structure::action_schema() else {
        actual.block(run, "canonical action schema is unavailable");
        return;
    };
    let Ok(field) = schema.field_with_name(name) else {
        actual.block(run, "canonical action schema is unavailable");
        return;
    };
    let DataType::Struct(fields) = field.data_type() else {
        actual.block(run, "canonical action schema is not a struct");
        return;
    };
    for field in fields {
        // The pinned producer changes dataChange; ticket 51 independently owns its uniformity.
        if field.name() == "dataChange" {
            continue;
        }
        let left = expected.field(field.name());
        let right = actual.field(field.name());
        if name == "add" && field.name() == "stats" {
            compare_statistics(expected, actual, run);
        } else if name == "protocol"
            && matches!(field.name().as_str(), "readerFeatures" | "writerFeatures")
        {
            if left.uncertain()
                || right.uncertain()
                || super::actions::absent(&left)
                || super::actions::absent(&right)
            {
                super::compare::compare_value(&left, &right, field.name(), run);
            } else {
                let equal = super::compare::string_set(&left)
                    .zip(super::compare::string_set(&right))
                    .map(|(a, b)| a == b);
                super::compare::comparison(&left, &right, equal, field.name(), run);
            }
        } else {
            super::compare::compare_field(
                field,
                &left,
                &right,
                &format!("{name}.{}", field.name()),
                run,
                qualify_payload_field,
            );
        }
    }
}

fn qualify_payload_field(
    field: &Field,
    left: &Node,
    right: &Node,
    path: &str,
    run: &mut RuleRun<'_>,
) -> bool {
    if left.uncertain() || (!field.is_nullable() && super::actions::absent(left)) {
        let mut origins = right.origins().to_vec();
        origins.extend_from_slice(left.origins());
        run.block(
            right.subject.clone(),
            &origins,
            format!("original {path} lacks its qualified canonical value"),
        );
        return false;
    }
    // Nullable map members retain value-level comparison instead of canonical qualification.
    if let DataType::Map(entries, _) = field.data_type()
        && left.kind(Kind::Object)
        && right.kind(Kind::Object)
        && let DataType::Struct(fields) = entries.data_type()
        && fields.get(1).is_some_and(|value| value.is_nullable())
    {
        super::compare::compare_map(left, right, path, run);
        return false;
    }
    true
}

fn compare_statistics(expected: &Node, actual: &Node, run: &mut RuleRun<'_>) {
    let left = expected.field("stats");
    let right = actual.field("stats");
    if left.uncertain() || right.uncertain() {
        let mut origins = right.origins().to_vec();
        origins.extend_from_slice(left.origins());
        run.block(
            right.subject.clone(),
            &origins,
            "statistics presence is ambiguous or unavailable",
        );
        return;
    }
    let before = super::actions::absent(&left);
    let after = super::actions::absent(&right);
    if before != after {
        let mut origins = right.origins().to_vec();
        origins.extend_from_slice(left.origins());
        run.violation(
            right.subject.clone(),
            &origins,
            "compaction preserves optional statistics presence",
            "statistics presence differs".into(),
        );
        right.evaluated(run);
    } else if !before {
        crate::lint::stats::compare(expected, actual, run);
    } else {
        right.evaluated(run);
    }
}

fn literal_identity(key: &Key) -> bool {
    let Key::File(file) = key else {
        return true;
    };
    !file.path.starts_with('/')
        && !file.path.contains(['%', ':', '\\'])
        && !file.path.chars().any(char::is_whitespace)
        && !file.path.split('/').any(|part| matches!(part, "." | ".."))
        && file
            .dv
            .as_ref()
            .is_none_or(|(storage, _, _)| storage == "i")
}
