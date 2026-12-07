//! Shares qualified state joins and retained-payload comparison across artifact roots.

use std::collections::{BTreeMap, BTreeSet};

use delta_kernel::arrow::datatypes::{DataType, Field};

use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{Disposition, EvidenceRef, Subject};

use super::Checkpoint;
use super::actions::{FileKey, absent, file_key};
use super::replay::State;

/// Compares supported retained member facts; permitted checkpoint projections are explicit.
pub(in crate::lint) fn compare_action(
    name: &str,
    expected: &Node,
    actual: &Node,
    run: &mut RuleRun<'_>,
) {
    if name == "add" {
        crate::lint::stats::compare(expected, actual, run);
    }
    let fields: &[&str] = match name {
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
            "configuration",
            "createdTime",
        ],
        "domainMetadata" => &["domain", "configuration", "removed"],
        "txn" => &["appId", "version", "lastUpdated"],
        "checkpointMetadata" => &["version", "tags"],
        "sidecar" => &["path", "sizeInBytes", "modificationTime", "tags"],
        "add" => &[
            "path",
            "partitionValues",
            "size",
            "modificationTime",
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
            "tags",
            "clusteringProvider",
        ],
        "remove" => &[
            "path",
            "deletionTimestamp",
            "partitionValues",
            "size",
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
        ],
        _ => &[],
    };
    if !expected.kind(Kind::Object) {
        actual.block(run, "latest independent original action unavailable");
        return;
    }
    let Ok(schema) = crate::lint::structure::action_schema() else {
        actual.block(run, "canonical action schema is unavailable");
        return;
    };
    let Ok(action_field) = schema.field_with_name(name) else {
        actual.block(run, "canonical action schema is unavailable");
        return;
    };
    let DataType::Struct(canonical) = action_field.data_type() else {
        actual.block(run, "canonical action schema is not a struct");
        return;
    };
    for field in fields {
        let left = expected.field(field);
        let right = actual.field(field);
        if name == "remove" && absent(&right) {
            continue;
        }
        let Some(contract) = canonical
            .iter()
            .find(|candidate| candidate.name() == *field)
        else {
            right.block(run, "canonical comparison field is unavailable");
            continue;
        };
        if !qualified_original(contract, &left, &right, &format!("{name}.{field}"), run) {
            continue;
        }
        if matches!(*field, "readerFeatures" | "writerFeatures") {
            comparison(
                &left,
                &right,
                string_set(&left)
                    .zip(string_set(&right))
                    .map(|(left, right)| left == right),
                &format!("{name}.{field}"),
                run,
            );
        } else {
            compare_field(
                contract,
                &left,
                &right,
                &format!("{name}.{field}"),
                run,
                qualified_original,
            );
        }
    }
}

/// Walks retained canonical fields with the caller's original-value and leaf qualification.
pub(super) fn compare_field(
    field: &Field,
    left: &Node,
    right: &Node,
    path: &str,
    run: &mut RuleRun<'_>,
    descend: fn(&Field, &Node, &Node, &str, &mut RuleRun<'_>) -> bool,
) {
    if !descend(field, left, right, path, run) {
        return;
    }
    if absent(left) || absent(right) || right.uncertain() {
        compare_value(left, right, path, run);
        return;
    }
    match field.data_type() {
        DataType::Struct(fields) if left.kind(Kind::Object) && right.kind(Kind::Object) => {
            for field in fields {
                compare_field(
                    field,
                    &left.field(field.name()),
                    &right.field(field.name()),
                    &format!("{path}.{}", field.name()),
                    run,
                    descend,
                );
            }
        }
        DataType::Map(entries, _) if left.kind(Kind::Object) && right.kind(Kind::Object) => {
            let DataType::Struct(fields) = entries.data_type() else {
                right.block(run, "canonical map entries are unavailable");
                return;
            };
            let Some(value) = fields.get(1) else {
                right.block(run, "canonical map value is unavailable");
                return;
            };
            let left_keys = left
                .members()
                .into_iter()
                .map(|(key, _)| key)
                .collect::<BTreeSet<_>>();
            let right_keys = right
                .members()
                .into_iter()
                .map(|(key, _)| key)
                .collect::<BTreeSet<_>>();
            comparison(left, right, Some(left_keys == right_keys), path, run);
            for key in left_keys.intersection(&right_keys) {
                compare_field(
                    value,
                    &left.field(key),
                    &right.field(key),
                    &format!("{path}.{key}"),
                    run,
                    descend,
                );
            }
        }
        DataType::List(element) if left.kind(Kind::Array) && right.kind(Kind::Array) => {
            let a = left.elements();
            let b = right.elements();
            comparison(left, right, Some(a.len() == b.len()), path, run);
            for (index, (a, b)) in a.iter().zip(&b).enumerate() {
                compare_field(element, a, b, &format!("{path}[{index}]"), run, descend);
            }
        }
        _ => compare_value(left, right, path, run),
    }
}

pub(in crate::lint) fn parsed_projections(actual: &Node, run: &mut RuleRun<'_>) {
    for field in ["stats_parsed", "partitionValues_parsed"] {
        let projection = actual.field(field);
        if absent(&projection) {
            continue;
        }
        if projection.require(Kind::Object, false, run) && field == "stats_parsed" {
            parsed_count(&projection.field("numRecords"), run);
            projection
                .field("tightBounds")
                .require(Kind::Boolean, false, run);
            for bounds in ["minValues", "maxValues"] {
                projection.field(bounds).require(Kind::Object, false, run);
            }
            let nulls = projection.field("nullCount");
            if nulls.require(Kind::Object, false, run) {
                parsed_null_counts(&nulls, run);
            }
        }
        // Shape/count checks cannot prove equality without historical schema and mapping facts.
        projection.block(
            run,
            format!(
                "{field} comparison requires original values with qualified schema and mapping"
            ),
        );
    }
}

/// Compares every retained governing candidate against the independent qualified witness.
pub(in crate::lint) fn singleton(
    expected: &Node,
    cp: &Checkpoint,
    name: &str,
    run: &mut RuleRun<'_>,
) {
    if !expected.kind(Kind::Object) {
        expected.block(run, "independent governing action is unavailable");
        return;
    }
    let candidates = cp
        .root_actions()
        .iter()
        .filter(|action| action.name == name)
        .collect::<Vec<_>>();
    if candidates.is_empty() && cp.roots_complete {
        missing(
            run,
            cp,
            expected,
            "latest governing action retained in checkpoint root",
            name,
        );
    } else if candidates.len() != 1 {
        expected.block(run, "checkpoint governing singleton is absent or ambiguous");
    }
    for candidate in candidates {
        compare_action(name, expected, &candidate.node, run);
    }
}

/// Matches qualified file populations once; the caller supplies the primitive membership policy.
pub(in crate::lint) fn file_membership(
    cp: &Checkpoint,
    expected: (
        &str,
        &BTreeMap<FileKey, Node>,
        &BTreeMap<FileKey, Node>,
        bool,
    ),
    run: &mut RuleRun<'_>,
    unexpected: impl Fn(&FileKey, bool, bool, &mut Diagnostics<'_, '_>),
    omitted: impl Fn(bool) -> std::result::Result<&'static str, &'static str>,
) {
    let (name, expected, cancelled, closed) = expected;
    let (actual, actual_closed) = checkpoint_files(cp, name, run);
    for (key, nodes) in &actual {
        let Some(node) = unmatched_file(key, nodes, name, expected, run) else {
            continue;
        };
        let cancelled = cancelled.get(key).is_some_and(|n| n.kind(Kind::Object));
        unexpected(
            key,
            cancelled,
            closed,
            &mut Diagnostics::from_prepared(node, node, run),
        );
    }
    for (key, prior) in expected {
        if actual.contains_key(key) {
            continue;
        }
        if !prior.kind(Kind::Object) {
            prior.block(run, "latest original file identity is unavailable");
        } else {
            match omitted(actual_closed) {
                Ok(requirement) => missing(run, cp, prior, requirement, &key.path),
                Err(reason) => prior.block(run, reason),
            }
        }
    }
    if !closed {
        run.block(
            Subject::Artifact(cp.origin.source.source.clone()),
            std::slice::from_ref(&cp.origin),
            "original file population is incomplete",
        );
    }
}

/// Reuses keyed source qualification, duplicate provenance and payload comparison mechanics.
pub(in crate::lint) fn keyed_population(
    cp: &Checkpoint,
    expected: (&str, &str, &BTreeMap<String, Node>, bool),
    run: &mut RuleRun<'_>,
    compare: impl Fn(&str, bool, &mut Diagnostics<'_, '_>) -> bool,
    omitted: impl Fn(
        bool,
        Option<bool>,
        bool,
    ) -> Option<std::result::Result<&'static str, &'static str>>,
) {
    let (name, key, expected, closed) = expected;
    let (actual, actual_closed) = checkpoint_keys(cp, name, key, run);
    for (key, nodes) in &actual {
        keyed_duplicates(nodes, key, run);
        for node in nodes {
            if let Some(prior) = expected.get(key) {
                let removed = prior.field("removed").boolean() == Some(true);
                if compare(
                    key,
                    removed,
                    &mut Diagnostics::from_prepared(node, node, run),
                ) {
                    compare_action(name, prior, node, run);
                }
            } else if closed {
                node.violation(
                    run,
                    "retained action justified by original history",
                    format!("unexpected {name} key {key}"),
                );
            } else {
                node.block(run, "original key enumeration is incomplete");
            }
        }
    }
    for (key, prior) in expected {
        if actual.contains_key(key) {
            continue;
        }
        let usable = prior.kind(Kind::Object);
        let removed = prior.field("removed").boolean();
        match omitted(usable, removed, actual_closed) {
            Some(Ok(requirement)) => missing(run, cp, prior, requirement, key),
            Some(Err(reason)) => prior.block(run, reason),
            None => {}
        }
    }
    if !closed {
        run.block(
            Subject::Artifact(cp.origin.source.source.clone()),
            std::slice::from_ref(&cp.origin),
            "original keyed population is incomplete",
        );
    }
}

/// Resolves the recorded transaction-retention precondition without fabricating a cutoff.
pub(in crate::lint) fn transaction_omission_known(state: &State) -> bool {
    state.metadata.field("configuration").kind(Kind::Object)
        && absent(
            &state
                .metadata
                .field("configuration")
                .field("delta.setTransactionRetentionDuration"),
        )
}

/// Matches prepared file occurrences to original identities, independently of comparison policy.
pub(in crate::lint) fn file_pairs(
    state: &State,
    cp: &Checkpoint,
    run: &mut RuleRun<'_>,
    pair: impl Fn(&str, &Node, &Node, &mut RuleRun<'_>),
    unmatched_add: impl Fn(&Node, &mut RuleRun<'_>),
) {
    for action in &cp.actions {
        let expected = match action.name.as_str() {
            "add" => file_key(&action.node).and_then(|key| state.files.get(&key)),
            "remove" => file_key(&action.node).and_then(|key| state.removes.get(&key)),
            _ => continue,
        };
        if let Some(expected) = expected {
            pair(&action.name, expected, &action.node, run);
        } else if action.name == "add" {
            unmatched_add(&action.node, run);
        }
    }
}

fn checkpoint_files<'a>(
    cp: &'a Checkpoint,
    name: &str,
    run: &mut RuleRun<'_>,
) -> (BTreeMap<FileKey, Vec<&'a Node>>, bool) {
    let mut actual = BTreeMap::<FileKey, Vec<&Node>>::new();
    let mut closed = cp.complete;
    for action in cp.actions.iter().filter(|action| action.name == name) {
        if let Some(key) = file_key(&action.node) {
            actual.entry(key).or_default().push(&action.node);
        } else {
            closed = false;
            action
                .node
                .block(run, "checkpoint file identity is unavailable");
        }
    }
    (actual, closed)
}

fn unmatched_file<'a>(
    key: &FileKey,
    nodes: &[&'a Node],
    name: &str,
    expected: &BTreeMap<FileKey, Node>,
    run: &mut RuleRun<'_>,
) -> Option<&'a Node> {
    if nodes.len() > 1 {
        duplicate(
            nodes,
            "one retained action per file identity",
            format!("{} {name} actions for {}", nodes.len(), key.path),
            run,
        );
    }
    let node = nodes.first().copied()?;
    if let Some(prior) = expected.get(key) {
        if !prior.kind(Kind::Object) {
            prior.block(run, "latest original file identity is ambiguous");
        } else {
            node.evaluated(run);
        }
        None
    } else {
        Some(node)
    }
}

fn checkpoint_keys<'a>(
    cp: &'a Checkpoint,
    name: &str,
    key: &str,
    run: &mut RuleRun<'_>,
) -> (BTreeMap<String, Vec<&'a Node>>, bool) {
    let mut actual = BTreeMap::<String, Vec<&Node>>::new();
    let mut closed = cp.roots_complete;
    for action in cp
        .root_actions()
        .iter()
        .filter(|action| action.name == name)
    {
        let field = action.node.field(key);
        if let Some(key) = field.string() {
            actual.entry(key.into()).or_default().push(&action.node);
        } else {
            closed = false;
            field.block(run, "checkpoint reconciliation key is unavailable");
        }
    }
    (actual, closed)
}

fn keyed_duplicates(nodes: &[&Node], key: &str, run: &mut RuleRun<'_>) {
    if nodes.len() != 1 {
        duplicate(
            nodes,
            "one retained action per reconciliation key",
            format!("{} occurrences of {key}", nodes.len()),
            run,
        );
    }
}

fn parsed_null_counts(node: &Node, run: &mut RuleRun<'_>) {
    for (_, child) in node.members() {
        if child.kind(Kind::Object) {
            parsed_null_counts(&child, run);
        } else {
            parsed_count(&child, run);
        }
    }
}

fn parsed_count(node: &Node, run: &mut RuleRun<'_>) {
    if node.require(Kind::Integer, false, run) && node.integer().is_some_and(|count| count < 0) {
        node.violation(run, "nonnegative parsed statistic count", "negative count");
    }
}

pub(super) fn string_set(node: &Node) -> Option<BTreeSet<String>> {
    if absent(node) {
        return Some(BTreeSet::new());
    }
    if !node.kind(Kind::Array) {
        return None;
    }
    node.elements()
        .iter()
        .map(|node| node.string().map(str::to_owned))
        .collect()
}

pub(super) fn compare_map(left: &Node, right: &Node, field: &str, run: &mut RuleRun<'_>) {
    if !left.kind(Kind::Object) || !right.kind(Kind::Object) {
        compare_value(left, right, field, run);
        return;
    }
    let left_keys = left
        .members()
        .into_iter()
        .map(|(key, _)| key)
        .collect::<BTreeSet<_>>();
    let right_keys = right
        .members()
        .into_iter()
        .map(|(key, _)| key)
        .collect::<BTreeSet<_>>();
    comparison(left, right, Some(left_keys == right_keys), field, run);
    for key in left_keys.intersection(&right_keys) {
        compare_value(
            &left.field(key),
            &right.field(key),
            &format!("{field}.{key}"),
            run,
        );
    }
}

pub(super) fn compare_value(left: &Node, right: &Node, field: &str, run: &mut RuleRun<'_>) {
    if left.uncertain() || right.uncertain() {
        comparison(left, right, None, field, run);
    } else if absent(left) || absent(right) {
        comparison(left, right, Some(absent(left) && absent(right)), field, run);
    } else if left.kind(Kind::Array) && right.kind(Kind::Array) {
        let left_elements = left.elements();
        let right_elements = right.elements();
        comparison(
            left,
            right,
            Some(left_elements.len() == right_elements.len()),
            field,
            run,
        );
        for (index, (left, right)) in left_elements.iter().zip(&right_elements).enumerate() {
            compare_value(left, right, &format!("{field}[{index}]"), run);
        }
    } else if left.kind(Kind::Object) && right.kind(Kind::Object) {
        let left_members = left.members();
        let right_members = right.members();
        let names = left_members
            .iter()
            .chain(&right_members)
            .map(|(key, _)| key.clone())
            .collect::<BTreeSet<_>>();
        if names.is_empty() {
            right.evaluated(run);
        }
        for key in names {
            compare_value(
                &left.field(&key),
                &right.field(&key),
                &format!("{field}.{key}"),
                run,
            );
        }
    } else {
        let equal = if let Some(value) = left.string() {
            right.string().map(|other| value == other)
        } else if let Some(value) = left.integer() {
            right.integer().map(|other| value == other)
        } else if let Some(value) = left.boolean() {
            right.boolean().map(|other| value == other)
        } else {
            None
        };
        comparison(left, right, equal, field, run);
    }
}

pub(super) fn comparison(
    left: &Node,
    right: &Node,
    equal: Option<bool>,
    field: &str,
    run: &mut RuleRun<'_>,
) {
    match equal {
        Some(false) => {
            let mut origins = right.origins().to_vec();
            origins.extend_from_slice(left.origins());
            run.violation(
                right.subject.clone(),
                &origins,
                "checkpoint retained member equals independent original state",
                format!("{field} differs"),
            );
            right.evaluated(run);
        }
        Some(true) => right.evaluated(run),
        None => right.block(
            run,
            format!("independent comparison of {field} is unavailable"),
        ),
    }
}

fn qualified_original(
    field: &Field,
    left: &Node,
    right: &Node,
    path: &str,
    run: &mut RuleRun<'_>,
) -> bool {
    let kind = match field.data_type() {
        DataType::Utf8 => Kind::String,
        DataType::Int32 | DataType::Int64 => Kind::Integer,
        DataType::Boolean => Kind::Boolean,
        DataType::Struct(_) | DataType::Map(_, _) => Kind::Object,
        DataType::List(_) => Kind::Array,
        _ => {
            right.block(
                run,
                format!("canonical comparison type for {path} is unavailable"),
            );
            return false;
        }
    };
    if (!left.uncertain() && field.is_nullable() && absent(left)) || left.kind(kind) {
        return true;
    }
    let mut origins = right.origins().to_vec();
    origins.extend_from_slice(left.origins());
    run.block(
        right.subject.clone(),
        &origins,
        format!("original {path} lacks its qualified canonical value"),
    );
    false
}

fn missing(run: &mut RuleRun<'_>, cp: &Checkpoint, expected: &Node, requirement: &str, key: &str) {
    let mut origins = vec![cp.origin.clone()];
    origins.extend_from_slice(expected.origins());
    let subject = Subject::ActionField {
        action: EvidenceRef {
            origin: cp.origin.clone(),
            ordinals: Vec::new(),
        },
        path: vec![crate::lint::PathSegment::Key(key.into())],
    };
    run.violation(
        subject.clone(),
        &origins,
        requirement,
        format!("missing {key}"),
    );
    run.finish_subject(subject, Disposition::Evaluated);
}

fn duplicate(nodes: &[&Node], requirement: &str, observed: String, run: &mut RuleRun<'_>) {
    if let Some(node) = nodes.first() {
        let origins = nodes
            .iter()
            .flat_map(|node| node.origins().iter().cloned())
            .collect::<Vec<_>>();
        run.violation(node.subject.clone(), &origins, requirement, observed);
        node.evaluated(run);
    }
}
