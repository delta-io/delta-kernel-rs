//! Prepared statistics and partition declarations shared by retained-file comparisons.

pub(super) mod clustering;
pub(in crate::lint) mod queries;
pub(super) mod visitors;

mod checks;
mod numbers;
mod prepare;
mod retained;
mod scalars;
pub(super) use checks::{nonnegative, source_issues};
pub(super) use retained::{bind_collection, bind_retained, prepare_collection, prepare_retained};

pub(super) use prepare::{Source, Sources, prepare_actions};

use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, PathSegment, Subject};
use delta_kernel::schema::{DataType, StructType};

/// Returns an independently prepared physical row count, retaining its original witnesses.
pub(super) fn num_records(file: &Node) -> Fact<u64> {
    let mut count = file.field("stats").embedded().field("numRecords");
    if count.integer().is_none()
        && let Some(previous) = file.document(&file_count_key(file))
    {
        count = previous;
    }
    match count.integer().and_then(|n| u64::try_from(n).ok()) {
        Some(value) => Fact::Usable {
            value,
            origins: count.origins().to_vec(),
        },
        None if count.absent() => Fact::Absent {
            origins: count.origins().to_vec(),
        },
        None => Fact::Unavailable {
            reason: "independent statistics record count unavailable".into(),
            origins: count.origins().to_vec(),
        },
    }
}

pub(super) fn inherit_file_origin(file: Node, previous: &Node) -> Node {
    let metadata = file_metadata(previous);
    let mut result = if let Some(metadata) = metadata {
        attach_file_metadata(file, &metadata)
    } else {
        file
    };
    let count = previous.field("stats").embedded().field("numRecords");
    if count.integer().is_some() {
        result = {
            let key = file_count_key(&result);
            result.with_document(key, &count)
        };
    }
    result
}

/// Borrows the emission schema selected by the shared replay cursor, never the latest schema.
pub(super) fn emission_schema(file: &Node) -> Option<Node> {
    file.document(&schema_key(file))
}

pub(super) fn emission_metadata(file: &Node) -> Option<Node> {
    file.document(&metadata_key(file))
}

/// Returns the original physical-file schema association, independent of stats recomputation.
pub(super) fn file_metadata(file: &Node) -> Option<Node> {
    let metadata = file.document(&file_key(file))?;
    let schema = file_schema(file)?;
    let key = metadata.field("schemaString").subject;
    Some(metadata.with_document(key, &schema))
}

pub(super) fn file_schema(file: &Node) -> Option<Node> {
    file.document(&file_schema_key(file))
}

pub(super) fn attach_file_metadata(file: Node, metadata: &Node) -> Node {
    let schema = metadata.field("schemaString").embedded();
    let schema_key = file_schema_key(&file);
    let metadata_key = file_key(&file);
    file.with_document(schema_key, &schema)
        .with_document(metadata_key, metadata)
}

/// Compares independently usable declarations without requiring a bound schema for counts.
pub(super) fn compare(expected: &Node, actual: &Node, run: &mut RuleRun<'_>) {
    checks::source_issues(actual, false, run);
    checks::source_issues(actual, true, run);
    let stats = expected.field("stats").embedded();
    let json = actual.field("stats");
    if !absent(&json) {
        compare_stats(expected, actual, &stats, &json.embedded(), false, run);
    }
    let parsed = actual.field("stats_parsed");
    if !absent(&parsed) {
        for field in ["minValues", "maxValues"] {
            check_types(actual, &parsed.field(field), &mut Vec::new(), run);
        }
        compare_stats(expected, actual, &stats, &parsed, true, run);
    }
    let partitions = actual.field("partitionValues_parsed");
    if !absent(&partitions) && partitions.require(Kind::Object, false, run) {
        check_types(actual, &partitions, &mut Vec::new(), run);
        for (name, value) in partitions.members() {
            let source = expected.field("partitionValues").field(&name);
            if let Some(original) = expected.document(&source.subject) {
                equal(
                    &original,
                    &value,
                    original
                        .scalar()
                        .zip(value.scalar())
                        .and_then(|(a, b)| scalars::equal(&a, &b, false)),
                    run,
                );
            } else {
                value.block(
                    run,
                    "partition scalar requires qualified schema and serialization",
                );
            }
        }
    } else if !absent(&partitions) {
        partitions.block(run, "parsed partition object comparison is unavailable");
    }
}

fn file_count_key(file: &Node) -> Subject {
    context_key(file, "physical-file-origin-record-count")
}

fn file_schema_key(file: &Node) -> Subject {
    context_key(file, "physical-file-origin-schema")
}

fn file_key(file: &Node) -> Subject {
    context_key(file, "physical-file-origin-metadata")
}

fn metadata_key(file: &Node) -> Subject {
    context_key(file, "statistics-emission-metadata")
}

fn schema_key(file: &Node) -> Subject {
    context_key(file, "statistics-emission-schema")
}

fn materialization_key(file: &Node) -> Subject {
    context_key(file, "statistics-materialization-metadata")
}

fn context_key(file: &Node, name: &str) -> Subject {
    match &file.subject {
        Subject::Occurrence(evidence) => Subject::ActionField {
            action: evidence.clone(),
            path: vec![PathSegment::Key(name.into())],
        },
        Subject::ActionField { action, path } => {
            let mut path = path.clone();
            path.push(PathSegment::Key(name.into()));
            Subject::ActionField {
                action: action.clone(),
                path,
            }
        }
        _ => Subject::MetadataField(vec![PathSegment::Key(name.into())]),
    }
}

fn type_key(file: &Node, path: &[String]) -> Subject {
    let mut key = context_key(file, "materialized-column-type");
    if let Subject::ActionField { path: fields, .. } | Subject::MetadataField(fields) = &mut key {
        fields.extend(path.iter().cloned().map(PathSegment::Key));
    }
    key
}

fn check_types(action: &Node, values: &Node, path: &mut Vec<String>, run: &mut RuleRun<'_>) {
    for (name, value) in values.members() {
        path.push(name);
        if value.kind(Kind::Object) {
            check_types(action, &value, path, run);
        } else {
            match action
                .document(&type_key(action, path))
                .and_then(|node| node.scalar())
                .zip(value.scalar())
            {
                Some((expected, actual)) if expected.data_type() != actual.data_type() => value
                    .violation(
                        run,
                        "projection type matches checkpoint-version physical column",
                        format!(
                            "expected {}, observed {}",
                            expected.data_type(),
                            actual.data_type()
                        ),
                    ),
                Some(_) => value.evaluated(run),
                None => value.block(run, "checkpoint-version projection type is not qualified"),
            }
        }
        path.pop();
    }
}

fn compare_stats(
    expected_file: &Node,
    file: &Node,
    original: &Node,
    retained: &Node,
    parsed: bool,
    run: &mut RuleRun<'_>,
) {
    if !retained.require(Kind::Object, false, run) {
        retained.block(run, "retained statistics object is unavailable");
        return;
    }
    let nulls = retained.field("nullCount");
    if !absent(&nulls) && retained.field("numRecords").integer().is_some() {
        let schema = emission_metadata(file)
            .and_then(|metadata| prepare::physical_schema(&metadata))
            .or_else(|| {
                file_metadata(expected_file)
                    .and_then(|metadata| prepare::physical_schema(&metadata))
            });
        if let Some(schema) = schema {
            check_null_population(&nulls, &schema, checks::row_population(file, retained), run);
        } else {
            nulls.block(
                run,
                "retained null-count column population is not qualified",
            );
        }
    }
    compare_count(
        &original.field("numRecords"),
        &retained.field("numRecords"),
        run,
    );
    let explicit = retained.field("tightBounds");
    if !absent(&explicit) && !explicit.require(Kind::Boolean, false, run) {
        explicit.block(run, "retained tightness comparison is unavailable");
    }
    let before = original.field("tightBounds");
    let before = if before.absent() {
        Some(true)
    } else {
        before.boolean()
    };
    let after = if explicit.absent() && !parsed {
        Some(true)
    } else {
        explicit.boolean()
    };
    if let Some((before, after)) = before.zip(after) {
        equal(
            &original.field("tightBounds"),
            &explicit,
            Some(before == after),
            run,
        );
    }
    for field in ["nullCount", "minValues", "maxValues"] {
        let value = retained.field(field);
        if absent(&value) {
            value.inapplicable(run);
            continue;
        }
        if !value.require(Kind::Object, false, run) {
            value.block(run, "statistics projection comparison requires an object");
            continue;
        }
        if before.zip(after).is_some_and(|(a, b)| a != b) {
            value.block(run, "statistics populations have different tightness");
            continue;
        }
        if field == "nullCount" {
            compare_nulls(&original.field(field), &value, run);
        } else {
            compare_bounds(&original.field(field), &value, run);
        }
    }
}

fn check_null_population(
    values: &Node,
    schema: &StructType,
    limit: (Option<i64>, Option<bool>),
    run: &mut RuleRun<'_>,
) {
    for (name, value) in values.members() {
        match schema.field(&name).map(|field| field.data_type()) {
            Some(DataType::Struct(child)) if value.kind(Kind::Object) => {
                check_null_population(&value, child, limit, run);
            }
            Some(_) if !value.kind(Kind::Object) => checks::null_tree(&value, limit, run),
            _ => value.block(
                run,
                "retained null-count path has an unresolved or repeated population",
            ),
        }
    }
}

fn compare_count(left: &Node, right: &Node, run: &mut RuleRun<'_>) {
    if absent(right) {
        return;
    }
    if right.require(Kind::Integer, false, run) {
        if right.integer().is_some_and(|value| value < 0) {
            right.violation(run, "nonnegative record count", "negative record count");
        }
        equal(
            left,
            right,
            left.integer().zip(right.integer()).map(|(a, b)| a == b),
            run,
        );
    } else {
        right.block(run, "retained count comparison requires an integer");
    }
}

fn equal(left: &Node, right: &Node, equal: Option<bool>, run: &mut RuleRun<'_>) {
    match equal {
        Some(false) => {
            let mut origins = right.origins().to_vec();
            origins.extend_from_slice(left.origins());
            run.violation(
                right.subject.clone(),
                &origins,
                "retained declaration agrees with independent original value",
                "statistics or partition declaration differs".into(),
            );
            right.evaluated(run);
        }
        Some(true) => right.evaluated(run),
        None => right.block(run, "independent original scalar is unavailable"),
    }
}

fn absent(node: &Node) -> bool {
    node.absent() || node.null()
}

fn compare_nulls(left: &Node, right: &Node, run: &mut RuleRun<'_>) {
    if absent(right) {
        return;
    }
    if right.kind(Kind::Object) {
        for (key, child) in right.members() {
            compare_nulls(&left.field(&key), &child, run);
        }
    } else {
        compare_count(left, right, run);
    }
}

fn compare_bounds(left: &Node, right: &Node, run: &mut RuleRun<'_>) {
    if absent(right) {
        return;
    }
    if right.kind(Kind::Object) {
        for (key, child) in right.members() {
            compare_bounds(&left.field(&key), &child, run);
        }
    } else {
        equal(
            left,
            right,
            left.scalar()
                .zip(right.scalar())
                .and_then(|(left, right)| scalars::equal(&left, &right, true)),
            run,
        );
    }
}
