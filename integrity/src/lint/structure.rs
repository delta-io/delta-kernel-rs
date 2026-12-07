//! Structural validation of original action JSON and native Arrow batches.
//!
//! The standard Arrow reader is a typed projection, not evidence that source JSON conformed to its
//! schema. Source checks retain raw occurrences separately, including fields the reader ignores.

#[path = "structure/engine_data.rs"]
mod engine_data;

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::{Arc, LazyLock};

use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::array::{
    Array, FixedSizeListArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
    ListViewArray, MapArray, RecordBatch, StringArray, StringViewArray, StructArray,
};
use delta_kernel::arrow::compute::{CastOptions, cast_with_options};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use delta_kernel::arrow::error::ArrowError;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::Plan;
use delta_kernel::{Engine, KernelError, KernelResult};

use self::engine_data::{ConversionFailure, to_arrow};
pub(in crate::lint) use self::engine_data::{query_to_arrow, validate_query_schema};
use super::facts::CommitEvidence;
use super::report::Builder;
use super::rules::RuleRun;
use super::{
    Config, DiagnosticKind, Disposition, EvidenceRef, InspectionFailure, Location, PathSegment,
    RawValue, Report, SourceId, Subject, VersionEnvironment,
};

/// Inspects all native Arrow batches belonging to one commit at the supplied version.
///
/// Uses the same structural and semantic metadata checks as original-JSON inspection. Native rows
/// have logical row origins, without original JSON bytes or byte spans. Source-only checks remain
/// blocked. Versions after zero require preceding state, which this single-commit input does not
/// supply; independently usable current facts are still checked.
pub fn inspect_arrow(batches: &[RecordBatch], version: u64, config: &Config) -> Report {
    inspect_arrow_with_errors(batches, version, config, Vec::new(), Vec::new())
}

/// Executes one declarative action plan and inspects all returned batches as one commit.
///
/// Plan output uses the same backend as [`inspect_arrow`]. Unsupported conversions retain blocked
/// coverage. Executor, stream and getter failures return an owned partial report with observations
/// already acquired. Disabling both groups returns before executing the plan.
pub fn inspect_plan(
    engine: &PlanBasedEngine,
    plan: Plan,
    version: u64,
    config: &Config,
) -> Result<Report, InspectionFailure> {
    if !config.has_enabled() {
        return Ok(inspect_arrow(&[], version, config));
    }
    let mut batches = Vec::new();
    let mut errors = Vec::new();
    let mut conversion_issues = Vec::new();
    let schema: KernelResult<Schema> = plan
        .schema
        .as_ref()
        .try_into_arrow()
        .map_err(KernelError::from);
    let result = engine
        .require_plan_executor()
        .and_then(|executor| executor.execute_plan(plan))
        .and_then(|result| result.into_data());
    match (schema, result) {
        (Ok(schema), Ok(stream)) => {
            for (index, data) in stream.enumerate() {
                let origin = native_evidence(version, index, 0);
                let converted = match data {
                    Ok(data) => to_arrow(data.as_ref(), &schema, &origin, &mut conversion_issues),
                    Err(error) => Err(ConversionFailure::Operational(error)),
                };
                match converted {
                    Ok(batch) => batches.push(batch),
                    Err(ConversionFailure::Unsupported(reason)) => {
                        let mut gap = issue(
                            &origin,
                            DiagnosticKind::Blocked,
                            "faithful Arrow conversion",
                            reason,
                        );
                        gap.rule = "LOG.STRUCTURE";
                        conversion_issues.push(gap);
                        batches.push(RecordBatch::new_empty(Arc::new(Schema::empty())));
                    }
                    Err(ConversionFailure::Operational(error)) => {
                        errors.push(super::ExecutionError {
                            operation: "plan action batch".into(),
                            source: Some(format!("batch {index}")),
                            message: error.to_string(),
                        });
                        batches.push(RecordBatch::new_empty(Arc::new(Schema::empty())));
                    }
                }
            }
        }
        (Err(error), _) | (_, Err(error)) => errors.push(super::ExecutionError {
            operation: "action plan".into(),
            source: None,
            message: error.to_string(),
        }),
    }
    let report =
        inspect_arrow_with_errors(&batches, version, config, errors.clone(), conversion_issues);
    if let crate::lint::Execution::Failed(errors) = report.execution() {
        Err(InspectionFailure::Operational {
            errors: errors.clone(),
            partial: Box::new(report),
        })
    } else {
        Ok(report)
    }
}

/// Returns the canonical Kernel action schema converted to Arrow, retaining required fields.
pub(super) fn action_schema() -> Result<SchemaRef, ArrowError> {
    static SCHEMA: LazyLock<Result<SchemaRef, String>> = LazyLock::new(|| {
        let schema: Schema = get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .map_err(|error: ArrowError| error.to_string())?;
        Ok(Arc::new(schema))
    });
    SCHEMA
        .as_ref()
        .cloned()
        .map_err(|error| ArrowError::SchemaError(error.clone()))
}

/// Reads one original line with the standard Arrow reader, without primitive coercion.
pub(super) fn read_line(line: &[u8], schema: SchemaRef) -> Result<RecordBatch, ArrowError> {
    let mut reader =
        ReaderBuilder::new(Arc::new(nullable_schema(&schema))).build(Cursor::new(line))?;
    let batch = reader
        .next()
        .ok_or_else(|| ArrowError::JsonError("no action row decoded".into()))??;
    if batch.num_rows() != 1 || reader.next().is_some() {
        return Err(ArrowError::JsonError(
            "expected one original action row".into(),
        ));
    }
    Ok(batch)
}

pub(super) const FAMILIES: &[&str] = &[
    "LOG.STRUCTURE",
    "metadata.fields",
    "metadata.map",
    "metadata.protocol.fields",
    "metadata.domain.fields",
    "metadata.txn.fields",
    "metadata.protocol.features",
];

/// One structural observation, suitable for caching with its original action witness.
#[derive(Clone)]
pub(super) struct SourceIssue {
    pub rule: &'static str,
    pub subject: Subject,
    pub origin: Location,
    pub kind: DiagnosticKind,
    pub expected: String,
    pub observed: String,
}

/// Prepares source shape findings once with the action's original occurrence identity.
/// Checks actual artifact declarations and cells at binary row origins, without projection.
pub(super) fn artifact_issues(
    batch: &RecordBatch,
    origin: &Location,
    row_offset: usize,
) -> Vec<SourceIssue> {
    let mut issues = Vec::new();
    let Ok(schema) = action_schema() else {
        return issues;
    };
    let root = EvidenceRef {
        origin: origin.clone(),
        ordinals: Vec::new(),
    };
    for (index, field) in batch.schema().fields().iter().enumerate() {
        if field.name() == "commitInfo" {
            continue;
        }
        if let Ok(expected) = schema.field_with_name(field.name()) {
            let evidence = child(&root, PathSegment::Key(field.name().clone()), index, true);
            walk_schema_type(field, expected, &evidence, true, &mut issues);
        }
    }
    for row in 0..batch.num_rows() {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let array = batch.column(index);
            if value_is_null(array.as_ref(), row) || field.name() == "commitInfo" {
                continue;
            }
            let mut evidence = root.clone();
            evidence.origin.path = vec![
                PathSegment::Index(row_offset + row),
                PathSegment::Key(field.name().clone()),
            ];
            evidence.ordinals = vec![index];
            if let Ok(expected) = schema.field_with_name(field.name()) {
                walk_arrow(array.as_ref(), expected, row, &evidence, &mut issues);
            } else {
                issues.push(issue(
                    &evidence,
                    DiagnosticKind::Blocked,
                    "known checkpoint action schema",
                    "unknown populated action".into(),
                ));
            }
        }
    }
    issues
}

pub(super) fn source_issues(action: &super::ActionOccurrence) -> Vec<SourceIssue> {
    check_schema(
        &action.name,
        &action.value,
        &EvidenceRef {
            origin: action.origin.clone(),
            ordinals: vec![action.ordinal],
        },
    )
}

/// Emits only the current rule's cached source findings, without parsing or walking history.
pub(super) fn emit_issues(issues: &[SourceIssue], run: &mut RuleRun<'_>) {
    for issue in issues.iter().filter(|issue| issue.rule == run.id) {
        emit(run.builder, issue.clone());
    }
}

/// Checks one original action against canonical Kernel structure, retaining every occurrence.
pub(super) fn check_schema(
    name: &str,
    value: &RawValue,
    evidence: &EvidenceRef,
) -> Vec<SourceIssue> {
    let mut issues = Vec::new();
    if name == "commitInfo" || !matches!(value, RawValue::Object(_)) {
        return issues;
    }
    match action_schema() {
        Ok(schema) => {
            if let Ok(field) = schema.field_with_name(name) {
                walk_json(value, field, evidence, &mut issues);
            }
        }
        Err(error) => issues.push(issue(
            evidence,
            DiagnosticKind::Blocked,
            "available canonical action schema",
            error.to_string(),
        )),
    }
    issues
}

pub(super) fn check(
    environment: &VersionEnvironment,
    commits: &[CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    for action in &environment.actions {
        emit_issues(&source_issues(action), run);
    }
    for source in commits
        .iter()
        .filter(|commit| commit.version == environment.version)
        .flat_map(|commit| &commit.sources)
    {
        for (origin, value) in &source.parsed {
            let RawValue::Object(members) = value else {
                continue;
            };
            let remaining = members.iter().any(|(name, _)| {
                !matches!(
                    name.as_str(),
                    "protocol" | "metaData" | "txn" | "domainMetadata" | "commitInfo"
                )
            });
            if !remaining {
                continue;
            }
            if let (Some(span), Ok(schema)) = (&origin.span, action_schema())
                && let Some(line) = source
                    .raw
                    .bytes
                    .get(origin.source.byte_offset..origin.source.byte_offset + span.end)
                && let Err(error) = read_line(line, schema)
            {
                run.block(
                    Subject::Occurrence(EvidenceRef {
                        origin: origin.clone(),
                        ordinals: Vec::new(),
                    }),
                    std::slice::from_ref(origin),
                    format!(
                        "standard Arrow reader rejected original line: {}",
                        error.to_string().chars().take(180).collect::<String>()
                    ),
                );
            }
        }
        for (origin, _) in &source.unclassified {
            run.block(
                Subject::Occurrence(EvidenceRef {
                    origin: origin.clone(),
                    ordinals: Vec::new(),
                }),
                std::slice::from_ref(origin),
                "source action enumeration is incomplete",
            );
        }
    }
    run.finish_commit();
}

fn inspect_arrow_with_errors(
    batches: &[RecordBatch],
    version: u64,
    config: &Config,
    errors: Vec<super::ExecutionError>,
    conversion_issues: Vec<SourceIssue>,
) -> Report {
    let mut builder = Builder::new(version, config);
    if !config.has_enabled() {
        return builder.finish();
    }
    let original_batches = batches;
    let mut conversion_issues = conversion_issues;
    let (prepared_batches, structural_batches) =
        prepare_native_batches(batches, version, &mut conversion_issues);
    let batches = prepared_batches.as_slice();
    builder.scope(vec![version], Vec::new());
    let population_closed = errors.is_empty()
        && !conversion_issues
            .iter()
            .any(|issue| issue.kind == DiagnosticKind::Blocked);
    builder.enumeration_closed(population_closed);
    let schema = match action_schema() {
        Ok(schema) => schema,
        Err(error) => {
            let reason = error.to_string();
            let cause = builder.fact_cause(&Subject::Commit, reason.clone(), &[]);
            builder.coverage(
                "LOG.STRUCTURE",
                Subject::Commit,
                Disposition::Blocked,
                false,
                vec![cause.clone()],
            );
            builder.diagnostic(
                "LOG.STRUCTURE",
                Subject::Commit,
                DiagnosticKind::Blocked,
                &[],
                ("canonical action schema", reason),
                vec![cause],
            );
            return builder.finish();
        }
    };
    for (batch_index, batch) in original_batches.iter().enumerate() {
        let mut schema_origin = native_evidence(version, batch_index, 0);
        schema_origin.origin.source.source = "native-arrow-schema".into();
        schema_origin.origin.source.first_line = 0;
        for (index, field) in batch.schema().fields().iter().enumerate() {
            if field.name() == "commitInfo" {
                continue;
            }
            if let Ok(expected) = schema.field_with_name(field.name()) {
                let evidence = child(
                    &schema_origin,
                    PathSegment::Key(field.name().clone()),
                    index,
                    true,
                );
                let mut issues = Vec::new();
                walk_schema_type(field, expected, &evidence, true, &mut issues);
                for issue in issues {
                    emit(&mut builder, issue);
                }
            }
        }
        let batch = &structural_batches[batch_index];
        for row in 0..batch.num_rows() {
            let origin = Location {
                source: SourceId {
                    version,
                    source: "native-arrow".into(),
                    occurrence: batch_index,
                    first_line: row + 1,
                    byte_offset: 0,
                },
                path: Vec::new(),
                unique: true,
                span: None,
            };
            let subject = Subject::Occurrence(EvidenceRef {
                origin: origin.clone(),
                ordinals: Vec::new(),
            });
            let populated = batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .filter(|(field, array)| {
                    schema.field_with_name(field.name()).is_ok()
                        && !value_is_null(array.as_ref(), row)
                })
                .count();
            let unknown =
                batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .any(|(field, array)| {
                        schema.field_with_name(field.name()).is_err()
                            && !value_is_null(array.as_ref(), row)
                    });
            if populated == 0 && unknown {
                let reason = "unknown populated columns prevent establishing a known action";
                let cause =
                    builder.fact_cause(&subject, reason.into(), std::slice::from_ref(&origin));
                builder.coverage(
                    "LOG.ACTION",
                    subject.clone(),
                    Disposition::Blocked,
                    true,
                    vec![cause.clone()],
                );
                builder.diagnostic(
                    "LOG.ACTION",
                    subject.clone(),
                    DiagnosticKind::Blocked,
                    std::slice::from_ref(&origin),
                    ("one known action", reason),
                    vec![cause],
                );
            } else if populated != 1 {
                builder.diagnostic(
                    "LOG.ACTION",
                    subject.clone(),
                    DiagnosticKind::Violation,
                    std::slice::from_ref(&origin),
                    (
                        "exactly one populated action per row",
                        format!("{populated} populated actions"),
                    ),
                    Vec::new(),
                );
            }
            builder.coverage(
                "LOG.ACTION",
                subject,
                Disposition::Evaluated,
                true,
                Vec::new(),
            );
        }
    }
    {
        for (batch_index, batch) in structural_batches.iter().enumerate() {
            for row in 0..batch.num_rows() {
                let root = EvidenceRef {
                    origin: Location {
                        source: SourceId {
                            version,
                            source: "native-arrow".into(),
                            occurrence: batch_index,
                            first_line: row + 1,
                            byte_offset: 0,
                        },
                        path: Vec::new(),
                        unique: true,
                        span: None,
                    },
                    ordinals: Vec::new(),
                };
                for (index, (field, array)) in batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .enumerate()
                {
                    if value_is_null(array.as_ref(), row) || field.name() == "commitInfo" {
                        continue;
                    }
                    let evidence =
                        child(&root, PathSegment::Key(field.name().clone()), index, true);
                    let mut issues = Vec::new();
                    if let Ok(expected) = schema.field_with_name(field.name()) {
                        walk_arrow(array.as_ref(), expected, row, &evidence, &mut issues);
                    } else {
                        issues.push(issue(
                            &evidence,
                            DiagnosticKind::Blocked,
                            "known canonical action schema",
                            "unknown populated action column".into(),
                        ));
                    }
                    for issue in issues {
                        emit(&mut builder, issue);
                    }
                }
            }
        }
    }
    for issue in conversion_issues {
        emit(&mut builder, issue);
    }
    for id in FAMILIES
        .iter()
        .copied()
        .chain(std::iter::once("LOG.ACTION"))
    {
        if !super::rules::descriptor(id)
            .is_some_and(|descriptor| builder.report.config().selects(descriptor.group))
        {
            continue;
        }
        let causes: Vec<_> = builder
            .report
            .coverage()
            .iter()
            .filter(|entry| entry.rule == id && entry.subject != Subject::Commit)
            .flat_map(|entry| entry.causes.clone())
            .collect();
        let mut causes = causes;
        if !population_closed {
            let reason = "typed plan output population is incomplete";
            let cause = builder.fact_cause(&Subject::Commit, reason.into(), &[]);
            builder.diagnostic(
                id,
                Subject::Commit,
                DiagnosticKind::Blocked,
                &[],
                ("complete action batch population", reason),
                vec![cause.clone()],
            );
            causes.push(cause);
        }
        let disposition = if causes.is_empty() {
            Disposition::Evaluated
        } else {
            Disposition::Blocked
        };
        builder.coverage(id, Subject::Commit, disposition, population_closed, causes);
    }
    super::rules::dispatch_metadata_arrow(batches, version, &mut builder);
    for id in super::rules::artifact_ids() {
        if !super::rules::descriptor(id).is_some_and(|d| builder.report.config().selects(d.group)) {
            continue;
        }
        let mut run = RuleRun {
            builder: &mut builder,
            id,
            closed: false,
        };
        run.block(
            Subject::Commit,
            &[],
            "original artifact listing and bytes are unavailable for native action input",
        );
        run.finish_commit();
    }
    for id in [
        "LOG.JSON",
        "LOG.DUPLICATE_KEY",
        "LOG.UNKNOWN_FIELD",
        "LOG.BASELINE",
        "LOG.HISTORY",
    ] {
        let message = "original JSON bytes are unavailable for native Arrow or plan output";
        let cause = builder.fact_cause(&Subject::Commit, message.into(), &[]);
        builder.coverage(
            id,
            Subject::Commit,
            Disposition::Blocked,
            false,
            vec![cause.clone()],
        );
        builder.diagnostic(
            id,
            Subject::Commit,
            DiagnosticKind::Blocked,
            &[],
            ("original source evidence", message),
            vec![cause],
        );
    }
    builder.fail(errors);
    builder.finish()
}

fn prepare_native_batches(
    batches: &[RecordBatch],
    version: u64,
    issues: &mut Vec<SourceIssue>,
) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let mut semantic = Vec::with_capacity(batches.len());
    let mut structural = Vec::with_capacity(batches.len());
    let canonical = action_schema().ok();
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    for (batch_index, batch) in batches.iter().enumerate() {
        let mut fields = batch.schema().fields().to_vec();
        let mut columns = batch.columns().to_vec();
        let mut rejected = false;
        for (index, field) in batch.schema().fields().iter().enumerate() {
            if !canonical
                .as_ref()
                .is_some_and(|schema| schema.field_with_name(field.name()).is_ok())
            {
                continue;
            }
            let target = native_plain_type(field.data_type());
            let converted = if &target == field.data_type() {
                Ok(columns[index].clone())
            } else {
                cast_with_options(columns[index].as_ref(), &target, &options)
            };
            match converted {
                Ok(array) => {
                    fields[index] = Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(array.data_type().clone())
                            .with_nullable(true),
                    );
                    columns[index] = array;
                }
                Err(error) => {
                    rejected = true;
                    let mut origin = native_evidence(version, batch_index, 0);
                    origin.origin.source.source = "native-arrow-schema".into();
                    origin.origin.source.first_line = 0;
                    let origin =
                        child(&origin, PathSegment::Key(field.name().clone()), index, true);
                    let mut gap = issue(
                        &origin,
                        DiagnosticKind::Blocked,
                        "faithful standard Arrow normalization",
                        format!(
                            "encoding cannot be normalized: {}",
                            error.to_string().chars().take(180).collect::<String>()
                        ),
                    );
                    gap.rule = "LOG.STRUCTURE";
                    issues.push(gap);
                }
            }
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        ));
        match RecordBatch::try_new_with_options(
            schema,
            columns,
            &delta_kernel::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(batch.num_rows())),
        ) {
            Ok(visible) => {
                semantic.push(if rejected {
                    RecordBatch::new_empty(Arc::new(Schema::empty()))
                } else {
                    visible.clone()
                });
                structural.push(visible);
            }
            Err(error) => {
                let mut origin = native_evidence(version, batch_index, 0);
                origin.origin.source.source = "native-arrow-schema".into();
                origin.origin.source.first_line = 0;
                let mut gap = issue(
                    &origin,
                    DiagnosticKind::Blocked,
                    "faithful normalized Arrow batch",
                    error.to_string().chars().take(180).collect(),
                );
                gap.rule = "LOG.STRUCTURE";
                issues.push(gap);
                semantic.push(RecordBatch::new_empty(Arc::new(Schema::empty())));
                structural.push(batch.clone());
            }
        }
    }
    (semantic, structural)
}

fn native_plain_type(data_type: &DataType) -> DataType {
    let field = |field: &Arc<Field>| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(native_plain_type(field.data_type()))
                .with_nullable(true),
        )
    };
    match data_type {
        DataType::Dictionary(_, value) => native_plain_type(value),
        DataType::RunEndEncoded(_, value) => native_plain_type(value.data_type()),
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::ListView(element)
        | DataType::LargeListView(element)
        | DataType::FixedSizeList(element, _) => DataType::List(field(element)),
        DataType::Map(entries, ordered) => {
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) => DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, value)| {
                            Arc::new(field(value).as_ref().clone().with_nullable(index != 0))
                        })
                        .collect(),
                ),
                other => other.clone(),
            };
            DataType::Map(
                Arc::new(entries.as_ref().clone().with_data_type(entries_type)),
                *ordered,
            )
        }
        other => other.clone(),
    }
}

fn value_is_null(array: &dyn Array, row: usize) -> bool {
    array
        .logical_nulls()
        .as_ref()
        .is_some_and(|nulls| nulls.is_null(row))
}

pub(super) fn native_evidence(version: u64, batch: usize, row: usize) -> EvidenceRef {
    EvidenceRef {
        origin: Location {
            source: SourceId {
                version,
                source: "native-arrow".into(),
                occurrence: batch,
                first_line: row + 1,
                byte_offset: 0,
            },
            path: Vec::new(),
            unique: true,
            span: None,
        },
        ordinals: Vec::new(),
    }
}

pub(in crate::lint) fn nullable_schema(schema: &Schema) -> Schema {
    Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| nullable_field(field))
            .collect::<Vec<_>>(),
    )
}

fn nullable_field(field: &Field) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(nullable_field(field)))
                .collect(),
        ),
        DataType::List(element) => DataType::List(Arc::new(nullable_field(element))),
        DataType::Map(entries, ordered) => {
            // Arrow requires non-null map entries and keys; value nullability is relaxed.
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) => DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(i, field)| Arc::new(nullable_field(field).with_nullable(i != 0)))
                        .collect(),
                ),
                other => other.clone(),
            };
            DataType::Map(
                Arc::new(entries.as_ref().clone().with_data_type(entries_type)),
                *ordered,
            )
        }
        other => other.clone(),
    };
    field.clone().with_data_type(data_type).with_nullable(true)
}
fn family(path: &[PathSegment]) -> &'static str {
    let field = path.get(1).and_then(|segment| match segment {
        PathSegment::Key(name) => Some(name.as_str()),
        _ => None,
    });
    match path.first() {
        Some(PathSegment::Key(action)) => match action.as_str() {
            "metaData" => {
                let map = field == Some("configuration")
                    || field == Some("format")
                        && matches!(path.get(2), Some(PathSegment::Key(key)) if key == "options");
                if map {
                    "metadata.map"
                } else {
                    "metadata.fields"
                }
            }
            "protocol" => {
                if matches!(field, Some("readerFeatures" | "writerFeatures")) {
                    "metadata.protocol.features"
                } else {
                    "metadata.protocol.fields"
                }
            }
            "domainMetadata" => "metadata.domain.fields",
            "txn" => "metadata.txn.fields",
            _ => "LOG.STRUCTURE",
        },
        _ => "LOG.STRUCTURE",
    }
}

fn issue(
    evidence: &EvidenceRef,
    kind: DiagnosticKind,
    expected: &str,
    observed: String,
) -> SourceIssue {
    SourceIssue {
        rule: family(&evidence.origin.path),
        subject: Subject::Occurrence(evidence.clone()),
        origin: evidence.origin.clone(),
        kind,
        expected: expected.into(),
        observed,
    }
}

fn missing(parent: &EvidenceRef, field: &Field) -> SourceIssue {
    let mut path = parent.origin.path.clone();
    path.push(PathSegment::Key(field.name().clone()));
    SourceIssue {
        rule: family(&path),
        subject: Subject::ActionField {
            action: parent.clone(),
            path: vec![PathSegment::Key(field.name().clone())],
        },
        origin: parent.origin.clone(),
        kind: DiagnosticKind::Violation,
        expected: format!("required {} field", type_name(field.data_type())),
        observed: format!("field {:?} absent", field.name()),
    }
}

fn ambiguous(parent: &EvidenceRef, key: &str, count: usize) -> SourceIssue {
    let mut path = parent.origin.path.clone();
    path.push(PathSegment::Key(key.into()));
    SourceIssue {
        rule: family(&path),
        subject: Subject::ActionField {
            action: parent.clone(),
            path: vec![PathSegment::Key(key.into())],
        },
        origin: parent.origin.clone(),
        kind: DiagnosticKind::Blocked,
        expected: "one unambiguous field occurrence".into(),
        observed: format!("{count} occurrences of the same field"),
    }
}

fn type_name(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Struct(_) => "object",
        DataType::List(_) | DataType::LargeList(_) => "array",
        DataType::Map(_, _) => "map object",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Boolean => "boolean",
        DataType::Int32 => "32-bit integer",
        DataType::Int64 => "64-bit integer",
        DataType::Float32 | DataType::Float64 => "number",
        DataType::Null => "null",
        _ => "unsupported type",
    }
}

fn describe_json(value: &RawValue) -> String {
    match value {
        RawValue::Null => "null".into(),
        RawValue::Bool(value) => format!("boolean {value}"),
        RawValue::Number(value) => format!("number {value}"),
        RawValue::String(value) => {
            let preview: String = value.chars().take(60).collect();
            format!("string {preview:?} ({} bytes)", value.len())
        }
        RawValue::Array(values) => format!("array ({} elements)", values.len()),
        RawValue::Object(members) => format!("object ({} members)", members.len()),
    }
}

fn emit(builder: &mut Builder, issue: SourceIssue) {
    if !super::rules::descriptor(issue.rule)
        .is_some_and(|descriptor| builder.report.config().selects(descriptor.group))
    {
        return;
    }
    let causes = if issue.kind == DiagnosticKind::Blocked {
        vec![builder.fact_cause(
            &issue.subject,
            issue.observed.clone(),
            std::slice::from_ref(&issue.origin),
        )]
    } else {
        Vec::new()
    };
    builder.coverage(
        issue.rule,
        issue.subject.clone(),
        if issue.kind == DiagnosticKind::Blocked {
            Disposition::Blocked
        } else {
            Disposition::Evaluated
        },
        true,
        causes.clone(),
    );
    builder.diagnostic(
        issue.rule,
        issue.subject,
        issue.kind,
        std::slice::from_ref(&issue.origin),
        (issue.expected, issue.observed),
        causes,
    );
}

fn child(parent: &EvidenceRef, segment: PathSegment, ordinal: usize, unique: bool) -> EvidenceRef {
    let mut evidence = parent.clone();
    evidence.origin.path.push(segment);
    evidence.origin.span = None;
    evidence.origin.unique &= unique;
    evidence.ordinals.push(ordinal);
    evidence
}

fn walk_json(
    value: &RawValue,
    field: &Field,
    evidence: &EvidenceRef,
    issues: &mut Vec<SourceIssue>,
) {
    if value == &RawValue::Null {
        if !field.is_nullable() {
            issues.push(issue(
                evidence,
                DiagnosticKind::Violation,
                "non-null required field",
                "null".into(),
            ));
        }
        return;
    }
    let valid = match (field.data_type(), value) {
        (DataType::Struct(fields), RawValue::Object(members)) => {
            for expected in fields {
                if !expected.is_nullable() && !members.iter().any(|(key, _)| key == expected.name())
                {
                    issues.push(missing(evidence, expected));
                }
            }
            let mut counts = BTreeMap::new();
            for (key, _) in members {
                *counts.entry(key.as_str()).or_insert(0) += 1;
            }
            for (key, count) in &counts {
                if *count > 1 && fields.iter().any(|field| field.name() == key) {
                    issues.push(ambiguous(evidence, key, *count));
                }
            }
            for (ordinal, (key, value)) in members.iter().enumerate() {
                if let Some(expected) = fields.iter().find(|field| field.name() == key) {
                    let nested = child(
                        evidence,
                        PathSegment::Key(key.clone()),
                        ordinal,
                        counts[key.as_str()] == 1,
                    );
                    walk_json(value, expected, &nested, issues);
                }
            }
            true
        }
        (DataType::List(element), RawValue::Array(values)) => {
            for (index, value) in values.iter().enumerate() {
                let nested = child(evidence, PathSegment::Index(index), index, true);
                walk_json(value, element, &nested, issues);
            }
            true
        }
        (DataType::Map(entries, _), RawValue::Object(members)) => {
            if let DataType::Struct(fields) = entries.data_type()
                && let Some(expected) = fields.get(1)
            {
                let mut counts = BTreeMap::new();
                for (key, _) in members {
                    *counts.entry(key.as_str()).or_insert(0) += 1;
                }
                for (key, count) in &counts {
                    if *count > 1 {
                        issues.push(ambiguous(evidence, key, *count));
                    }
                }
                for (ordinal, (key, value)) in members.iter().enumerate() {
                    let nested = child(
                        evidence,
                        PathSegment::Key(key.clone()),
                        ordinal,
                        counts[key.as_str()] == 1,
                    );
                    walk_json(value, expected, &nested, issues);
                }
            }
            true
        }
        (DataType::Utf8, RawValue::String(_)) | (DataType::Boolean, RawValue::Bool(_)) => true,
        (DataType::Int32, RawValue::Number(number)) => number
            .as_i64()
            .is_some_and(|value| i32::try_from(value).is_ok()),
        (DataType::Int64, RawValue::Number(number)) => number.as_i64().is_some(),
        (DataType::Float32 | DataType::Float64, RawValue::Number(_)) => true,
        _ => false,
    };
    if !valid {
        issues.push(issue(
            evidence,
            DiagnosticKind::Violation,
            &format!("canonical {} value", type_name(field.data_type())),
            describe_json(value),
        ));
    }
}

fn walk_schema_type(
    observed: &Field,
    expected: &Field,
    evidence: &EvidenceRef,
    action: bool,
    issues: &mut Vec<SourceIssue>,
) {
    let transparent = match observed.data_type() {
        DataType::Dictionary(_, value) => Some(value.as_ref()),
        DataType::RunEndEncoded(_, value) => Some(value.data_type()),
        _ => None,
    };
    if let Some(value) = transparent {
        let logical = observed.clone().with_data_type(value.clone());
        walk_schema_type(&logical, expected, evidence, action, issues);
        return;
    }
    match (observed.data_type(), expected.data_type()) {
        (DataType::Struct(fields), DataType::Struct(expected_fields)) => {
            let mut counts = BTreeMap::new();
            for field in fields {
                *counts.entry(field.name()).or_insert(0) += 1;
            }
            for (key, count) in &counts {
                if *count > 1 && expected_fields.iter().any(|field| field.name() == *key) {
                    issues.push(ambiguous(evidence, key, *count));
                }
            }
            for (index, field) in fields.iter().enumerate() {
                if let Some(expected) = expected_fields
                    .iter()
                    .find(|expected| expected.name() == field.name())
                {
                    let nested = child(
                        evidence,
                        PathSegment::Key(field.name().clone()),
                        index,
                        counts.get(field.name()).copied().unwrap_or(0) == 1,
                    );
                    walk_schema_type(field, expected, &nested, false, issues);
                }
            }
            return;
        }
        (
            DataType::List(element)
            | DataType::LargeList(element)
            | DataType::ListView(element)
            | DataType::LargeListView(element)
            | DataType::FixedSizeList(element, _),
            DataType::List(expected),
        ) => {
            let nested = child(evidence, PathSegment::Key(element.name().clone()), 0, true);
            walk_schema_type(element, expected, &nested, false, issues);
            return;
        }
        (DataType::Map(entries, _), DataType::Map(expected, _)) => {
            let nested = child(evidence, PathSegment::Key(entries.name().clone()), 0, true);
            if let (DataType::Struct(fields), DataType::Struct(expected_fields)) =
                (entries.data_type(), expected.data_type())
            {
                if fields.len() != expected_fields.len() {
                    issues.push(issue(
                        &nested,
                        DiagnosticKind::Violation,
                        "map entries with key and value fields",
                        format!("{} declared entry fields", fields.len()),
                    ));
                }
                for (index, (field, expected)) in fields.iter().zip(expected_fields).enumerate() {
                    let nested =
                        child(&nested, PathSegment::Key(field.name().clone()), index, true);
                    walk_schema_type(field, expected, &nested, false, issues);
                }
            } else {
                walk_schema_type(entries, expected, &nested, false, issues);
            }
            return;
        }
        (observed, expected) if arrow_type_matches(expected, observed) => return,
        _ => {}
    }
    let mut observation = issue(
        evidence,
        DiagnosticKind::Violation,
        &format!(
            "canonical declared {} type",
            type_name(expected.data_type())
        ),
        format!("declared Arrow {}", type_name(observed.data_type())),
    );
    if action {
        observation.rule = "LOG.ACTION";
    }
    issues.push(observation);
}

fn walk_arrow(
    array: &dyn Array,
    field: &Field,
    row: usize,
    evidence: &EvidenceRef,
    issues: &mut Vec<SourceIssue>,
) {
    if value_is_null(array, row) {
        if !field.is_nullable() {
            issues.push(issue(
                evidence,
                DiagnosticKind::Violation,
                "non-null required field",
                "null".into(),
            ));
        }
        return;
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            if let Some(observed) = array.as_any().downcast_ref::<StructArray>() {
                for expected in fields {
                    let present: Vec<_> = observed
                        .fields()
                        .iter()
                        .enumerate()
                        .filter(|(_, field)| field.name() == expected.name())
                        .collect();
                    if present.is_empty() && !expected.is_nullable() {
                        issues.push(missing(evidence, expected));
                    }
                    for (index, _) in &present {
                        let nested = child(
                            evidence,
                            PathSegment::Key(expected.name().clone()),
                            *index,
                            present.len() == 1,
                        );
                        walk_arrow(
                            observed.column(*index).as_ref(),
                            expected,
                            row,
                            &nested,
                            issues,
                        );
                    }
                }
            }
        }
        DataType::List(element) => {
            let values = array
                .as_any()
                .downcast_ref::<ListArray>()
                .map(|list| list.value(row))
                .or_else(|| {
                    array
                        .as_any()
                        .downcast_ref::<LargeListArray>()
                        .map(|list| list.value(row))
                })
                .or_else(|| {
                    array
                        .as_any()
                        .downcast_ref::<ListViewArray>()
                        .map(|list| list.value(row))
                })
                .or_else(|| {
                    array
                        .as_any()
                        .downcast_ref::<LargeListViewArray>()
                        .map(|list| list.value(row))
                })
                .or_else(|| {
                    array
                        .as_any()
                        .downcast_ref::<FixedSizeListArray>()
                        .map(|list| list.value(row))
                });
            if let Some(values) = values {
                for index in 0..values.len() {
                    let nested = child(evidence, PathSegment::Index(index), index, true);
                    walk_arrow(values.as_ref(), element, index, &nested, issues);
                }
            }
        }
        DataType::Map(entries, _) => {
            if let Some(map) = array.as_any().downcast_ref::<MapArray>()
                && let DataType::Struct(fields) = entries.data_type()
                && let (Some(key_field), Some(value_field)) = (fields.first(), fields.get(1))
            {
                let entries = map.value(row);
                if let (Some(keys), Some(values)) =
                    (entries.columns().first(), entries.columns().get(1))
                {
                    let mut counts = BTreeMap::new();
                    for index in 0..entries.len() {
                        if let Some(key) = string_value(keys.as_ref(), index) {
                            *counts.entry(key).or_insert(0) += 1;
                        }
                    }
                    for (key, count) in &counts {
                        if *count > 1 {
                            issues.push(ambiguous(evidence, key, *count));
                        }
                    }
                    for index in 0..entries.len() {
                        let key = string_value(keys.as_ref(), index);
                        let segment = key.map_or(PathSegment::Index(index), |key| {
                            PathSegment::Key(key.to_owned())
                        });
                        let unique =
                            key.is_none_or(|key| counts.get(key).copied().unwrap_or(0) == 1);
                        let nested = child(evidence, segment, index, unique);
                        walk_arrow(keys.as_ref(), key_field, index, &nested, issues);
                        walk_arrow(values.as_ref(), value_field, index, &nested, issues);
                    }
                }
            }
        }
        _ => {}
    }
}

fn arrow_type_matches(expected: &DataType, observed: &DataType) -> bool {
    expected == observed
        || matches!(
            (expected, observed),
            (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
        )
}

fn string_value(array: &dyn Array, row: usize) -> Option<&str> {
    if array.is_null(row) {
        return None;
    }
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        Some(array.value(row))
    } else if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
        Some(array.value(row))
    } else {
        array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|array| array.value(row))
    }
}
