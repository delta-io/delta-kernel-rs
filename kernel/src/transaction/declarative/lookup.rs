//! The lookup of the current version of each file that a declarative commit stages.
//!
//! The lookup has one row per staged file. The row holds the file's staged change, and the live
//! add that the transaction's read snapshot has for the file's path. A staged file with no live
//! add has null scan-row columns.
//!
//! The lookup is a join of the staged rows with the live adds, on `file_id`. The plan IR has no
//! inner or outer join. So the staged rows and the live adds are unioned, and an aggregate groups
//! them by `file_id`. Each column has at most one non-null value per `file_id`: a staged change
//! sets its own columns, and the live add sets the scan-row columns. So `first_non_null` of each
//! column returns that value.

use std::sync::{Arc, LazyLock};

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{FILE_ID_NAME, FILE_ID_SCHEMA, REMOVE_CHANGE};
use crate::expressions::{
    ColumnName, Expression, Predicate, StructData, TryFromStructRows, col, column_name, lit,
    null_lit,
};
use crate::metrics::ScanPlanReport;
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::scan::log_replay::SCAN_ROW_SCHEMA;
use crate::schema::{SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref, schema};
use crate::snapshot::SnapshotRef;
use crate::transaction::{CommitFailure, Declarative};
use crate::{Engine, KernelError, KernelResult, Result};

/// The column that counts the live adds of a staged file.
const LIVE_ADDS_NAME: &str = "live_adds";
/// The column that holds the parsed JSON stats of a live add.
const PARSED_STATS_NAME: &str = "parsed_stats";
/// The name of the lookup relation in the executor.
const LOOKUP_RELATION_NAME: &str = "staged_file_lookup";

/// The rows of the lookup relation: one row per staged file.
///
/// - `file_id`: the staged `file_id`.
/// - `change`: the staged change, `remove`.
/// - `num_records`: the `numRecords` of the live add's JSON stats, or null when the stats have
///   none.
/// - The scan-row columns, from the live add of the file on the read snapshot. They are null when
///   the file has no live add. `path` is the live add's path, and `deletionVector` is its current
///   deletion vector.
/// - `live_adds`: the number of live adds of the file. A value above one means the table is
///   corrupt.
pub(super) static STAGED_FILE_LOOKUP_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
    not_null "change": STRING,
    nullable "num_records": LONG,
    ..(SCAN_ROW_SCHEMA.fields().cloned()),
    not_null "live_adds": LONG,
};

/// The columns of [`STAGED_FILE_LOOKUP_SCHEMA`] that are not scan-row columns.
pub(super) static NON_SCAN_LOOKUP_COLUMNS: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
    STAGED_FILE_LOOKUP_SCHEMA
        .fields()
        .map(|field| field.name().as_str())
        .filter(|name| SCAN_ROW_SCHEMA.field(name).is_none())
        .collect()
});

/// Builds the lookup of the staged file changes of `staged` on `snapshot`, and retains it in
/// `executor`. The live adds come from a scan of `snapshot` with no predicate.
pub(super) fn retain_lookup(
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
    staged: &Declarative,
    executor: &dyn ScopedPlanExecutor,
) -> Result<RelationRef> {
    let schema = input_schema()?;
    let mut inputs = staged_rows(staged, &schema)?;
    let scan = Arc::clone(snapshot).scan_builder().build()?;
    // The scan gives no plan only for a statically false predicate, and this scan has no
    // predicate. With no plan, no staged file has a live add, and `check_lookup` reports the
    // least one as `FileGone`.
    if let Some(live_adds) = scan.live_add_plan_builder(engine, &mut ScanPlanReport::new())? {
        let ids = staged_file_ids(staged)?;
        inputs.push(current_rows(live_adds, ids, &schema)?);
    }

    let lookup = PlanBuilder::union_all(inputs)?
        .aggregate_by([column_name!(FILE_ID_NAME)], |aggs| {
            let aggs = schema
                .fields()
                .filter(|field| field.name() != FILE_ID_NAME)
                .fold(aggs, |aggs, field| {
                    aggs.first_non_null(ColumnName::new([field.name().as_str()]))
                });
            aggs.aggregate_as(Agg::count(column_name!("path")), LIVE_ADDS_NAME)
        })?
        .project(
            Expression::struct_from(
                STAGED_FILE_LOOKUP_SCHEMA
                    .fields()
                    .map(|field| Expression::column([field.name().as_str()])),
            ),
            STAGED_FILE_LOOKUP_SCHEMA.clone(),
        )?
        .build()?;
    Ok(executor.execute_and_retain(LOOKUP_RELATION_NAME, lookup)?)
}

/// Checks the lookup for a corrupt table or a staged file that the read snapshot lacks.
///
/// Returns an error when a staged file has more than one live add, because the table is corrupt.
/// Returns [`CommitFailure::FileGone`] when a staged file has no live add. Both report the least
/// `file_id`, so the result does not depend on the row order of the executor.
pub(super) fn check_lookup(
    executor: &dyn ScopedPlanExecutor,
    lookup: &RelationRef,
) -> KernelResult<Option<CommitFailure>> {
    let plan = PlanBuilder::relation_source(lookup.clone())
        .filter(Predicate::not(Predicate::eq(
            col!(LIVE_ADDS_NAME),
            lit(1i64),
        )))?
        .project(
            Expression::struct_from([col!(FILE_ID_NAME), col!(LIVE_ADDS_NAME)]),
            FailingFile::schema_ref().clone(),
        )?
        .build()?;
    let least = executor.execute_plan_into::<LeastFailingFiles>(plan)?;
    if let Some(file_id) = least.several_live_adds {
        return Err(KernelError::generic(format!(
            "Table has more than one live add for staged file {file_id}"
        )));
    }
    Ok(least
        .no_live_add
        .map(|file_id| CommitFailure::FileGone { file_id }))
}

/// A staged file whose live-add count is not one, with that count.
#[derive(ToSchema, TryFromStructData)]
struct FailingFile {
    file_id: String,
    live_adds: i64,
}

/// The least `file_id` of the failing files with no live add, and of those with several. The
/// rows stream into this state one at a time, so the failing files are not held in memory.
#[derive(Debug, Default)]
struct LeastFailingFiles {
    no_live_add: Option<String>,
    several_live_adds: Option<String>,
}

impl TryFromStructRows for LeastFailingFiles {
    type Row = FailingFile;
    type State = Self;

    fn new_state() -> Self::State {
        Self::default()
    }

    fn push(state: &mut Self::State, row: StructData) -> KernelResult<()> {
        let file = FailingFile::try_from(row)?;
        let least = if file.live_adds == 0 {
            &mut state.no_live_add
        } else {
            &mut state.several_live_adds
        };
        if least.as_ref().is_none_or(|least| file.file_id < *least) {
            *least = Some(file.file_id);
        }
        Ok(())
    }

    fn finish(state: Self::State) -> KernelResult<Self> {
        Ok(state)
    }
}

/// The schema of the input rows of the lookup. It has every column of
/// [`STAGED_FILE_LOOKUP_SCHEMA`] except `live_adds`, which the aggregate counts. Every column is
/// nullable, because the staged rows and the live adds set different columns.
fn input_schema() -> KernelResult<SchemaRef> {
    let fields = STAGED_FILE_LOOKUP_SCHEMA
        .fields()
        .filter(|field| field.name() != LIVE_ADDS_NAME)
        .map(|field| StructField::nullable(field.name(), field.data_type().clone()));
    Ok(Arc::new(StructType::try_new(fields)?))
}

/// Builds one input row per staged change. Each row sets `file_id` and the columns of its change,
/// and nulls the other columns.
fn staged_rows(staged: &Declarative, schema: &SchemaRef) -> KernelResult<Vec<PlanBuilder>> {
    let mut rows = Vec::new();
    for files in &staged.remove_files {
        let row = lookup_row(
            schema,
            col!(FILE_ID_NAME),
            vec![("change", lit(REMOVE_CHANGE))],
        );
        rows.push(PlanBuilder::relation_source(files.clone()).project(row, schema.clone())?);
    }
    Ok(rows)
}

/// The `file_id` of every staged remove, as rows of [`FILE_ID_SCHEMA`].
fn staged_file_ids(staged: &Declarative) -> KernelResult<PlanBuilder> {
    let removes = staged.remove_files.iter().map(|rows| {
        PlanBuilder::relation_source(rows.clone()).project(
            Expression::struct_from([col!(FILE_ID_NAME)]),
            FILE_ID_SCHEMA.clone(),
        )
    });
    PlanBuilder::union_all(removes.collect::<KernelResult<Vec<_>>>()?)
}

/// Builds the input rows of the live adds of the read snapshot that a staged file has.
///
/// The live adds are semi-joined with `ids`, then their stats are parsed for `numRecords`.
fn current_rows(
    live_adds: PlanBuilder,
    ids: PlanBuilder,
    schema: &SchemaRef,
) -> KernelResult<PlanBuilder> {
    let parsed_stats = schema! { nullable "numRecords": LONG };
    let row = lookup_row(
        schema,
        col!("add.path"),
        vec![
            ("path", col!("add.path")),
            ("size", col!("add.size")),
            ("modificationTime", col!("add.modificationTime")),
            ("stats", col!("add.stats")),
            ("deletionVector", col!("add.deletionVector")),
            (
                "fileConstantValues",
                Expression::struct_from([
                    col!("add.partitionValues"),
                    col!("add.baseRowId"),
                    col!("add.defaultRowCommitVersion"),
                    col!("add.tags"),
                    col!("add.clusteringProvider"),
                ]),
            ),
            ("num_records", col!(PARSED_STATS_NAME, "numRecords")),
        ],
    );
    live_adds
        .semi_join(
            ids,
            [column_name!("add.path")],
            [column_name!(FILE_ID_NAME)],
        )?
        .project_patch(|patch| {
            patch.append(
                StructField::nullable(PARSED_STATS_NAME, parsed_stats.clone()),
                Expression::parse_json(col!("add.stats"), Arc::new(parsed_stats.clone())),
            )
        })?
        .project(row, schema.clone())
}

/// Builds one row of the input schema. `file_id` is `file_id`, and `columns` set the other
/// columns that the row sets. Every other column is null.
fn lookup_row(
    schema: &StructType,
    file_id: Expression,
    columns: Vec<(&str, Expression)>,
) -> Expression {
    Expression::struct_from(schema.fields().map(|field| {
        let name = field.name().as_str();
        if name == FILE_ID_NAME {
            return file_id.clone();
        }
        columns
            .iter()
            .find(|(column, _)| *column == name)
            .map(|(_, expression)| expression.clone())
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    }))
}
