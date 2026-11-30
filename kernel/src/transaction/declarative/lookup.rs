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

use super::{DV_UPDATE_CHANGE, FILE_ID_NAME, FILE_ID_SCHEMA, REMOVE_CHANGE, visit_plan_batches};
use crate::actions::NUM_RECORDS;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::engine_data::{GetData, RowVisitor};
use crate::expressions::{
    ColumnName, Expression, Predicate, StructData, TryFromStructRows, col, column_name, lit,
    null_lit,
};
use crate::metrics::ScanPlanReport;
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME, FILE_CONSTANT_VALUES_NAME, SCAN_ROW_SCHEMA,
};
use crate::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref,
    schema,
};
use crate::snapshot::SnapshotRef;
use crate::transaction::file_actions::validate_file_row_ids;
use crate::transaction::imperative::write_validation::RowTrackingEnablement;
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
/// - `change`: the staged change, `remove` or `dv_update`.
/// - `num_records`: the `numRecords` of the live add's JSON stats, or null when the stats have
///   none.
/// - `new_deletion_vector`: the new deletion vector of a `dv_update` change.
/// - `read_deletion_vector` and `read_size`: the deletion vector and the size of the file in its
///   `existing_data_files` row, for a `dv_update` change.
/// - The scan-row columns, from the live add of the file on the read snapshot. They are null when
///   the file has no live add. `path` is the live add's path, and `deletionVector` is its current
///   deletion vector.
/// - `live_adds`: the number of live adds of the file. A value above one means the table is
///   corrupt.
pub(crate) static STAGED_FILE_LOOKUP_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
    not_null "change": STRING,
    nullable "num_records": LONG,
    nullable "new_deletion_vector": (DeletionVectorDescriptor::to_schema()),
    nullable "read_deletion_vector": (DeletionVectorDescriptor::to_schema()),
    nullable "read_size": LONG,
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

/// Checks the lookup for a corrupt table, a staged file that the read snapshot lacks, and a
/// deletion vector update whose file changed after the read.
///
/// Returns an error when a staged file has more than one live add, because the table is corrupt.
/// Returns [`CommitFailure::FileGone`] when a staged file has no live add. Returns
/// [`CommitFailure::CannotRebase`] when the deletion vector identity (`storageType`,
/// `pathOrInlineDv` and `offset`) or the size of a file with a deletion vector update differs from
/// its `existing_data_files` row. `FileGone` takes
/// precedence over `CannotRebase`. Each failure reports the least `file_id`, so the result does
/// not depend on the row order of the executor.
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
    if let Some(file_id) = least.no_live_add {
        return Ok(Some(CommitFailure::FileGone { file_id }));
    }
    Ok(least_changed_dv_update(executor, lookup)?
        .map(|file_id| CommitFailure::CannotRebase { file_id }))
}

/// Checks each deletion vector update of the lookup before the commit writes anything.
///
/// Returns an error when the file has no non-negative `numRecords`, because a deletion vector
/// needs it. Returns an error when the new deletion vector equals the current one, as the
/// imperative path does. With row tracking, returns an error when the file has no valid row IDs.
/// The batches are checked one at a time, so the updates are not held in memory.
pub(super) fn check_dv_update_rows(
    executor: &dyn ScopedPlanExecutor,
    lookup: &RelationRef,
    row_tracking: RowTrackingEnablement,
) -> KernelResult<()> {
    let differs = |field: &str| {
        Predicate::distinct(
            Expression::column(["deletionVector", field]),
            Expression::column(["new_deletion_vector", field]),
        )
    };
    let changed = Predicate::or_from(["storageType", "pathOrInlineDv", "offset"].map(differs));
    let plan = PlanBuilder::relation_source(lookup.clone())
        .filter(Predicate::eq(col!("change"), lit(DV_UPDATE_CHANGE)))?
        .project(
            Expression::struct_from([
                col!(FILE_ID_NAME),
                Expression::from(Predicate::not(changed)),
                col!("new_deletion_vector.storageType"),
                col!("new_deletion_vector.pathOrInlineDv"),
                Expression::cast(col!("new_deletion_vector.offset"), DataType::LONG),
                col!(FILE_CONSTANT_VALUES_NAME, BASE_ROW_ID_NAME),
                col!(FILE_CONSTANT_VALUES_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME),
                col!("stats"),
            ]),
            DV_UPDATE_CHECK_SCHEMA.clone(),
        )?
        .build()?;
    let mut check = DvUpdateRowCheck { row_tracking };
    visit_plan_batches(executor, plan, |batch| {
        RowVisitor::visit_rows_of(&mut check, batch)
    })
}

/// The columns of the rebase check rows: the `file_id` and whether the file changed.
static REBASE_CHECK_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "file_id": STRING,
    nullable "changed": BOOLEAN,
};

static REBASE_CHECK_COLUMNS: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| REBASE_CHECK_SCHEMA.leaves(None));

/// Returns the least `file_id` of a deletion vector update whose file changed after the read, or
/// `None`. The file changed when its current deletion vector identity (`storageType`,
/// `pathOrInlineDv` and `offset`) or its size differs from its `existing_data_files` row. The
/// modification time is not compared, because a table with
/// adaptive metadata sets it to 0. The rows are checked one batch at a time.
fn least_changed_dv_update(
    executor: &dyn ScopedPlanExecutor,
    lookup: &RelationRef,
) -> KernelResult<Option<String>> {
    let differs = |field: &str| {
        Predicate::distinct(
            Expression::column(["deletionVector", field]),
            Expression::column(["read_deletion_vector", field]),
        )
    };
    let mut changed: Vec<Predicate> = ["storageType", "pathOrInlineDv", "offset"]
        .map(differs)
        .into_iter()
        .collect();
    changed.push(Predicate::distinct(col!("size"), col!("read_size")));
    let plan = PlanBuilder::relation_source(lookup.clone())
        .filter(Predicate::eq(col!("change"), lit(DV_UPDATE_CHANGE)))?
        .project(
            Expression::struct_from([
                col!(FILE_ID_NAME),
                Expression::from(Predicate::or_from(changed)),
            ]),
            REBASE_CHECK_SCHEMA.clone(),
        )?
        .build()?;
    let mut least = LeastChangedFile::default();
    visit_plan_batches(executor, plan, |batch| {
        RowVisitor::visit_rows_of(&mut least, batch)
    })?;
    Ok(least.file_id)
}

/// Keeps the least `file_id` of the rows whose `changed` column is true.
#[derive(Default)]
struct LeastChangedFile {
    file_id: Option<String>,
}

impl RowVisitor for LeastChangedFile {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        REBASE_CHECK_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            if getters[1].get_bool(row, "changed")? != Some(true) {
                continue;
            }
            let file_id = getters[0].get_str(row, FILE_ID_NAME)?.unwrap_or_default();
            if self.file_id.as_deref().is_none_or(|least| file_id < least) {
                self.file_id = Some(file_id.to_string());
            }
        }
        Ok(())
    }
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

/// The columns that [`check_dv_update_rows`] reads from a deletion vector update row.
static DV_UPDATE_CHECK_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "file_id": STRING,
    nullable "same_deletion_vector": BOOLEAN,
    nullable "new_storage_type": STRING,
    nullable "new_path_or_inline_dv": STRING,
    nullable "new_offset": LONG,
    nullable "base_row_id": LONG,
    nullable "default_row_commit_version": LONG,
    nullable "stats": STRING,
};

static DV_UPDATE_CHECK_COLUMNS: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| DV_UPDATE_CHECK_SCHEMA.leaves(None));

/// Checks each row of [`DV_UPDATE_CHECK_SCHEMA`], and stops at the first row that fails.
struct DvUpdateRowCheck {
    row_tracking: RowTrackingEnablement,
}

impl RowVisitor for DvUpdateRowCheck {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        DV_UPDATE_CHECK_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let file_id = getters[0].get_str(row, FILE_ID_NAME)?.unwrap_or_default();
            // The row's own `stats` text decides: one `stats` that fails to parse makes a parsed
            // column null in its whole batch.
            if !has_non_negative_num_records(getters[7].get_str(row, "stats")?) {
                return Err(KernelError::invalid_transaction_state(format!(
                    "update_deletion_vectors_ref has no non-negative stats.numRecords for file \
                     {file_id}; deletion vectors require an accurate numRecords"
                )));
            }
            if getters[1].get_bool(row, "same_deletion_vector")? == Some(true) {
                let storage_type = getters[2]
                    .get_str(row, "new_storage_type")?
                    .unwrap_or_default();
                let path_or_inline_dv = getters[3]
                    .get_str(row, "new_path_or_inline_dv")?
                    .unwrap_or_default();
                let offset = getters[4]
                    .get_long(row, "new_offset")?
                    .map(i32::try_from)
                    .transpose()
                    .map_err(|_| {
                        KernelError::deletion_vector(format!(
                            "deletion vector for '{file_id}' has an offset that does not fit in \
                             an int"
                        ))
                    })?;
                let dv_id = DeletionVectorDescriptor::unique_id_from_parts(
                    storage_type,
                    path_or_inline_dv,
                    offset,
                );
                return Err(KernelError::invalid_transaction_state(format!(
                    "Transaction contains AddFile and RemoveFile actions for path '{file_id}' \
                     with the same deletion vector ID '{dv_id}'"
                )));
            }
            if self.row_tracking == RowTrackingEnablement::Enabled {
                validate_file_row_ids(
                    file_id,
                    getters[5].get_long(row, "base_row_id")?,
                    getters[6].get_long(row, "default_row_commit_version")?,
                )?;
            }
        }
        Ok(())
    }
}

/// Returns whether `stats` is a JSON object whose `numRecords` is an integer in `0..=i64::MAX`,
/// the range of a Delta `long`. A `numRecords` such as `5.7`, `10.0` or `"10"` fails.
fn has_non_negative_num_records(stats: Option<&str>) -> bool {
    stats
        .and_then(|stats| serde_json::from_str::<serde_json::Value>(stats).ok())
        .and_then(|stats| stats.get(NUM_RECORDS).and_then(serde_json::Value::as_i64))
        .is_some_and(|num_records| num_records >= 0)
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
    for (new_dvs, files) in &staged.dv_updates {
        let row = lookup_row(
            schema,
            col!("path"),
            vec![
                ("change", lit(DV_UPDATE_CHANGE)),
                ("new_deletion_vector", col!("deletionVector")),
            ],
        );
        rows.push(PlanBuilder::relation_source(new_dvs.clone()).project(row, schema.clone())?);

        // The pre-commit check requires exactly one row in `files` for each new deletion vector,
        // so this yields one row per path. `first_non_null` of the read columns relies on that.
        let read_files = PlanBuilder::relation_source(files.clone()).semi_join(
            PlanBuilder::relation_source(new_dvs.clone()),
            [column_name!("path")],
            [column_name!("path")],
        )?;
        let row = lookup_row(
            schema,
            col!("path"),
            vec![
                ("read_deletion_vector", col!("deletionVector")),
                ("read_size", col!("size")),
            ],
        );
        rows.push(read_files.project(row, schema.clone())?);
    }
    Ok(rows)
}

/// The `file_id` of every staged remove and DV update, as rows of [`FILE_ID_SCHEMA`].
fn staged_file_ids(staged: &Declarative) -> KernelResult<PlanBuilder> {
    let removes = staged.remove_files.iter().map(|rows| {
        PlanBuilder::relation_source(rows.clone()).project(
            Expression::struct_from([col!(FILE_ID_NAME)]),
            FILE_ID_SCHEMA.clone(),
        )
    });
    let dv_updates = staged.dv_updates.iter().map(|(new_dvs, _)| {
        PlanBuilder::relation_source(new_dvs.clone()).project(
            Expression::struct_from([col!("path")]),
            FILE_ID_SCHEMA.clone(),
        )
    });
    PlanBuilder::union_all(removes.chain(dv_updates).collect::<KernelResult<Vec<_>>>()?)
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

#[cfg(test)]
mod tests {
    use ::test_utils::table_builder::{LogState, TestTableBuilder, checkpoint_struct_stats};
    use rstest::rstest;

    use super::*;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::snapshot::Snapshot;
    use crate::transaction::declarative::test_utils::{
        lookup_row_values, retain_lookup_relation, scan_files,
    };

    /// One lookup row, projected to the columns that the tests check.
    #[derive(ToSchema, TryFromStructData)]
    struct LookupRow {
        file_id: String,
        path: Option<String>,
        stats: Option<String>,
        num_records: Option<i64>,
        live_adds: i64,
    }

    /// The `path` of every live add of `snapshot`.
    fn live_paths(engine: &SyncEngine, snapshot: &SnapshotRef) -> Vec<String> {
        scan_files(snapshot, engine)
            .unwrap()
            .into_iter()
            .map(|file| file.path)
            .collect()
    }

    /// Retains the lookup of `file_ids` staged as removes on `snapshot`.
    fn retain_removes_lookup(
        executor: &dyn ScopedPlanExecutor,
        engine: &SyncEngine,
        snapshot: &SnapshotRef,
        file_ids: &[&str],
    ) -> Result<RelationRef> {
        let rows = file_ids.iter().map(|id| vec![(*id).into()]).collect();
        let plan = PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?;
        let removes = executor.execute_and_retain("removes", plan)?;
        let staged = Declarative {
            remove_files: vec![removes],
            ..Default::default()
        };
        retain_lookup(engine, snapshot, &staged, executor)
    }

    /// Reads the lookup rows of `lookup`.
    fn read_lookup(
        executor: &dyn ScopedPlanExecutor,
        lookup: &RelationRef,
    ) -> KernelResult<Vec<LookupRow>> {
        let plan = PlanBuilder::relation_source(lookup.clone())
            .project(
                Expression::struct_from([
                    col!(FILE_ID_NAME),
                    col!("path"),
                    col!("stats"),
                    col!("num_records"),
                    col!(LIVE_ADDS_NAME),
                ]),
                LookupRow::schema_ref().clone(),
            )?
            .build()?;
        executor.execute_plan_into::<Vec<LookupRow>>(plan)
    }

    #[rstest]
    #[case::json_only(LogState::with_latest_version(2))]
    #[case::checkpoint(LogState::with_latest_version(2).with_checkpoint_at([1]))]
    #[case::crc(LogState::with_latest_version(2).with_crc_at([2]))]
    fn lookup_gives_the_live_add_of_each_staged_file(#[case] log_state: LogState) {
        let table = TestTableBuilder::new()
            .with_log_state(log_state)
            .build()
            .unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();
        let paths = live_paths(&engine, &snapshot);
        assert!(!paths.is_empty());

        let executor = SyncPlanExecutor::new(Some(table.store().clone())).get_scoped();
        let ids: Vec<&str> = paths.iter().map(String::as_str).collect();
        let lookup = retain_removes_lookup(&executor, &engine, &snapshot, &ids).unwrap();
        let mut rows = read_lookup(&executor, &lookup).unwrap();
        rows.sort_by(|a, b| a.file_id.cmp(&b.file_id));

        assert_eq!(rows.len(), paths.len());
        for row in rows {
            assert_eq!(row.path.as_deref(), Some(row.file_id.as_str()));
            assert_eq!(row.num_records, Some(10));
            assert_eq!(row.live_adds, 1);
        }
    }

    #[test]
    fn staged_file_without_a_live_add_has_null_scan_columns() {
        let table = TestTableBuilder::new().build().unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();
        let executor = SyncPlanExecutor::new(Some(table.store().clone())).get_scoped();

        let lookup =
            retain_removes_lookup(&executor, &engine, &snapshot, &["missing.parquet"]).unwrap();
        let rows = read_lookup(&executor, &lookup).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].file_id, "missing.parquet");
        assert_eq!(rows[0].path, None);
        assert_eq!(rows[0].num_records, None);
        assert_eq!(rows[0].live_adds, 0);
        assert_eq!(
            check_lookup(&executor, &lookup).unwrap(),
            Some(CommitFailure::FileGone {
                file_id: "missing.parquet".to_string()
            })
        );
    }

    #[rstest]
    #[case::a_first(&["a.parquet", "b.parquet"])]
    #[case::b_first(&["b.parquet", "a.parquet"])]
    fn check_lookup_fails_on_the_least_missing_file_in_either_row_order(#[case] file_ids: &[&str]) {
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = file_ids
            .iter()
            .map(|file_id| {
                lookup_row_values(&[
                    (FILE_ID_NAME, (*file_id).into()),
                    ("change", REMOVE_CHANGE.into()),
                    (LIVE_ADDS_NAME, 0i64.into()),
                ])
            })
            .collect::<KernelResult<Vec<_>>>()
            .unwrap();
        let lookup = retain_lookup_relation(&executor, vec![rows]).unwrap();

        assert_eq!(
            check_lookup(&executor, &lookup).unwrap(),
            Some(CommitFailure::FileGone {
                file_id: "a.parquet".to_string()
            })
        );
    }

    /// A checkpoint with only `stats_parsed` gives every live add JSON stats in the lookup, as the
    /// scan rows have them.
    #[test]
    fn lookup_keeps_the_stats_of_a_checkpoint_with_only_stats_parsed() {
        let table = TestTableBuilder::new()
            .with_log_state(LogState::with_latest_version(1).with_checkpoint_at([1]))
            .with_table_config(checkpoint_struct_stats())
            .build()
            .unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();
        let paths = live_paths(&engine, &snapshot);
        assert!(!paths.is_empty());
        let executor = SyncPlanExecutor::new(Some(table.store().clone())).get_scoped();
        let ids: Vec<&str> = paths.iter().map(String::as_str).collect();

        let lookup = retain_removes_lookup(&executor, &engine, &snapshot, &ids).unwrap();
        let rows = read_lookup(&executor, &lookup).unwrap();

        assert_eq!(rows.len(), paths.len());
        for row in rows {
            assert!(row.stats.is_some(), "stats of {} are null", row.file_id);
            assert_eq!(row.num_records, Some(10));
        }
    }

    #[test]
    fn check_lookup_passes_when_every_staged_file_has_a_live_add() {
        let table = TestTableBuilder::new().build().unwrap();
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root())
            .build(&engine)
            .unwrap();
        let paths = live_paths(&engine, &snapshot);
        let executor = SyncPlanExecutor::new(Some(table.store().clone())).get_scoped();
        let ids: Vec<&str> = paths.iter().map(String::as_str).collect();

        let lookup = retain_removes_lookup(&executor, &engine, &snapshot, &ids).unwrap();

        assert_eq!(check_lookup(&executor, &lookup).unwrap(), None);
    }

    #[test]
    fn lookup_schema_names_the_columns_in_order() {
        let names: Vec<&str> = STAGED_FILE_LOOKUP_SCHEMA
            .fields()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(names[..3], ["file_id", "change", "num_records"]);
        assert_eq!(names.last(), Some(&LIVE_ADDS_NAME));
    }
}
