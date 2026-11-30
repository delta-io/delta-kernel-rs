use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use serde_json::Value;
use tempfile::TempDir;
use url::Url;

use super::lookup::STAGED_FILE_LOOKUP_SCHEMA;
use super::precommit::StagedInputs;
use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::deletion_vector_writer::{DeletionVector, KernelDeletionVector};
use crate::arrow::array::RecordBatch;
use crate::arrow::compute::concat_batches;
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata, WinningCommits,
};
use crate::engine::arrow_data::{EngineDataArrowExt, fix_nested_null_masks};
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::ScopedSyncPlanExecutor;
use crate::expressions::{Expression, Scalar, StructData, col, lit};
use crate::plans::{Operation, PlanBuilder, PlanExecutor, RelationRef, ScopedPlanExecutor};
use crate::scan::scan_row_schema;
use crate::scan::state::ScanFile;
use crate::schema::{DataType, SchemaRef, ToSchema, lazy_schema_ref, schema_ref};
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::{
    Declarative, FILE_ID_SCHEMA, Imperative, Transaction, UpdateTable, UpdateTableOperation,
};
use crate::{
    Engine, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, Result, Version,
};

/// Table-specific statistics schema used by the staged-action fixtures.
pub(super) static STATS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "numRecords": LONG,
    nullable "nullCount": { nullable "physical.id": LONG },
    nullable "minValues": { nullable "physical.id": LONG },
    nullable "maxValues": { nullable "physical.id": LONG },
};

/// Metadata actions accepted by the shared staged-relation fixtures.
#[derive(Debug)]
pub(super) enum StagedAction {
    Add(Option<&'static str>, Option<i64>, Option<i64>),
    AddWithStats(&'static str, Stats),
    /// A `remove_files_ref` row with this `file_id`.
    Remove(Option<&'static str>),
    /// An `update_deletion_vectors_ref` call with one new deletion vector for `path`.
    DvUpdate {
        path: Option<&'static str>,
        /// Whether the new deletion vector is present, not null.
        has_dv: bool,
        /// The number of rows of `path` in the call's existing data files.
        existing_rows: usize,
    },
}

/// The relations of staged actions, grouped as the pre-commit plan reads them.
#[derive(Default)]
pub(super) struct StagedRelations {
    pub adds: Vec<RelationRef>,
    pub removes: Vec<RelationRef>,
    pub dv_updates: Vec<(RelationRef, RelationRef)>,
}

impl StagedRelations {
    /// Materializes each of `actions` in `executor`, and groups the retained relations.
    pub(super) fn stage(
        executor: &ScopedSyncPlanExecutor,
        actions: &[StagedAction],
    ) -> KernelResult<Self> {
        let mut staged = Self::default();
        for action in actions {
            match action {
                StagedAction::Add(..) | StagedAction::AddWithStats(..) => {
                    staged.adds.push(make_ref(executor, action)?)
                }
                StagedAction::Remove(file_id) => staged.removes.push(retain(
                    executor,
                    schema_ref! { nullable "file_id": STRING },
                    vec![vec![string(*file_id)]],
                )?),
                StagedAction::DvUpdate {
                    path,
                    has_dv,
                    existing_rows,
                } => {
                    let dv_type = DataType::from(DeletionVectorDescriptor::to_schema());
                    let dv = if *has_dv {
                        Scalar::Struct(StructData::try_new(
                            Arc::new(DeletionVectorDescriptor::to_schema()),
                            vec![
                                "u".into(),
                                "ab^-aqEH.-t@S}K{vb[*k^".into(),
                                1i32.into(),
                                10i32.into(),
                                1i64.into(),
                            ],
                        )?)
                    } else {
                        Scalar::Null(dv_type.clone())
                    };
                    let schema = schema_ref! {
                        nullable "path": STRING,
                        nullable "deletionVector": (dv_type.clone()),
                    };
                    let new_dvs = retain(executor, schema, vec![vec![string(*path), dv]])?;
                    let files_schema = schema_ref! {
                        nullable "path": STRING,
                        nullable "size": LONG,
                        nullable "deletionVector": (dv_type.clone()),
                    };
                    let file_rows = vec![
                        vec![
                            string(*path),
                            Scalar::Null(DataType::LONG),
                            Scalar::Null(dv_type)
                        ];
                        *existing_rows
                    ];
                    let files = retain(executor, files_schema, file_rows)?;
                    staged.dv_updates.push((new_dvs, files));
                }
            }
        }
        Ok(staged)
    }

    pub(super) fn inputs(&self) -> StagedInputs<'_> {
        StagedInputs {
            adds: &self.adds,
            removes: &self.removes,
            dv_updates: &self.dv_updates,
        }
    }
}

/// Retains a relation with `rows` in `executor`.
fn retain(
    executor: &ScopedSyncPlanExecutor,
    schema: SchemaRef,
    rows: Vec<Vec<Scalar>>,
) -> KernelResult<RelationRef> {
    executor.execute_and_retain("staged", PlanBuilder::values(schema, rows)?.build()?)
}

/// Statistics for the physical column named `physical.id`; `null_parent` masks the stats struct.
#[derive(Debug, Default)]
pub(super) struct Stats {
    pub num_records: Option<i64>,
    pub null_count: Option<i64>,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub null_parent: bool,
}

/// Materializes `action` in `executor` and returns its retained relation.
pub(super) fn make_ref(
    executor: &ScopedSyncPlanExecutor,
    action: &StagedAction,
) -> KernelResult<RelationRef> {
    let (name, input) = match action {
        StagedAction::Add(path, size, modified) => ("adds", fields_input(*path, *size, *modified)?),
        StagedAction::AddWithStats(path, stats) => {
            let stats_schema = STATS_SCHEMA.clone();
            let leaf = |v| -> KernelResult<Scalar> {
                Ok(Scalar::Struct(StructData::try_new(
                    schema_ref! { nullable "physical.id": LONG },
                    vec![long(v)],
                )?))
            };
            let values = Scalar::Struct(StructData::try_new(
                stats_schema.clone(),
                vec![
                    long(stats.num_records),
                    leaf(stats.null_count)?,
                    leaf(stats.min)?,
                    leaf(stats.max)?,
                ],
            )?);
            let schema = schema_ref! {
                nullable "path": STRING, nullable "size": LONG, nullable "modificationTime": LONG,
                nullable "stats": (stats_schema),
            };
            let mut input = PlanBuilder::values(
                schema.clone(),
                vec![vec![(*path).into(), 1i64.into(), 1i64.into(), values]],
            )?;
            if stats.null_parent {
                // Exercise populated child buffers under a null parent.
                input = input.project(
                    Expression::struct_from([
                        col!("path"),
                        col!("size"),
                        col!("modificationTime"),
                        Expression::struct_with_nullability_from(
                            [
                                col!("stats.numRecords"),
                                col!("stats.nullCount"),
                                col!("stats.minValues"),
                                col!("stats.maxValues"),
                            ],
                            lit(false),
                        ),
                    ]),
                    schema,
                )?;
            }
            ("adds", input)
        }
        _ => {
            return Err(crate::KernelError::internal_error(format!(
                "make_ref stages adds only, not {action:?}"
            )));
        }
    };
    let plan = input.build()?;
    let schema = plan.schema.clone();
    let mut batches = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?;
    let batch = batches.next().unwrap()?;
    assert!(batches.next().is_none());
    // Arrow leaf visitors require parent validity to be propagated to child buffers.
    let batch = RecordBatch::from(fix_nested_null_masks(batch.try_into_record_batch()?.into()));
    executor.create_ref(name, schema, batch)
}

/// Builds a single metadata row with the supplied optional field values.
pub(super) fn fields_input(
    path: Option<&str>,
    size: Option<i64>,
    modified: Option<i64>,
) -> KernelResult<PlanBuilder> {
    PlanBuilder::values(
        schema_ref! {
            nullable "path": STRING, nullable "size": LONG, nullable "modificationTime": LONG,
            nullable "stats": (STATS_SCHEMA.clone()),
        },
        vec![vec![
            string(path),
            long(size),
            long(modified),
            Scalar::Null(DataType::from(STATS_SCHEMA.clone())),
        ]],
    )
}

fn string(value: Option<&str>) -> Scalar {
    value
        .map(|v| Scalar::String(v.into()))
        .unwrap_or(Scalar::Null(DataType::STRING))
}

fn long(value: Option<i64>) -> Scalar {
    value
        .map(Scalar::Long)
        .unwrap_or(Scalar::Null(DataType::LONG))
}

/// Creates a table with one nullable `id` column in a temporary directory.
pub(in crate::transaction) fn create_test_table(
    properties: &[(&str, &str)],
) -> Result<(Url, TempDir)> {
    create_test_table_with(
        schema_ref! { nullable "id": LONG },
        DataLayout::None,
        properties,
    )
}

/// Creates a table with `schema` and `properties`, laid out as `layout`, in a temporary directory.
pub(super) fn create_test_table_with(
    schema: SchemaRef,
    layout: DataLayout,
    properties: &[(&str, &str)],
) -> Result<(Url, TempDir)> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    create_table(
        tempdir.path().to_string_lossy(),
        schema,
        "test-engine",
        true,
    )
    .with_table_properties(properties.iter().copied())
    .with_data_layout(layout)
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?
    .unwrap_committed();
    let url = Url::from_directory_path(tempdir.path())
        .map_err(|_| KernelError::generic("Temporary directory is not a file URL"))?;
    Ok((url, tempdir))
}

/// Starts a declarative append on the table at `url`, with `committer`.
pub(super) fn declarative_append_with(
    url: &Url,
    engine: &dyn Engine,
    committer: Box<dyn crate::committer::Committer>,
) -> Result<Transaction<UpdateTable, Declarative>> {
    let snapshot: SnapshotRef = Snapshot::builder_for(url.clone()).build(engine)?;
    snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(engine, committer)
}

/// Starts a declarative append on the table at `url`, with the filesystem committer.
pub(in crate::transaction) fn declarative_append(
    url: &Url,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable, Declarative>> {
    declarative_append_with(url, engine, Box::new(FileSystemCommitter::new()))
}

/// Starts an imperative append on the table at `url`.
pub(super) fn imperative_append(
    url: &Url,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable, Imperative>> {
    let snapshot: SnapshotRef = Snapshot::builder_for(url.clone()).build(engine)?;
    snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, Box::new(FileSystemCommitter::new()))
}

/// Stages one add of `path` in `executor` and returns its relation. `stats` has `numRecords`
/// set to `num_records` and every other field null.
pub(in crate::transaction) fn stage_add(
    executor: &dyn ScopedPlanExecutor,
    stats_schema: &SchemaRef,
    path: &str,
    size: i64,
    num_records: Option<i64>,
) -> KernelResult<RelationRef> {
    let stats = stats_schema
        .fields()
        .map(|field| {
            if field.name() == "numRecords" {
                num_records.map_or(Scalar::Null(DataType::LONG), Scalar::Long)
            } else {
                Scalar::Null(field.data_type().clone())
            }
        })
        .collect();
    stage_add_row(executor, path, &[], stats_schema, stats, size)
}

/// Stages one add of `path` in `executor` and returns its relation. The add has the partition
/// values `partition_values`, and its `stats` struct has `stats_schema` with the values `stats`.
pub(super) fn stage_add_row(
    executor: &dyn ScopedPlanExecutor,
    path: &str,
    partition_values: &[(&str, &str)],
    stats_schema: &SchemaRef,
    stats: Vec<Scalar>,
    size: i64,
) -> KernelResult<RelationRef> {
    let stats = Scalar::Struct(StructData::try_new(stats_schema.clone(), stats)?);
    let schema = schema_ref! {
        not_null "path": STRING,
        not_null "partitionValues": { STRING => nullable STRING },
        not_null "size": LONG,
        not_null "modificationTime": LONG,
        nullable "stats": (stats_schema.clone()),
    };
    let partition_values = Scalar::Map(crate::expressions::MapData::try_new(
        crate::schema::MapType::new(DataType::STRING, DataType::STRING, true),
        partition_values.to_vec(),
    )?);
    let row = vec![
        path.into(),
        partition_values,
        size.into(),
        1i64.into(),
        stats,
    ];
    let plan = PlanBuilder::values(schema, vec![row])?.build()?;
    executor.execute_and_retain("adds", plan)
}

/// One row of the staged-file lookup relation. `values` sets columns by name, and every other
/// column is null.
pub(super) fn lookup_row_values(values: &[(&str, Scalar)]) -> KernelResult<Vec<Scalar>> {
    if let Some((name, _)) = values
        .iter()
        .find(|(name, _)| STAGED_FILE_LOOKUP_SCHEMA.field(name).is_none())
    {
        return Err(KernelError::generic(format!(
            "The lookup has no column {name}"
        )));
    }
    Ok(STAGED_FILE_LOOKUP_SCHEMA
        .fields()
        .map(|field| {
            values
                .iter()
                .find(|(name, _)| *name == field.name().as_str())
                .map_or_else(
                    || Scalar::Null(field.data_type().clone()),
                    |(_, value)| value.clone(),
                )
        })
        .collect())
}

/// Retains a hand-made staged-file lookup relation in `executor`, with one batch for each element
/// of `batches`. Each element lists the rows of its batch.
pub(super) fn retain_lookup_relation(
    executor: &dyn ScopedPlanExecutor,
    batches: Vec<Vec<Vec<Scalar>>>,
) -> KernelResult<RelationRef> {
    let inputs = batches
        .into_iter()
        .map(|rows| PlanBuilder::values(STAGED_FILE_LOOKUP_SCHEMA.clone(), rows))
        .collect::<KernelResult<Vec<_>>>()?;
    executor.execute_and_retain("lookup", PlanBuilder::union_all(inputs)?.build()?)
}

/// The scan files of `snapshot`, from a scan with no predicate.
pub(super) fn scan_files(snapshot: &SnapshotRef, engine: &dyn Engine) -> Result<Vec<ScanFile>> {
    let mut files = Vec::new();
    for metadata in Arc::clone(snapshot).scan_builder().build()?.scan_metadata(engine)? {
        files = metadata?.visit_scan_files(files, |files: &mut Vec<ScanFile>, file: ScanFile| {
            files.push(file)
        })?;
    }
    Ok(files)
}

/// The actions of type `action_type` in commit `version` of the table at `url`. The helper
/// crate links its own copy of this crate, so its error type differs from [`KernelError`].
pub(in crate::transaction) fn commit_actions(
    url: &Url,
    version: u64,
    action_type: &str,
) -> KernelResult<Vec<Value>> {
    ::test_utils::read_actions_from_commit(url, version, action_type)
        .map_err(|e| KernelError::generic(e.to_string()))
}

/// Retains a `remove_files_ref` relation of `file_ids`, with one row per entry of `file_ids`.
pub(super) fn removes_ref(
    executor: &dyn ScopedPlanExecutor,
    file_ids: &[&str],
) -> KernelResult<RelationRef> {
    let rows = file_ids.iter().map(|id| vec![(*id).into()]).collect();
    let plan = PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?;
    executor.execute_and_retain("removes", plan)
}

/// Stages one `remove_files_ref` relation of `file_ids` on `txn`, with one row per entry of
/// `file_ids`.
pub(in crate::transaction) fn stage_removes(
    txn: &mut Transaction<UpdateTable, Declarative>,
    executor: &dyn ScopedPlanExecutor,
    file_ids: &[&str],
) -> Result<()> {
    txn.remove_files_ref(removes_ref(executor, file_ids)?);
    Ok(())
}

/// A deletion vector with the inline `path_or_inline_dv` and `cardinality` deleted rows.
pub(super) fn dv_descriptor(
    path_or_inline_dv: &str,
    cardinality: i64,
) -> KernelResult<DeletionVectorDescriptor> {
    DeletionVectorDescriptor::try_new(
        DeletionVectorStorageType::Inline,
        path_or_inline_dv,
        None,
        10,
        cardinality,
    )
}

/// Retains a one-row `new_dvs` relation that gives `file` the deletion vector `dv`.
pub(in crate::transaction) fn stage_new_dv(
    executor: &ScopedSyncPlanExecutor,
    file: &str,
    dv: &DeletionVectorDescriptor,
) -> KernelResult<RelationRef> {
    stage_new_dv_batches(executor, &[vec![(file, dv)]])
}

/// Retains a `new_dvs` relation with one batch for each element of `batches`. Each element lists
/// the `(file, deletion vector)` rows of its batch.
pub(super) fn stage_new_dv_batches(
    executor: &ScopedSyncPlanExecutor,
    batches: &[Vec<(&str, &DeletionVectorDescriptor)>],
) -> KernelResult<RelationRef> {
    let schema = schema_ref! {
        nullable "path": STRING,
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
    };
    let mut inputs = Vec::with_capacity(batches.len());
    for rows in batches {
        let rows = rows
            .iter()
            .map(|(file, dv)| new_dv_row(file, dv))
            .collect::<KernelResult<Vec<_>>>()?;
        inputs.push(PlanBuilder::values(schema.clone(), rows)?);
    }
    let plan = PlanBuilder::union_all(inputs)?.build()?;
    executor.execute_and_retain("new_dvs", plan)
}

/// Returns the `path` and `deletionVector` values of one row of a `new_dvs` relation.
fn new_dv_row(file: &str, dv: &DeletionVectorDescriptor) -> KernelResult<Vec<Scalar>> {
    let dv_value = Scalar::Struct(StructData::try_new(
        DeletionVectorDescriptor::schema_ref().clone(),
        vec![
            Scalar::from(dv.storage_type.to_string()),
            Scalar::from(dv.path_or_inline_dv.clone()),
            Scalar::from(dv.offset),
            Scalar::from(dv.size_in_bytes),
            Scalar::from(dv.cardinality),
        ],
    )?);
    Ok(vec![file.into(), dv_value])
}

/// Retains the scan rows of `snapshot`, as the existing files of a deletion vector update. Each
/// scan-metadata batch keeps its selected rows, and the batches form one relation.
pub(in crate::transaction) fn stage_scan_rows(
    executor: &ScopedSyncPlanExecutor,
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
) -> Result<RelationRef> {
    let mut batches = Vec::new();
    for metadata in Arc::clone(snapshot)
        .scan_builder()
        .build()?
        .scan_metadata(engine)?
    {
        let data = metadata?.scan_files.apply_selection_vector()?;
        batches.push(data.try_into_record_batch()?);
    }
    let Some(first) = batches.first() else {
        return Err(KernelError::generic("The snapshot has no scan metadata").into());
    };
    let batch = concat_batches(&first.schema(), &batches).map_err(KernelError::from)?;
    Ok(executor.create_ref("files", scan_row_schema(), batch)?)
}

/// The first four bytes of an inline deletion vector: the magic of the RoaringBitmapArray format,
/// little-endian.
const ROARING_BITMAP_ARRAY_MAGIC: u32 = 1681511377;

/// An inline deletion vector that deletes `rows`, serialised by Kernel's deletion vector writer.
/// z85 encodes groups of four bytes, so the payload is padded with zeros. `sizeInBytes` is the
/// size before the padding, and Kernel ignores the bytes after it.
pub(in crate::transaction) fn inline_dv(rows: &[u64]) -> KernelResult<DeletionVectorDescriptor> {
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes(rows);
    let cardinality = dv.cardinality();
    let bitmap = dv.serialize()?;
    let mut payload = ROARING_BITMAP_ARRAY_MAGIC.to_le_bytes().to_vec();
    payload.extend_from_slice(&bitmap);
    let size_in_bytes = payload.len();
    payload.resize(size_in_bytes.next_multiple_of(4), 0);
    DeletionVectorDescriptor::try_new(
        DeletionVectorStorageType::Inline,
        z85::encode(&payload),
        None,
        i32::try_from(size_in_bytes)
            .map_err(|_| KernelError::generic("Deletion vector payload is too large"))?,
        i64::try_from(cardinality)
            .map_err(|_| KernelError::generic("Deletion vector cardinality is too large"))?,
    )
}

/// Asserts that the table at `url` has no commit file at `version`.
pub(super) fn assert_no_version_written(url: &Url, version: u64) -> Result<()> {
    let table_path = url
        .to_file_path()
        .map_err(|_| KernelError::generic("Table URL is not a file URL"))?;
    let commit = table_path.join(format!("_delta_log/{version:020}.json"));
    assert!(!commit.exists(), "Unexpected commit {commit:?}");
    Ok(())
}

/// Delegates to `FileSystemCommitter`, and injects IO errors. While `io_error_after_write` is
/// set, the next declarative commit writes its commit and then returns an IO error. While
/// `io_error_on_listing` is set, the next winner listing returns an IO error. Each flag clears
/// when its error is returned. A test can keep a clone of a flag and set it later.
pub(in crate::transaction) struct ConflictCommitter {
    pub(in crate::transaction) inner: FileSystemCommitter,
    pub(in crate::transaction) io_error_after_write: Arc<AtomicBool>,
    pub(in crate::transaction) io_error_on_listing: Arc<AtomicBool>,
}

impl ConflictCommitter {
    pub(in crate::transaction) fn new(
        io_error_after_write: bool,
        io_error_on_listing: bool,
    ) -> Self {
        Self {
            inner: FileSystemCommitter::new(),
            io_error_after_write: Arc::new(AtomicBool::new(io_error_after_write)),
            io_error_on_listing: Arc::new(AtomicBool::new(io_error_on_listing)),
        }
    }
}

impl Committer for ConflictCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn commit_declarative(
        &self,
        executor: &dyn ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let response = self
            .inner
            .commit_declarative(executor, actions, commit_metadata)?;
        if self.io_error_after_write.swap(false, Ordering::SeqCst) {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated IO error after the write",
            )));
        }
        Ok(response)
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> KernelResult<WinningCommits> {
        if self.io_error_on_listing.swap(false, Ordering::SeqCst) {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated IO error on listing",
            )));
        }
        self.inner
            .get_winning_commits(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// Asserts that `txn` stages no change and no reads, and has no retry fingerprint.
pub(in crate::transaction) fn assert_nothing_staged(txn: &Transaction<UpdateTable, Declarative>) {
    let staged = &txn.staged_data_changes;
    assert!(staged.add_files.is_empty());
    assert!(staged.remove_files.is_empty());
    assert!(staged.dv_updates.is_empty());
    assert!(staged.reads.is_none());
    assert!(staged.retry_fingerprint.is_none());
}

/// The rows that the scan of the latest snapshot of the table at `url` deletes from `path`.
pub(in crate::transaction) fn deleted_rows(url: &Url, engine: &SyncEngine, path: &str) -> Result<Vec<u64>> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let file = scan_files(&snapshot, engine)?
        .into_iter()
        .find(|file| file.path == path)
        .ok_or_else(|| KernelError::generic(format!("The snapshot has no file {path}")))?;
    Ok(file.dv_info.get_row_indexes(engine, url)?.unwrap_or_default())
}

