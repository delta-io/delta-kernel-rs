//! Log-replay batches read from an adaptiveMetadata (AMT) `checkpoint` action.

use std::iter;

use super::action_projector::ActionProjector;
use super::checkpoint_sidecar::read_sidecar_actions;
use super::file_metadata::FileMetadataFieldIds;
use super::reader::{
    AmtStatsRequest, CheckpointSchema, FileMetadataRead, PartitionRead, ReadContext, StatsRead,
    read_add_actions_from_amt,
};
use crate::actions::{
    ADD_NAME, CheckpointAction, DOMAIN_METADATA_NAME, LOG_DOMAIN_METADATA_SCHEMA,
    LOG_METADATA_SCHEMA, LOG_PROTOCOL_SCHEMA, LOG_TXN_SCHEMA, METADATA_NAME, PROTOCOL_NAME,
    REMOVE_NAME, SET_TRANSACTION_NAME, Sidecar,
};
use crate::expressions::Scalar;
use crate::log_replay::ActionsBatch;
use crate::path::LogRoot;
use crate::schema::SchemaRef;
use crate::{Engine, KernelError, KernelResult, KernelResultIterator, Result};

/// The action kinds a read schema may ask a checkpoint action for.
const CHECKPOINT_ACTION_KINDS: &[&str] = &[
    ADD_NAME,
    PROTOCOL_NAME,
    METADATA_NAME,
    SET_TRANSACTION_NAME,
    DOMAIN_METADATA_NAME,
    REMOVE_NAME,
];

/// Reads the actions `read_schema` asks for from `checkpoint`, as checkpoint batches
/// (`is_log_batch = false`) matching `read_schema`. `log_root` resolves the action's file
/// references.
///
/// `add` rows come from the action's content tree, `protocol` and `metaData` rows from the action
/// itself, and `txn` and `domainMetadata` rows from the action and its sidecars of that kind. A
/// checkpoint holds reconciled state, so `remove` rows are never produced.
///
/// `stats_request` asks for the Delta stats to read from the content tree's `content_stats` as
/// `add.stats_parsed` and the leaf manifests to skip, or is `None` to read no stats.
pub(crate) fn read_checkpoint_action(
    engine: &dyn Engine,
    checkpoint: &CheckpointAction,
    log_root: &LogRoot,
    read_schema: SchemaRef,
    stats_request: Option<&AmtStatsRequest<'_>>,
) -> Result<Box<dyn KernelResultIterator<ActionsBatch>>> {
    if let Some(other) = read_schema
        .fields()
        .map(|field| field.name().as_str())
        .find(|name| !CHECKPOINT_ACTION_KINDS.contains(name))
    {
        return Err(KernelError::unsupported(format!(
            "reading `{other}` actions from an adaptiveMetadata checkpoint action is not yet \
             supported"
        ))
        .into());
    }
    let mut streams = Vec::new();
    for field in read_schema.fields() {
        let stream = match field.name().as_str() {
            ADD_NAME => read_tree_adds(
                engine,
                checkpoint,
                log_root,
                read_schema.clone(),
                stats_request,
            )?,
            PROTOCOL_NAME => inline_actions(
                engine,
                PROTOCOL_NAME,
                LOG_PROTOCOL_SCHEMA.clone(),
                iter::once(checkpoint.protocol().clone()),
                read_schema.clone(),
            )?,
            METADATA_NAME => inline_actions(
                engine,
                METADATA_NAME,
                LOG_METADATA_SCHEMA.clone(),
                iter::once(checkpoint.metadata().clone()),
                read_schema.clone(),
            )?,
            SET_TRANSACTION_NAME => inline_and_sidecar_actions(
                engine,
                log_root,
                SET_TRANSACTION_NAME,
                LOG_TXN_SCHEMA.clone(),
                checkpoint.transactions.iter().cloned(),
                &checkpoint.txn_sidecars,
                read_schema.clone(),
            )?,
            DOMAIN_METADATA_NAME => inline_and_sidecar_actions(
                engine,
                log_root,
                DOMAIN_METADATA_NAME,
                LOG_DOMAIN_METADATA_SCHEMA.clone(),
                checkpoint.domain_metadata.iter().cloned(),
                &checkpoint.domain_metadata_sidecars,
                read_schema.clone(),
            )?,
            // `remove`: with adaptiveMetadata, a remove is applied during replay and then dropped,
            // so no checkpoint or reconciled state holds one. Change data feed reads removes from
            // the log commits instead.
            _ => continue,
        };
        streams.push(stream);
    }
    Ok(Box::new(streams.into_iter().flatten()))
}

/// The `add` actions of `checkpoint`'s content tree, projected onto `read_schema`.
fn read_tree_adds(
    engine: &dyn Engine,
    checkpoint: &CheckpointAction,
    log_root: &LogRoot,
    read_schema: SchemaRef,
    stats_request: Option<&AmtStatsRequest<'_>>,
) -> Result<Box<dyn KernelResultIterator<ActionsBatch>>> {
    let schema = CheckpointSchema::try_new(checkpoint)?;
    let ctx = ReadContext {
        table_root: log_root.table_root().clone(),
        // TODO(#2866): inherit each file's commit timestamp instead of a non-zero constant.
        modification_time: 1,
        data_change: false,
        stats: stats_request
            .map(|request| StatsRead::try_new(&schema, request))
            .transpose()?,
        partition: PartitionRead::try_new(&schema, checkpoint.metadata().partition_columns())?,
        // TODO(#4049): pass the table's file metadata field IDs.
        file_metadata: FileMetadataRead::try_new(FileMetadataFieldIds::default())?,
    };
    let projector = ActionProjector::try_new(engine, ADD_NAME, ctx.add_schema(), read_schema)?;
    // The engine's handlers carry any cancellation token bound to this read.
    let adds = read_add_actions_from_amt(engine, checkpoint, &ctx, None)?;
    Ok(Box::new(adds.map(move |batch| {
        // `ActionsBatch` does not take a `FilteredEngineData` yet, so drop the deselected rows
        // here; otherwise replay would read them as live adds.
        let selected = batch?.apply_selection_vector()?;
        Ok(ActionsBatch::new(
            projector.project(selected.as_ref())?,
            false,
        ))
    })))
}

/// One batch of the `action` rows `rows` (each a value of `source`'s single `action` field),
/// projected onto `read_schema`, or no batch when there are no rows.
fn inline_actions(
    engine: &dyn Engine,
    action: &str,
    source: SchemaRef,
    rows: impl IntoIterator<Item = impl Into<Scalar>>,
    read_schema: SchemaRef,
) -> KernelResult<Box<dyn KernelResultIterator<ActionsBatch>>> {
    let rows: Vec<_> = rows.into_iter().map(|row| vec![row.into()]).collect();
    if rows.is_empty() {
        return Ok(Box::new(iter::empty()));
    }
    let projector = ActionProjector::try_new(engine, action, source.clone(), read_schema)?;
    let data = engine.evaluation_handler().create_many(source, rows)?;
    let batch = ActionsBatch::new(projector.project(data.as_ref())?, false);
    Ok(Box::new(iter::once(Ok(batch))))
}

/// The `action` rows held inline (`rows`, each a value of `source`'s single `action` field) and in
/// `sidecars`, projected onto `read_schema`.
fn inline_and_sidecar_actions(
    engine: &dyn Engine,
    log_root: &LogRoot,
    action: &str,
    source: SchemaRef,
    rows: impl IntoIterator<Item = impl Into<Scalar>>,
    sidecars: &[Sidecar],
    read_schema: SchemaRef,
) -> KernelResult<Box<dyn KernelResultIterator<ActionsBatch>>> {
    let inline = inline_actions(engine, action, source.clone(), rows, read_schema.clone())?;
    let spilled = read_sidecar_actions(engine, log_root, sidecars, action, source, read_schema)?;
    Ok(Box::new(inline.chain(spilled)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::actions::{
        ADD_SCHEMA, Add, COMMIT_INFO_NAME, ContentRoot, DomainMetadata, Metadata, Protocol,
        REMOVE_FIELD, SetTransaction, get_commit_schema,
    };
    use crate::arrow::array::{Array as _, AsArray as _, RecordBatch};
    use crate::arrow::datatypes::Int64Type;
    use crate::content_tree::stats::{field_with_id, stats_schema};
    use crate::content_tree::test_utils::{
        action_paths, added_data_entry, data_manifest_entry, entry_batch_with_stats,
        partition_stats, write_manifest, write_manifest_with_stats,
    };
    use crate::content_tree::{ContentTreeNodeEntry, TrackingStatus};
    use crate::engine::CancellableEngine;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::SyncEngine;
    use crate::expressions::{ArrayData, StructData};
    use crate::log_segment::tests::{add_checkpoint_to_store, latest_log_segment};
    use crate::log_segment::{CheckpointReadOptions, LogSegment};
    use crate::object_store::ObjectStoreExt as _;
    use crate::object_store::memory::InMemory;
    use crate::object_store::path::Path;
    use crate::partition::serialization::serialize_partition_value;
    use crate::scan::test_utils::add_batch_simple;
    use crate::scan::{CHECKPOINT_READ_SCHEMA, COMMIT_READ_SCHEMA};
    use crate::schema::{
        ArrayType, ColumnMetadataKey, DataType, IntervalDayToSecondType, IntervalYearToMonthType,
        MetadataValue, PrimitiveType, StructField, StructType, schema_ref,
    };
    use crate::unit_test_utils::adaptive_metadata_fixtures::{
        adaptive_metadata_pm, checkpoint_action_with_root, commit_files,
        create_adaptive_metadata_table, write_sidecar,
    };
    use crate::unit_test_utils::{
        Action, TestCancellationToken, assert_result_error_with_message,
        test_schema_flat_with_column_mapping,
    };
    use crate::{CancellationTokenRef, Error, Version};

    const TABLE_ROOT: &str = "memory:///";
    const ROOT_PATH: &str = "metadata/root.parquet";
    /// The version [`two_adds_then_add_and_remove`] has committed `a` and `b` by.
    const TWO_ADDS_VERSION: Version = 2;

    fn table_root() -> Url {
        Url::parse(TABLE_ROOT).unwrap()
    }

    fn log_root() -> LogRoot {
        LogRoot::new(table_root()).unwrap()
    }

    /// An adaptiveMetadata table that adds `a` and `b` (by [`TWO_ADDS_VERSION`]), then adds `c`
    /// and removes `a`.
    fn two_adds_then_add_and_remove(store: &Arc<InMemory>) -> SyncEngine {
        let engine = SyncEngine::new_with_store(store.clone());
        create_adaptive_metadata_table(&engine, &table_root(), &[]);
        commit_files(&engine, &table_root(), &["a.parquet"], &[]);
        commit_files(&engine, &table_root(), &["b.parquet"], &[]);
        commit_files(&engine, &table_root(), &["c.parquet"], &["a.parquet"]);
        engine
    }

    /// Root entries for `a` and `b`, with a deleted `gone` between them that is not a live file.
    fn tree_with_deleted_entry() -> [ContentTreeNodeEntry; 3] {
        let mut gone = added_data_entry("gone.parquet", 1, 1, 0, 0);
        gone.tracking.status = TrackingStatus::Deleted;
        [
            added_data_entry("a.parquet", 1, 1, 0, 0),
            gone,
            added_data_entry("b.parquet", 1, 1, 1, 1),
        ]
    }

    /// A checkpoint action at `version` whose root manifest holds `entries`.
    fn checkpoint_with_tree(
        engine: &SyncEngine,
        entries: &[ContentTreeNodeEntry],
        version: Version,
    ) -> CheckpointAction {
        let root = write_manifest(engine, table_root().join(ROOT_PATH).unwrap(), entries);
        checkpoint_action_with_root(ROOT_PATH, root.size as i64, version).unwrap()
    }

    /// A read batch's `(is_log_batch, add paths, remove paths)`.
    type BatchPaths = (bool, Vec<String>, Vec<String>);

    /// Reads `log_segment` with `checkpoint`, returning each batch's [`BatchPaths`].
    fn read_paths(
        engine: &SyncEngine,
        log_segment: &LogSegment,
        checkpoint: &CheckpointAction,
        commit_schema: SchemaRef,
        checkpoint_schema: SchemaRef,
    ) -> KernelResult<Vec<BatchPaths>> {
        log_segment
            .read_actions_with_checkpoint_action(
                engine,
                checkpoint,
                &table_root(),
                commit_schema,
                checkpoint_schema,
                CheckpointReadOptions::default(),
                None,
            )?
            .actions
            .map(|batch| {
                let ActionsBatch {
                    actions,
                    is_log_batch,
                } = batch?;
                let batch = actions.try_into_record_batch()?;
                Ok((
                    is_log_batch,
                    action_paths(&batch, ADD_NAME),
                    action_paths(&batch, REMOVE_NAME),
                ))
            })
            .collect()
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    /// The batches a read of [`two_adds_then_add_and_remove`] yields with a checkpoint action at
    /// [`TWO_ADDS_VERSION`] over [`tree_with_deleted_entry`]: the later commit, then the tree.
    fn commit_then_tree_batches() -> Vec<BatchPaths> {
        vec![
            (true, strings(&["c.parquet"]), strings(&["a.parquet"])),
            (false, strings(&["a.parquet", "b.parquet"]), vec![]),
        ]
    }

    #[test]
    fn reads_commits_after_checkpoint_version_then_tree_adds() {
        let store = Arc::new(InMemory::new());
        let engine = two_adds_then_add_and_remove(&store);
        let checkpoint =
            checkpoint_with_tree(&engine, &tree_with_deleted_entry(), TWO_ADDS_VERSION);

        let batches = read_paths(
            &engine,
            &latest_log_segment(&table_root(), &engine),
            &checkpoint,
            COMMIT_READ_SCHEMA.clone(),
            CHECKPOINT_READ_SCHEMA.clone(),
        )
        .unwrap();

        assert_eq!(batches, commit_then_tree_batches());
    }

    #[rstest]
    #[case::spans_checkpoint_version(
        TWO_ADDS_VERSION,
        TWO_ADDS_VERSION,
        commit_then_tree_batches()
    )]
    #[case::starts_after_checkpoint_version(
        TWO_ADDS_VERSION - 1,
        TWO_ADDS_VERSION,
        vec![
            (true, strings(&["c.parquet"]), strings(&["a.parquet"])),
            (true, strings(&["b.parquet"]), vec![]),
            (false, strings(&["a.parquet", "b.parquet"]), vec![]),
        ]
    )]
    #[tokio::test]
    async fn checkpoint_action_replay_ignores_compactions(
        #[case] checkpoint_version: Version,
        #[case] compaction_start: Version,
        #[case] expected: Vec<BatchPaths>,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = two_adds_then_add_and_remove(&store);
        let checkpoint =
            checkpoint_with_tree(&engine, &tree_with_deleted_entry(), checkpoint_version);
        let name = format!(
            "{compaction_start:020}.{:020}.compacted.json",
            TWO_ADDS_VERSION + 1
        );
        let compacted = serde_json::to_string(&Action::Add(Add {
            path: "compacted.parquet".to_string(),
            size: 1,
            modification_time: 1,
            data_change: true,
            ..Default::default()
        }))
        .unwrap();
        let path = Path::from(format!("_delta_log/{name}"));
        store.put(&path, compacted.clone().into()).await.unwrap();
        let log_segment = latest_log_segment(&table_root(), &engine);
        assert_eq!(log_segment.listed.ascending_compaction_files.len(), 1);

        let batches = read_paths(
            &engine,
            &log_segment,
            &checkpoint,
            COMMIT_READ_SCHEMA.clone(),
            CHECKPOINT_READ_SCHEMA.clone(),
        )
        .unwrap();

        assert_eq!(batches, expected);
    }

    #[test]
    fn tree_adds_have_constant_modification_time_and_no_data_change() {
        let engine = SyncEngine::in_memory();
        let checkpoint =
            checkpoint_with_tree(&engine, &[added_data_entry("a.parquet", 1, 1, 0, 0)], 1);

        let batches: Vec<_> = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .unwrap()
        .map(|batch| batch.unwrap().actions.try_into_record_batch().unwrap())
        .collect();

        let [batch] = batches.as_slice() else {
            panic!("expected one batch, got {}", batches.len());
        };
        let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
        let modification_time = add.column_by_name("modificationTime").unwrap();
        let data_change = add.column_by_name("dataChange").unwrap().as_boolean();
        assert_eq!(modification_time.as_primitive::<Int64Type>().value(0), 1);
        assert!(!data_change.value(0));
    }

    #[test]
    fn tree_adds_read_null_stats_and_stats_parsed() {
        let engine = SyncEngine::in_memory();
        let checkpoint =
            checkpoint_with_tree(&engine, &[added_data_entry("a.parquet", 1, 5, 0, 0)], 1);
        let read_schema = schema_ref! {
            nullable ADD_NAME: {
                nullable "path": STRING,
                nullable "stats": STRING,
                nullable "stats_parsed": { nullable "numRecords": LONG },
            },
        };

        let batches: Vec<_> =
            read_checkpoint_action(&engine, &checkpoint, &log_root(), read_schema, None)
                .unwrap()
                .map(|batch| batch.unwrap().actions.try_into_record_batch().unwrap())
                .collect();

        let [batch] = batches.as_slice() else {
            panic!("expected one batch, got {}", batches.len());
        };
        let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
        assert!(add.is_valid(0));
        // TODO(#2866): expect `numRecords` 5 in both once the tree's stats are carried over.
        assert!(add.column_by_name("stats").unwrap().is_null(0));
        assert!(add.column_by_name("stats_parsed").unwrap().is_null(0));
    }

    #[test]
    fn schema_without_adds_reads_no_manifest() {
        let store = Arc::new(InMemory::new());
        let engine = two_adds_then_add_and_remove(&store);
        // The root manifest does not exist, so reading it would fail.
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, TWO_ADDS_VERSION).unwrap();
        let removes = schema_ref! { (&REMOVE_FIELD) };

        let batches = read_paths(
            &engine,
            &latest_log_segment(&table_root(), &engine),
            &checkpoint,
            removes.clone(),
            removes,
        )
        .unwrap();

        // The only batch is the log batch of the commit after the checkpoint action's version,
        // which removes `a`. The checkpoint action yields no batch, since a checkpoint holds no
        // removes and the schema asks for nothing else.
        assert_eq!(batches, vec![(true, vec![], strings(&["a.parquet"]))]);
    }

    #[rstest]
    #[tokio::test]
    async fn checkpoint_file_at_or_after_checkpoint_action_is_unsupported(
        #[values(TWO_ADDS_VERSION, TWO_ADDS_VERSION + 1)] file_version: Version,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = two_adds_then_add_and_remove(&store);
        add_checkpoint_to_store(
            &store,
            add_batch_simple(get_commit_schema().clone()),
            &format!("{file_version:020}.checkpoint.parquet"),
        )
        .await
        .unwrap();
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, TWO_ADDS_VERSION).unwrap();

        let result = read_paths(
            &engine,
            &latest_log_segment(&table_root(), &engine),
            &checkpoint,
            COMMIT_READ_SCHEMA.clone(),
            CHECKPOINT_READ_SCHEMA.clone(),
        );

        assert_result_error_with_message(
            result,
            &format!("standalone checkpoint at version {file_version} is not yet supported"),
        );
    }

    #[rstest]
    #[case::negative(-1, -1, "version -1 is outside the log segment's versions 0..=3")]
    #[case::after_segment_end(4, 4, "version 4 is outside the log segment's versions 0..=3")]
    #[case::older_content_root(2, 1, "content root version 1 is older than its version 2")]
    fn rejects_checkpoint_action_versions_it_cannot_read(
        #[case] version: i64,
        #[case] content_root_version: i64,
        #[case] message: &str,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = two_adds_then_add_and_remove(&store);
        let checkpoint = CheckpointAction {
            version,
            content_root: ContentRoot::new(ROOT_PATH.to_string(), 1, content_root_version),
            ..checkpoint_action_with_root(ROOT_PATH, 1, 0).unwrap()
        };

        let result = read_paths(
            &engine,
            &latest_log_segment(&table_root(), &engine),
            &checkpoint,
            COMMIT_READ_SCHEMA.clone(),
            CHECKPOINT_READ_SCHEMA.clone(),
        );

        assert_result_error_with_message(result, message);
    }

    #[test]
    fn tree_adds_project_onto_a_subset_read_schema_with_removes() {
        let engine = SyncEngine::in_memory();
        let checkpoint = checkpoint_with_tree(&engine, &tree_with_deleted_entry(), 1);
        let read_schema = schema_ref! {
            nullable ADD_NAME: { ..(ADD_SCHEMA.fields().filter(|f| f.name() != "stats")) },
            (&REMOVE_FIELD),
        };

        let batches: Vec<_> =
            read_checkpoint_action(&engine, &checkpoint, &log_root(), read_schema.clone(), None)
                .unwrap()
                .map(|batch| batch.unwrap().actions.try_into_record_batch().unwrap())
                .collect();

        let [batch] = batches.as_slice() else {
            panic!("expected one batch, got {}", batches.len());
        };
        let field_names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let expected_names: Vec<_> = read_schema.fields().map(|f| f.name().clone()).collect();
        assert_eq!(field_names, expected_names);
        assert_eq!(
            action_paths(batch, ADD_NAME),
            strings(&["a.parquet", "b.parquet"])
        );
        assert_eq!(batch.column_by_name(REMOVE_NAME).unwrap().null_count(), 2);
    }

    #[test]
    fn cancelled_read_stops() {
        let engine = SyncEngine::in_memory();
        let checkpoint = checkpoint_with_tree(&engine, &tree_with_deleted_entry(), 1);
        let token: CancellationTokenRef = Arc::new(TestCancellationToken::cancelled());
        let result = read_checkpoint_action(
            &CancellableEngine::new(&engine, token),
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        );
        assert!(matches!(result, Err(Error::Kernel(KernelError::Cancelled))));
    }

    fn partitioned_metadata(data_type: DataType, mode: &str) -> Metadata {
        let (_, metadata) = adaptive_metadata_pm(test_schema_flat_with_column_mapping(), &["id"]);
        let field = StructField::nullable("id", data_type).with_metadata([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(1),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String("phys_id".into()),
            ),
        ]);
        let mut json = serde_json::to_value(metadata).unwrap();
        json["schemaString"] = serde_json::to_string(&StructType::new_unchecked([field]))
            .unwrap()
            .into();
        json["configuration"]["delta.columnMapping.mode"] = mode.into();
        serde_json::from_value(json).unwrap()
    }

    #[rstest]
    #[case::string(Scalar::from("a/b"))]
    #[case::empty_string(Scalar::from(""))]
    #[case::boolean(Scalar::Boolean(true))]
    #[case::byte(Scalar::Byte(-128))]
    #[case::short(Scalar::Short(-32768))]
    #[case::integer(Scalar::Integer(i32::MAX))]
    #[case::long(Scalar::Long(i64::MIN))]
    #[case::date(Scalar::Date(-1))]
    #[case::date_before_common_era(Scalar::Date(-719_529))]
    #[case::date_extended_year(Scalar::Date(2_932_897))]
    #[case::timestamp(Scalar::Timestamp(1_700_000_000_123_456))]
    #[case::timestamp_whole_second(Scalar::Timestamp(1_700_000_000_000_000))]
    #[case::timestamp_before_epoch(Scalar::Timestamp(-1))]
    #[case::timestamp_ntz(Scalar::TimestampNtz(1_700_000_000_123_456))]
    #[case::timestamp_ntz_before_epoch(Scalar::TimestampNtz(-1))]
    #[case::float(Scalar::Float(1.0e20))]
    #[case::float_small(Scalar::Float(1.5e-5))]
    #[case::float_nan(Scalar::Float(f32::NAN))]
    #[case::float_negative_zero(Scalar::Float(-0.0))]
    #[case::double(Scalar::Double(-2.5))]
    #[case::double_infinity(Scalar::Double(f64::INFINITY))]
    #[case::double_large_exponent(Scalar::Double(f64::MAX))]
    #[case::decimal(Scalar::decimal(4200, 10, 2).unwrap())]
    #[case::decimal_negative(Scalar::decimal(-5, 10, 2).unwrap())]
    #[case::decimal_scale_zero(Scalar::decimal(42, 10, 0).unwrap())]
    #[case::decimal_max_precision(Scalar::decimal(10_i128.pow(38) - 1, 38, 18).unwrap())]
    #[case::binary(Scalar::Binary(b"bin".to_vec()))]
    #[case::empty_binary(Scalar::Binary(vec![]))]
    fn partitioned_checkpoint_action_reads_partition_values(
        #[case] value: Scalar,
        #[values("name", "id")] mode: &str,
        #[values(false, true)] in_leaf: bool,
    ) {
        // GIVEN: partition stats with producer-chosen names, nulls, and zero-record files.
        let engine = SyncEngine::in_memory();
        let data_type = value.data_type();
        let stats_schema = stats_schema(&StructType::new_unchecked([field_with_id(
            "producer_name",
            data_type.clone(),
            true,
            1,
        )]))
        .unwrap();
        let stats = |bound, count| partition_stats(&stats_schema, &[Some((bound, Some(count)))]);
        let entries = [
            added_data_entry("a.parquet", 1, 1, 0, 0),
            added_data_entry("b.parquet", 1, 1, 1, 0),
            added_data_entry("c.parquet", 1, 0, 2, 0),
            added_data_entry("d.parquet", 1, 0, 2, 0),
            added_data_entry("e.parquet", 1, 1, 2, 0),
        ];
        let path = if in_leaf {
            "metadata/leaf.parquet"
        } else {
            ROOT_PATH
        };
        let manifest = write_manifest_with_stats(
            &engine,
            table_root().join(path).unwrap(),
            &entries,
            &stats_schema,
            vec![
                stats(value.clone(), 0),
                stats(Scalar::Null(data_type.clone()), 1),
                stats(value.clone(), 0),
                stats(Scalar::Null(data_type.clone()), 0),
                partition_stats(&stats_schema, &[Some((value.clone(), None))]),
            ],
        );
        let root = if in_leaf {
            let leaf = data_manifest_entry(path, manifest.size as i64, TrackingStatus::Added);
            write_manifest(&engine, table_root().join(ROOT_PATH).unwrap(), &[leaf])
        } else {
            manifest
        };
        let checkpoint = CheckpointAction {
            metadata: partitioned_metadata(data_type, mode),
            ..checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
        };

        // WHEN: reading adds from the checkpoint action.
        let batches: Vec<_> = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .unwrap()
        .map(|batch| batch.unwrap().actions.try_into_record_batch().unwrap())
        .filter(|batch| batch.num_rows() > 0)
        .collect();

        // THEN: map keys use physical names and values follow Delta serialization.
        let [batch] = batches.as_slice() else {
            panic!("expected one batch")
        };
        let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
        let maps = add.column_by_name("partitionValues").unwrap().as_map();
        let serialized = serialize_partition_value(&value).unwrap();
        let expected = [
            serialized.clone(),
            None,
            serialized.clone(),
            None,
            serialized,
        ];
        for (row, expected) in expected.iter().enumerate() {
            let map = maps.value(row);
            let keys = map.column(0).as_string::<i32>();
            let values = map.column(1).as_string::<i32>();
            assert_eq!(keys.value(0), "phys_id");
            assert_eq!(values.iter().next().unwrap(), expected.as_deref());
        }
    }

    #[test]
    fn partitioned_checkpoint_action_matches_stats_fields_by_id_not_order_or_name() {
        // GIVEN: stats fields in reverse order with names unrelated to the table columns.
        let engine = SyncEngine::in_memory();
        let stats_schema = stats_schema(&StructType::new_unchecked([
            field_with_id("writer_b", DataType::STRING, true, 2),
            field_with_id("writer_a", DataType::LONG, true, 1),
        ]))
        .unwrap();
        let stats = partition_stats(
            &stats_schema,
            &[
                Some((Scalar::from("west"), Some(0))),
                Some((Scalar::Long(12), Some(0))),
            ],
        );
        let root = write_manifest_with_stats(
            &engine,
            table_root().join(ROOT_PATH).unwrap(),
            &[added_data_entry("a.parquet", 1, 1, 0, 0)],
            &stats_schema,
            vec![stats],
        );
        let (_, metadata) =
            adaptive_metadata_pm(test_schema_flat_with_column_mapping(), &["id", "name"]);
        let checkpoint = CheckpointAction {
            metadata,
            ..checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
        };

        // WHEN: reading the resulting Add action.
        let batches: Vec<_> = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .unwrap()
        .map(|batch| batch.unwrap().actions.try_into_record_batch().unwrap())
        .collect();

        // THEN: each physical partition key receives the value at its assigned field ID.
        let [batch] = batches.as_slice() else {
            panic!("expected one batch")
        };
        let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
        let map = add
            .column_by_name("partitionValues")
            .unwrap()
            .as_map()
            .value(0);
        let keys = map.column(0).as_string::<i32>();
        let values = map.column(1).as_string::<i32>();
        let actual: std::collections::HashMap<_, _> = keys.iter().zip(values.iter()).collect();
        assert_eq!(actual.get(&Some("phys_id")), Some(&Some("12")));
        assert_eq!(actual.get(&Some("phys_name")), Some(&Some("west")));
    }

    #[rstest]
    fn partitioned_checkpoint_action_rejects_unrepresentable_bound(
        #[values(false, true)] deleted: bool,
    ) {
        // GIVEN: an entry whose date bound cannot be serialized, alongside a valid entry.
        let engine = SyncEngine::in_memory();
        let stats_schema = stats_schema(&StructType::new_unchecked([field_with_id(
            "producer_name",
            DataType::DATE,
            true,
            1,
        )]))
        .unwrap();
        let mut invalid = added_data_entry("invalid.parquet", 1, 1, 0, 0);
        if deleted {
            invalid.tracking.status = TrackingStatus::Deleted;
        }
        let root = write_manifest_with_stats(
            &engine,
            table_root().join(ROOT_PATH).unwrap(),
            &[invalid, added_data_entry("valid.parquet", 1, 1, 1, 0)],
            &stats_schema,
            vec![
                partition_stats(&stats_schema, &[Some((Scalar::Date(i32::MAX), Some(0)))]),
                partition_stats(&stats_schema, &[Some((Scalar::Date(0), Some(0)))]),
            ],
        );
        let checkpoint = CheckpointAction {
            metadata: partitioned_metadata(DataType::DATE, "id"),
            ..checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
        };

        // WHEN: reading the checkpoint Add actions.
        let result = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .and_then(|stream| {
            stream
                .map(|batch| batch.map(|_| ()))
                .collect::<KernelResult<Vec<_>>>()
                .map_err(Error::from)
        });

        // THEN: the malformed manifest fails the read, even when the entry is deleted.
        assert_result_error_with_message(result, "to temporal for Date32");
    }

    #[test]
    fn partitioned_checkpoint_action_ignores_partition_tuple() {
        // GIVEN: conflicting partition stats and a partition tuple.
        let engine = SyncEngine::in_memory();
        let stats_schema = stats_schema(&StructType::new_unchecked([field_with_id(
            "producer_name",
            DataType::LONG,
            true,
            1,
        )]))
        .unwrap();
        let stats = partition_stats(&stats_schema, &[Some((Scalar::Long(42), Some(0)))]);
        let data = entry_batch_with_stats(
            &engine,
            &[added_data_entry("a.parquet", 1, 1, 0, 0)],
            &stats_schema,
            vec![stats],
        );
        let tuple_schema = Arc::new(StructType::new_unchecked([field_with_id(
            "tuple_name",
            DataType::LONG,
            true,
            1000,
        )]));
        let tuple_type = DataType::from(tuple_schema.as_ref().clone());
        let tuple =
            Scalar::Struct(StructData::try_new(tuple_schema, vec![Scalar::Long(99)]).unwrap());
        let column = ArrayData::try_new(ArrayType::new(tuple_type.clone(), true), [tuple]).unwrap();
        let schema = Arc::new(StructType::new_unchecked([field_with_id(
            "partition",
            tuple_type,
            true,
            102,
        )]));
        let data = data.append_columns(schema, vec![column]).unwrap();
        let size = engine
            .parquet_handler()
            .write_parquet_file(
                table_root().join(ROOT_PATH).unwrap(),
                Box::new(iter::once(Ok(data))),
            )
            .unwrap();
        let checkpoint = CheckpointAction {
            metadata: partitioned_metadata(DataType::LONG, "id"),
            ..checkpoint_action_with_root(ROOT_PATH, size as i64, 1).unwrap()
        };

        // WHEN: reading the checkpoint Add.
        let batch = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .actions
        .try_into_record_batch()
        .unwrap();

        // THEN: the stats bound, not the tuple, supplies the partition value.
        let add = batch.column_by_name(ADD_NAME).unwrap().as_struct();
        let map = add
            .column_by_name("partitionValues")
            .unwrap()
            .as_map()
            .value(0);
        assert_eq!(map.column(1).as_string::<i32>().value(0), "42");
    }

    #[rstest]
    #[case::missing_content_stats(0)]
    #[case::missing_column_stats(1)]
    #[case::null_count_missing(2)]
    #[case::null_count_mismatch(3)]
    fn partitioned_checkpoint_action_rejects_missing_partition_stats(
        #[case] missing: u8,
        #[values(false, true)] in_leaf: bool,
        #[values(false, true)] deleted: bool,
    ) {
        // GIVEN: a live or deleted entry without usable partition stats.
        let engine = SyncEngine::in_memory();
        let stats_schema = stats_schema(&StructType::new_unchecked([field_with_id(
            "producer_name",
            DataType::LONG,
            true,
            1,
        )]))
        .unwrap();
        let mut entry = added_data_entry("a.parquet", 1, 1, 0, 0);
        if deleted {
            entry.tracking.status = TrackingStatus::Deleted;
        }
        let path = if in_leaf {
            "metadata/leaf.parquet"
        } else {
            ROOT_PATH
        };
        let manifest = if missing == 0 {
            write_manifest(&engine, table_root().join(path).unwrap(), &[entry])
        } else {
            let values = match missing {
                1 => vec![None],
                2 => vec![Some((Scalar::Null(DataType::LONG), None))],
                _ => vec![Some((Scalar::Null(DataType::LONG), Some(0)))],
            };
            write_manifest_with_stats(
                &engine,
                table_root().join(path).unwrap(),
                &[entry],
                &stats_schema,
                vec![partition_stats(&stats_schema, &values)],
            )
        };
        let root = if in_leaf {
            let leaf = data_manifest_entry(path, manifest.size as i64, TrackingStatus::Added);
            write_manifest(&engine, table_root().join(ROOT_PATH).unwrap(), &[leaf])
        } else {
            manifest
        };
        let checkpoint = CheckpointAction {
            metadata: partitioned_metadata(DataType::LONG, "id"),
            ..checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
        };

        // WHEN: reading the checkpoint's Add actions.
        let result = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .and_then(|stream| {
            stream
                .map(|batch| batch.map(|batch| batch.actions.try_into_record_batch().unwrap()))
                .collect::<KernelResult<Vec<_>>>()
                .map_err(Error::from)
        });

        // THEN: invalid live entries fail, while deleted entries emit no Add rows.
        if deleted {
            let paths: Vec<String> = result
                .unwrap()
                .iter()
                .flat_map(|batch| action_paths(batch, ADD_NAME))
                .collect();
            assert!(
                paths.is_empty(),
                "deleted entry emitted Add paths: {paths:?}"
            );
        } else {
            assert_result_error_with_message(
                result,
                "missing or invalid partition stats for column 'id'",
            );
        }
    }

    #[test]
    fn partitioned_checkpoint_action_names_second_partition_column_missing_stats() {
        // GIVEN: partition columns `id` and `name`, where `id` has valid stats and `name` has no
        // content_stats field for its live entry.
        let engine = SyncEngine::in_memory();
        let (_, metadata) =
            adaptive_metadata_pm(test_schema_flat_with_column_mapping(), &["id", "name"]);
        let stats_schema = stats_schema(&StructType::new_unchecked([
            field_with_id("phys_id", DataType::LONG, true, 1),
            field_with_id("phys_name", DataType::STRING, true, 2),
        ]))
        .unwrap();
        let entry = added_data_entry("a.parquet", 1, 1, 0, 0);
        let stats = partition_stats(&stats_schema, &[Some((Scalar::Long(1), Some(0))), None]);
        let root = write_manifest_with_stats(
            &engine,
            table_root().join(ROOT_PATH).unwrap(),
            &[entry],
            &stats_schema,
            vec![stats],
        );
        let checkpoint = CheckpointAction {
            metadata,
            ..checkpoint_action_with_root(ROOT_PATH, root.size as i64, 1).unwrap()
        };

        // WHEN: reading the checkpoint's Add actions.
        let result = read_checkpoint_action(
            &engine,
            &checkpoint,
            &log_root(),
            CHECKPOINT_READ_SCHEMA.clone(),
            None,
        )
        .and_then(|stream| {
            stream
                .map(|batch| batch.map(|_| ()))
                .collect::<KernelResult<Vec<_>>>()
                .map_err(Error::from)
        });

        // THEN: the error names `name`, the first partition column without valid stats.
        assert_result_error_with_message(
            result,
            "missing or invalid partition stats for column 'name'",
        );
    }

    #[rstest]
    #[case::year_month(PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalMonth))]
    #[case::day_time(PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDay))]
    fn partitioned_checkpoint_action_rejects_interval_partition_types(
        #[case] data_type: PrimitiveType,
    ) {
        let engine = SyncEngine::in_memory();
        let data_type = DataType::from(data_type);
        let checkpoint = CheckpointAction {
            metadata: partitioned_metadata(data_type.clone(), "id"),
            ..checkpoint_action_with_root(ROOT_PATH, 1, 1).unwrap()
        };
        let expected = format!("partition column 'id' of type {data_type}");
        assert_result_error_with_message(
            read_checkpoint_action(
                &engine,
                &checkpoint,
                &log_root(),
                CHECKPOINT_READ_SCHEMA.clone(),
                None,
            ),
            &expected,
        );
    }

    #[test]
    fn protocol_and_metadata_come_from_the_checkpoint_action() {
        let engine = SyncEngine::in_memory();
        // The root manifest does not exist, so reading it would fail.
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, 1).unwrap();
        let read_schema = get_commit_schema()
            .project(&[PROTOCOL_NAME, METADATA_NAME])
            .unwrap();

        let batches: Vec<_> =
            read_checkpoint_action(&engine, &checkpoint, &log_root(), read_schema, None)
                .unwrap()
                .map(|batch| batch.unwrap())
                .collect();

        let [protocol, metadata] = batches.as_slice() else {
            panic!("expected two batches, got {}", batches.len());
        };
        assert!(!protocol.is_log_batch && !metadata.is_log_batch);
        assert_eq!(
            Protocol::try_new_from_data(protocol.actions.as_ref()).unwrap(),
            Some(checkpoint.protocol().clone())
        );
        assert_eq!(
            Metadata::try_new_from_data(metadata.actions.as_ref()).unwrap(),
            Some(checkpoint.metadata().clone())
        );
    }

    /// Sets a checkpoint action's inline entries of one action kind, by key, and its sidecars of
    /// that kind.
    type SetActions = fn(&mut CheckpointAction, &[&str], Vec<Sidecar>);

    /// Sets the inline `txn` entries of `checkpoint` to `app_ids` and its `txn` sidecars to
    /// `sidecars`.
    fn set_transactions(
        checkpoint: &mut CheckpointAction,
        app_ids: &[&str],
        sidecars: Vec<Sidecar>,
    ) {
        checkpoint.transactions = app_ids.iter().map(|id| transaction(id)).collect();
        checkpoint.txn_sidecars = sidecars;
    }

    fn transaction(app_id: &str) -> SetTransaction {
        SetTransaction::new(app_id.to_string(), 1, None)
    }

    /// Sets the inline `domainMetadata` entries of `checkpoint` to `domains` and its
    /// `domainMetadata` sidecars to `sidecars`.
    fn set_domain_metadata(
        checkpoint: &mut CheckpointAction,
        domains: &[&str],
        sidecars: Vec<Sidecar>,
    ) {
        checkpoint.domain_metadata = domains.iter().map(|d| domain_metadata(d)).collect();
        checkpoint.domain_metadata_sidecars = sidecars;
    }

    fn domain_metadata(domain: &str) -> DomainMetadata {
        DomainMetadata::new(domain.to_string(), format!("{domain}-cfg"))
    }

    /// The non-null `<action>.<key>` values of `batch`.
    fn action_keys(batch: &RecordBatch, action: &str, key: &str) -> Vec<String> {
        let action = batch.column_by_name(action).unwrap().as_struct();
        let keys = action.column_by_name(key).unwrap().as_string::<i32>();
        keys.iter().flatten().map(str::to_string).collect()
    }

    #[rstest]
    #[case::transactions(
        SET_TRANSACTION_NAME,
        LOG_TXN_SCHEMA.clone(),
        "appId",
        set_transactions as SetActions,
        |id: &str| transaction(id).into(),
    )]
    #[case::domain_metadata(
        DOMAIN_METADATA_NAME,
        LOG_DOMAIN_METADATA_SCHEMA.clone(),
        "domain",
        set_domain_metadata as SetActions,
        |domain: &str| domain_metadata(domain).into(),
    )]
    fn actions_come_from_the_checkpoint_action_and_its_sidecars(
        #[case] action: &str,
        #[case] source_schema: SchemaRef,
        #[case] key: &str,
        #[case] set_actions: SetActions,
        #[case] sidecar_row: fn(&str) -> Scalar,
    ) {
        let engine = SyncEngine::in_memory();
        // The root manifest does not exist, so reading it would fail.
        let mut checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, 1).unwrap();
        let sidecar = write_sidecar(
            &engine,
            &table_root(),
            "spilled.parquet",
            source_schema.clone(),
            vec![sidecar_row("c")],
        );
        set_actions(&mut checkpoint, &["a", "b"], vec![sidecar]);

        let keys: Vec<_> =
            read_checkpoint_action(&engine, &checkpoint, &log_root(), source_schema, None)
                .unwrap()
                .flat_map(|batch| {
                    let batch = batch.unwrap();
                    assert!(!batch.is_log_batch);
                    action_keys(&batch.actions.try_into_record_batch().unwrap(), action, key)
                })
                .collect();

        assert_eq!(keys, ["a", "b", "c"]);
    }

    #[test]
    fn unsupported_action_kind_errors() {
        let engine = SyncEngine::in_memory();
        let checkpoint = checkpoint_action_with_root(ROOT_PATH, 1, 1).unwrap();
        let schema = get_commit_schema()
            .project(&[ADD_NAME, COMMIT_INFO_NAME])
            .unwrap();
        assert_result_error_with_message(
            read_checkpoint_action(&engine, &checkpoint, &log_root(), schema, None),
            &format!("reading `{COMMIT_INFO_NAME}` actions"),
        );
    }
}
