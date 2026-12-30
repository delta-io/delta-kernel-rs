//! This module holds functionality for managing transactions.
mod committed;
mod create_table;
#[cfg(feature = "declarative-plans")]
mod declarative;
mod deletion_vector;
mod deletion_vector_writer;
mod partition_value;
mod transaction_id;
mod update_table;
mod write_context;

use std::collections::HashMap;
use std::sync::Arc;

pub use committed::{
    committed_transaction_post_commit_snapshot, committed_transaction_version,
    free_committed_transaction,
};
pub use create_table::*;
#[cfg(feature = "declarative-plans")]
pub use declarative::*;
pub use deletion_vector::{
    ExclusiveDvDescriptor, ExclusiveDvDescriptorMap, KernelDvStorageType, dv_descriptor_map_insert,
    dv_descriptor_map_new, dv_descriptor_new, free_dv_descriptor, free_dv_descriptor_map,
    update_table_txn_update_deletion_vectors,
};
pub use deletion_vector_writer::{
    DvFlushFn, DvWriteFn, ExclusiveDeletionVector, ExclusiveDvWriter, FfiDvWriteResult,
    FfiDvWriterOutput, deletion_vector_add_indexes, dv_writer_finalize, dv_writer_write,
    free_deletion_vector, free_dv_writer, new_deletion_vector, new_dv_writer,
};
use delta_kernel::committer::{Committer, FileSystemCommitter};
use delta_kernel::schema::SchemaRef;
use delta_kernel::transaction::create_table::CreateTableTransactionBuilder;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{
    CommitResult, CommittedTransaction, CreateTable, ExecutionMode, Imperative, Transaction,
    UpdateTable, UpdateTableOperation, UpdateTableTransactionBuilder,
};
use delta_kernel::{Engine, EngineData};
use delta_kernel_ffi_macros::handle_descriptor;
use derive_more::{Deref, DerefMut};
pub use partition_value::{
    ExclusivePartitionValueMap, free_partition_value_map, partition_value_map_insert_binary,
    partition_value_map_insert_bool, partition_value_map_insert_byte,
    partition_value_map_insert_date, partition_value_map_insert_decimal,
    partition_value_map_insert_double, partition_value_map_insert_float,
    partition_value_map_insert_int, partition_value_map_insert_long,
    partition_value_map_insert_null, partition_value_map_insert_short,
    partition_value_map_insert_string, partition_value_map_insert_timestamp,
    partition_value_map_insert_timestamp_ntz, partition_value_map_new,
};
pub use update_table::*;
#[cfg(feature = "adaptive-metadata-in-dev")]
use url::Url;

use crate::delta_types::{FfiColumnName, FfiNullableStringMap};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::engine_funcs::FileMeta;
use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::scan::EngineSchema;
use crate::schema_visitor::{KernelSchemaVisitorState, extract_kernel_schema};
use crate::{
    ExclusiveEngineData, ExternEngine, KernelResult, KernelStringSlice, SharedExternEngine,
    SharedSnapshot, TryFromStringSlice,
};

unsafe fn apply_nullable_string_map<T>(
    value: T,
    input: &FfiNullableStringMap,
    apply: impl FnOnce(T, HashMap<String, Option<String>>) -> T,
) -> KernelResult<T> {
    Ok(apply(value, unsafe { input.try_to_hash_map() }?))
}

unsafe fn apply_commit_info<T>(
    value: T,
    commit_info: Box<dyn EngineData>,
    schema: &EngineSchema,
    apply: impl FnOnce(T, Box<dyn EngineData>, SchemaRef) -> T,
) -> KernelResult<T> {
    let schema = decode_engine_schema(schema)?;
    Ok(apply(value, commit_info, Arc::new(schema)))
}

unsafe fn apply_domain_metadata<T>(
    value: T,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    apply: impl FnOnce(T, String, String) -> T,
) -> KernelResult<T> {
    let domain = unsafe { domain.try_to_string() }?;
    let configuration = unsafe { configuration.try_to_string() }?;
    Ok(apply(value, domain, configuration))
}

fn decode_engine_schema(schema: &EngineSchema) -> KernelResult<delta_kernel::schema::StructType> {
    let mut visitor_state = KernelSchemaVisitorState::default();
    let schema_id = (schema.visitor)(schema.schema, &mut visitor_state);
    extract_kernel_schema(&mut visitor_state, schema_id)
}

/// A handle for a [`CommittedTransaction`].
///
/// Returned by the create-table and update-table commit functions. Carries the committed
/// version and, when available, the post-commit snapshot. Use [`committed_transaction_version`] and
/// [`committed_transaction_post_commit_snapshot`] to read the contents, then release with
/// [`free_committed_transaction`].
#[handle_descriptor(target=CommittedTransaction, mutable=true, sized=true)]
pub struct ExclusiveCommittedTransaction;

/// Handle for a mutable boxed committer that can be passed across FFI
#[handle_descriptor(target = dyn Committer, mutable = true, sized = false)]
pub struct MutableCommitter;

/// A transaction and the committer bound to it at build time.
#[derive(Deref, DerefMut)]
pub struct FfiTransaction<STATE = UpdateTable, MODE: ExecutionMode = Imperative> {
    #[deref]
    #[deref_mut]
    transaction: Transaction<STATE, MODE>,
    committer: Box<dyn Committer>,
}

/// The create-table counterpart of [`FfiTransaction`].
pub type FfiCreateTableTransaction = FfiTransaction<CreateTable>;

impl<STATE: 'static, MODE: ExecutionMode> FfiTransaction<STATE, MODE> {
    fn new(transaction: Transaction<STATE, MODE>, committer: Box<dyn Committer>) -> Self {
        Self {
            transaction,
            committer,
        }
    }

    fn map(self, map: impl FnOnce(Transaction<STATE, MODE>) -> Transaction<STATE, MODE>) -> Self {
        Self::new(map(self.transaction), self.committer)
    }

    fn try_map(
        self,
        map: impl FnOnce(Transaction<STATE, MODE>) -> KernelResult<Transaction<STATE, MODE>>,
    ) -> KernelResult<Self> {
        Ok(Self::new(map(self.transaction)?, self.committer))
    }

    fn with_operation_metrics(self, metrics: HashMap<String, Option<String>>) -> Self {
        self.map(|txn| txn.with_operation_metrics(metrics))
    }

    fn with_domain_metadata(self, domain: String, configuration: String) -> Self {
        self.map(|txn| txn.with_domain_metadata(domain, configuration))
    }
}

impl<STATE: 'static> FfiTransaction<STATE> {
    fn with_commit_info(self, commit_info: Box<dyn EngineData>, schema: SchemaRef) -> Self {
        self.map(|txn| txn.with_commit_info(commit_info, schema))
    }

    fn commit(self, engine: &dyn Engine) -> delta_kernel::Result<CommitResult<STATE>> {
        self.transaction.commit(engine, self.committer.as_ref())
    }
}

#[cfg(test)]
use create_table::{collect_create_table_columns, create_table_txn_builder_with_data_layout_impl};

#[cfg(test)]
mod tests {
    use std::os::raw::c_void;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use delta_kernel::arrow::array::{Array, ArrayRef, Int32Array, StringArray, StructArray};
    use delta_kernel::arrow::datatypes::Schema as ArrowSchema;
    use delta_kernel::arrow::ffi::to_ffi;
    use delta_kernel::arrow::json::reader::ReaderBuilder;
    use delta_kernel::arrow::record_batch::RecordBatch;
    use delta_kernel::engine::arrow_conversion::TryIntoArrow;
    use delta_kernel::engine::arrow_data::ArrowEngineData;
    use delta_kernel::engine_data::FilteredEngineData;
    use delta_kernel::expressions::ColumnName;
    use delta_kernel::metrics::MetricEvent;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt as _};
    use delta_kernel::parquet::arrow::arrow_writer::ArrowWriter;
    use delta_kernel::parquet::file::properties::WriterProperties;
    use delta_kernel::schema::{
        ColumnMetadataKey, DataType, MetadataValue, SchemaRef, StructField, StructType, schema_ref,
    };
    use delta_kernel::table_features::TableFeature;
    use delta_kernel::transaction::create_table::create_table;
    use delta_kernel::{KernelError, KernelResult, Snapshot};
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::{
        PlanExecutor, engine::arrow_data::EngineDataArrowExt, engine::sync::plan::SyncPlanExecutor,
    };
    use delta_kernel_ffi::delta_types::{
        FfiColumnNameArray, FfiNullableStringMap, FfiNullableStringMapEntry, FfiStringArray,
        FfiStringMap, FfiStringMapEntry,
    };
    use delta_kernel_ffi::engine_data::{ArrowFFIData, get_engine_data};
    use delta_kernel_ffi::error::FFIKernelError;
    use delta_kernel_ffi::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, allocate_bytes, allocate_str, assert_extern_result_delta_error,
        assert_extern_result_error_contains, assert_extern_result_error_with_message,
        build_snapshot, build_update_table_txn, engine_handle_for_store, error_only_engine_handle,
        install_thread_local_metrics_reporter, ok_or_panic, recover_bytes, recover_error,
        recover_string,
    };
    use delta_kernel_ffi::tests::get_default_engine;
    use itertools::Itertools;
    use rstest::rstest;
    use serde_json::{Deserializer, json};
    use tempfile::tempdir;
    use test_utils::delta_kernel_default_engine::DefaultEngine;
    use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
    use test_utils::{CapturingReporter, set_json_value, setup_test_tables, test_read};
    use write_context::{
        FfiRowTrackingMetadataColumns, SharedWriteContext,
        create_table_txn_get_partitioned_write_context,
        create_table_txn_get_unpartitioned_write_context, free_write_context,
        get_logical_to_physical, get_physical_write_schema, get_write_dir, get_write_path,
        get_write_schema, resolve_file_path, update_table_txn_get_partitioned_write_context,
        update_table_txn_get_unpartitioned_write_context, visit_partition_values,
        write_context_builder_build, write_context_builder_with_partition_values,
        write_context_builder_with_physical_partition_values,
    };

    use super::*;
    use crate::engine_funcs::{free_expression_evaluator, new_expression_evaluator};
    use crate::expressions::free_kernel_expression;
    #[cfg(feature = "declarative-plans")]
    use crate::plans::{executor::SharedPlanExecutor, free_plan_executor};
    #[cfg(feature = "geo-type-in-dev")]
    use crate::schema_visitor::visit_field_geometry;
    use crate::schema_visitor::{
        visit_field_boolean, visit_field_integer, visit_field_long, visit_field_map,
        visit_field_string, visit_field_struct,
    };
    use crate::{
        KernelStringSlice, NullableCvoid, OptionalValue, Url, free_engine, free_schema,
        free_snapshot, kernel_bytes_slice, kernel_string_slice, logical_schema, version,
    };

    const ZERO_UUID: &str = "00000000-0000-0000-0000-000000000000";

    struct IoErrorCommitter;

    impl Committer for IoErrorCommitter {
        fn commit(
            &self,
            _engine: &dyn delta_kernel::Engine,
            _actions: Box<dyn delta_kernel::KernelResultIterator<FilteredEngineData> + '_>,
            _commit_metadata: delta_kernel::committer::CommitMetadata,
        ) -> KernelResult<delta_kernel::committer::CommitResponse> {
            Err(delta_kernel::KernelError::IOError(std::io::Error::other(
                "simulated IO error",
            )))
        }

        fn is_catalog_committer(&self) -> bool {
            false
        }

        fn publish(
            &self,
            _engine: &dyn delta_kernel::Engine,
            _publish_metadata: delta_kernel::committer::PublishMetadata,
        ) -> KernelResult<()> {
            Ok(())
        }
    }

    struct DropTrackingCommitter(Arc<AtomicUsize>);

    impl Drop for DropTrackingCommitter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Committer for DropTrackingCommitter {
        fn commit(
            &self,
            _engine: &dyn delta_kernel::Engine,
            _actions: Box<dyn delta_kernel::KernelResultIterator<FilteredEngineData> + '_>,
            _commit_metadata: delta_kernel::committer::CommitMetadata,
        ) -> KernelResult<delta_kernel::committer::CommitResponse> {
            Err(delta_kernel::KernelError::generic(
                "drop-tracking committer must not be called",
            ))
        }

        fn is_catalog_committer(&self) -> bool {
            false
        }

        fn publish(
            &self,
            _engine: &dyn delta_kernel::Engine,
            _publish_metadata: delta_kernel::committer::PublishMetadata,
        ) -> KernelResult<()> {
            Ok(())
        }
    }

    type LocalTestTables = Vec<(
        Url,
        DefaultEngine<TokioBackgroundExecutor>,
        Arc<DynObjectStore>,
        &'static str,
    )>;

    /// Create v1.1 and v3.7 test tables on the local filesystem under a fresh temp directory.
    ///
    /// Keep the returned [`tempfile::TempDir`] alive for the duration of the test.
    async fn setup_local_test_tables(
        schema: SchemaRef,
        partition_columns: &[&str],
        table_base_name: &str,
    ) -> KernelResult<(tempfile::TempDir, LocalTestTables)> {
        let tmp_test_dir = tempdir()?;
        let tmp_dir_url = Url::from_directory_path(tmp_test_dir.path()).unwrap();
        let tables = setup_test_tables(
            schema,
            partition_columns,
            Some(&tmp_dir_url),
            table_base_name,
        )
        .await?;
        Ok((tmp_test_dir, tables))
    }

    /// Reads the committed version from a [`Handle<ExclusiveCommittedTransaction>`] and
    /// frees the handle.
    ///
    /// Useful for tests that only need to assert on the version. Tests that also need
    /// the post-commit snapshot should call the accessors directly.
    ///
    /// # Safety
    ///
    /// Caller must supply a valid committed transaction that has not been freed.
    unsafe fn version_and_free(committed: Handle<ExclusiveCommittedTransaction>) -> u64 {
        let version = unsafe { committed_transaction_version(&committed) };
        unsafe { free_committed_transaction(committed) };
        version
    }

    fn check_txn_id_exists(commit_info: &serde_json::Value) {
        commit_info["txnId"]
            .as_str()
            .expect("txnId should be present in commitInfo");
    }

    fn create_arrow_ffi_from_json(
        schema: ArrowSchema,
        json_string: &str,
    ) -> KernelResult<ArrowFFIData> {
        let cursor = std::io::Cursor::new(json_string.as_bytes());
        let mut reader = ReaderBuilder::new(schema.into()).build(cursor).unwrap();
        let batch = reader.next().unwrap().unwrap();

        let batch_struct_array: StructArray = batch.into();
        let array_data = batch_struct_array.into_data();
        let (out_array, out_schema) = to_ffi(&array_data)?;

        Ok(ArrowFFIData {
            array: out_array,
            schema: out_schema,
        })
    }

    fn commit_info_engine_data(value: &str) -> Handle<ExclusiveEngineData> {
        let schema = Arc::new(ArrowSchema::new(vec![
            delta_kernel::arrow::datatypes::Field::new(
                "connectorField",
                delta_kernel::arrow::datatypes::DataType::Utf8,
                true,
            ),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![Some(value)]))])
                .unwrap();
        let data: Box<dyn delta_kernel::EngineData> = Box::new(ArrowEngineData::new(batch));
        data.into()
    }

    fn ffi_str(value: &str) -> KernelStringSlice {
        unsafe { KernelStringSlice::new_unsafe(value) }
    }

    fn update_transaction_builder(
        path: &str,
        engine: &Handle<SharedExternEngine>,
        data_change: bool,
        engine_info: &str,
        operation: KernelUpdateTableOperation,
    ) -> Handle<ExclusiveUpdateTableTransactionBuilder> {
        let snapshot = unsafe { build_snapshot(ffi_str(path), engine.shallow_copy()) };
        let builder = ok_or_panic(unsafe {
            new_update_table_txn_builder(
                snapshot.shallow_copy(),
                operation,
                ffi_str(engine_info),
                data_change,
                engine.shallow_copy(),
            )
        });
        unsafe { free_snapshot(snapshot) };
        builder
    }

    unsafe fn build_update_transaction(
        path: &str,
        engine: &Handle<SharedExternEngine>,
        data_change: bool,
        engine_info: &str,
        operation: KernelUpdateTableOperation,
    ) -> Handle<ExclusiveUpdateTableTransaction> {
        let builder = update_transaction_builder(path, engine, data_change, engine_info, operation);
        unsafe {
            ok_or_panic(update_table_txn_builder_build(
                builder,
                engine.shallow_copy(),
            ))
        }
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
        engine: &Handle<SharedExternEngine>,
        executor: Arc<dyn PlanExecutor>,
    ) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {
        let store = Arc::downgrade(&executor);
        let executor: Handle<SharedPlanExecutor> = executor.into();
        // SAFETY: both borrowed handles stay live until commit returns, even on error.
        let result = unsafe {
            let result = declarative_update_table_txn_commit(
                txn,
                engine.shallow_copy(),
                executor.shallow_copy(),
            );
            free_plan_executor(executor);
            result
        };
        assert!(store.upgrade().is_none(), "commit kept the executor alive");
        result
    }

    #[cfg(feature = "declarative-plans")]
    fn declarative_update(
        path: &str,
        engine: &Handle<SharedExternEngine>,
    ) -> Handle<ExclusiveDeclarativeUpdateTableTransaction> {
        let builder = update_transaction_builder(
            path,
            engine,
            /* data_change */ true,
            "test",
            KernelUpdateTableOperation::Write,
        );
        unsafe {
            ok_or_panic(update_table_txn_builder_build_declarative(
                builder,
                engine.shallow_copy(),
            ))
        }
    }

    #[cfg(feature = "declarative-plans")]
    fn add_relation_schema(
        txn: &Handle<ExclusiveDeclarativeUpdateTableTransaction>,
        engine: &Handle<SharedExternEngine>,
    ) -> SchemaRef {
        // SAFETY: the accessor borrows both handles and transfers ownership of the schema.
        let stats = unsafe {
            ok_or_panic(declarative_update_table_txn_stats_schema_with_collations(
                txn,
                FfiStringArray::empty(),
                engine.shallow_copy(),
            ))
            .into_inner()
        };
        schema_ref! {
            not_null "path": STRING,
            not_null "partitionValues": { STRING => nullable STRING },
            not_null "size": LONG,
            not_null "modificationTime": LONG,
            nullable "stats": (stats),
        }
    }

    #[cfg(feature = "declarative-plans")]
    fn stage_adds(
        txn: &mut Handle<ExclusiveDeclarativeUpdateTableTransaction>,
        relation_id: KernelStringSlice,
        schema: &StructType,
        engine: &Handle<SharedExternEngine>,
    ) -> ExternResult<bool> {
        let fields = schema.fields().cloned().collect_vec();
        let schema = EngineSchema {
            schema: std::ptr::from_ref(&fields).cast_mut().cast(),
            visitor: visit_test_schema,
        };
        // SAFETY: both handles and the schema stay live for the synchronous staging call.
        unsafe {
            declarative_update_table_txn_stage_file_additions_ref(
                txn.shallow_copy(),
                relation_id,
                &schema,
                engine.shallow_copy(),
            )
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::without_row_tracking(None, None)]
    #[case::explicit_mark(Some(7), None)]
    #[case::below_assigned_row_ids(Some(5), Some("cannot be less than the calculated value 6"))]
    #[tokio::test]
    async fn declarative_update_commits_staged_file_relations(
        #[case] high_water_mark: Option<i64>,
        #[case] expected_error: Option<&str>,
        #[values(1, 2)] files_per_relation: usize,
    ) -> KernelResult<()> {
        // GIVEN: two files with seven rows. With row tracking, they receive IDs 0 through 6.
        let feature = high_water_mark.map(|_| "rowTracking");
        let (url, store) = create_domain_metadata_table("relation_append", feature).await?;
        let engine = engine_handle_for_store(store.clone());
        let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let mut txn = declarative_update(url.as_str(), &engine);
        let schema = add_relation_schema(&txn, &engine);
        let files = [
            ("first.parquet", 123, 1000, Some(3)),
            ("second.parquet", 456, 2000, Some(4)),
        ];

        // WHEN: stage both files in one or two relations, optionally set a mark and commit.
        for chunk in files.chunks(files_per_relation) {
            let batch = test_utils::create_add_files_metadata(&schema, chunk.to_vec())?
                .try_into_record_batch()?;
            let relation = executor.create_ref("files", schema.clone(), batch)?;
            assert!(ok_or_panic(stage_adds(
                &mut txn,
                ffi_str(relation.id()),
                relation.schema(),
                &engine,
            )));
        }
        let result = unsafe {
            if let Some(mark) = high_water_mark {
                txn = ok_or_panic(
                    declarative_update_table_txn_with_row_tracking_high_water_mark(
                        txn,
                        mark,
                        engine.shallow_copy(),
                    ),
                );
            }
            commit_declarative(txn, &engine, executor)
        };
        unsafe { free_engine(engine) };

        // THEN: reject a low mark or publish the supplied mark and both files.
        if let Some(reason) = expected_error {
            assert_extern_result_error_contains(result, FFIKernelError::GenericError, reason);
            return Ok(());
        }
        assert_eq!(unsafe { version_and_free(ok_or_panic(result)) }, 1);
        let rows = read_commit_actions(&*store, &url, 1).await;
        assert!(rows[0].get("commitInfo").is_some());
        if let Some(mark) = high_water_mark {
            let domain = commit_action(&rows, "domainMetadata");
            assert_eq!(domain["domain"], "delta.rowTracking");
            let config: serde_json::Value =
                serde_json::from_str(domain["configuration"].as_str().unwrap())?;
            assert_eq!(config["rowIdHighWaterMark"], mark);
        }

        let mut adds = rows.iter().filter_map(|row| row.get("add")).collect_vec();
        adds.sort_by_key(|add| add["path"].as_str().unwrap());
        assert_eq!(adds.len(), files.len());
        let mut row_ids = Vec::new();
        for (add, (file, size, _, records)) in adds.iter().zip(files) {
            assert_eq!(add["path"], file);
            assert_eq!(add["size"], size);
            assert_eq!(add["dataChange"], true);
            let stats: serde_json::Value = serde_json::from_str(add["stats"].as_str().unwrap())?;
            assert_eq!(stats["numRecords"], records.unwrap());
            if high_water_mark.is_some() {
                assert_eq!(add["defaultRowCommitVersion"], 1);
                let start = add["baseRowId"].as_i64().unwrap();
                row_ids.extend(start..start + stats["numRecords"].as_i64().unwrap());
            } else {
                assert!(add["baseRowId"].is_null());
                assert!(add["defaultRowCommitVersion"].is_null());
            }
        }
        if high_water_mark.is_some() {
            row_ids.sort_unstable();
            assert_eq!(row_ids, (0..7).collect_vec());
        }
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    fn stage_file(
        url: &Url,
        engine: &Handle<SharedExternEngine>,
        executor: &SyncPlanExecutor,
        path: &str,
    ) -> KernelResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
        let mut txn = declarative_update(url.as_str(), engine);
        let schema = add_relation_schema(&txn, engine);
        let batch = test_utils::create_add_files_metadata(&schema, vec![(path, 1, 1, Some(1))])?
            .try_into_record_batch()?;
        let relation = executor.create_ref(path, schema, batch)?;
        assert!(ok_or_panic(stage_adds(
            &mut txn,
            ffi_str(relation.id()),
            relation.schema(),
            engine,
        )));
        Ok(txn)
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn declarative_update_commit_conflict_preserves_winning_actions() -> KernelResult<()> {
        // GIVEN: two transactions stage different files against the version 0 snapshot.
        let (url, store, engine) =
            setup_domain_metadata_table("declarative_conflict", false).await?;
        let first = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let second = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let winner = stage_file(&url, &engine, &first, "winner.parquet")?;
        let loser = stage_file(&url, &engine, &second, "loser.parquet")?;

        // WHEN: the first transaction publishes version 1 and the second tries the same version.
        let committed = ok_or_panic(commit_declarative(winner, &engine, first));
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let published = read_commit_actions(&*store, &url, 1).await;
        let conflict = commit_declarative(loser, &engine, second);
        unsafe { free_engine(engine) };

        // THEN: the FFI reports the conflicting version and leaves the winning commit intact.
        assert_extern_result_error_contains(
            conflict,
            FFIKernelError::GenericError,
            "commit conflict at version 1",
        );
        assert_eq!(commit_action(&published, "add")["path"], "winner.parquet");
        assert_eq!(read_commit_actions(&*store, &url, 1).await, published);
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::tags(true, false, false)]
    #[case::provider(false, true, true)]
    #[case::both(true, true, true)]
    #[case::provider_without_feature(false, true, false)]
    #[tokio::test]
    async fn declarative_update_optional_add_columns(
        #[case] tags: bool,
        #[case] provider: bool,
        #[case] clustered: bool,
    ) -> KernelResult<()> {
        // GIVEN: a retained relation with optional values on just the first file.
        let (url, store) =
            create_domain_metadata_table("optional_adds", clustered.then_some("clustering"))
                .await?;
        let engine = engine_handle_for_store(store.clone());
        let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let builder = update_transaction_builder(
            url.as_str(),
            &engine,
            /* data_change */ false,
            "test",
            KernelUpdateTableOperation::Optimize,
        );
        let mut txn = ok_or_panic(unsafe {
            update_table_txn_builder_build_declarative(builder, engine.shallow_copy())
        });
        let base = add_relation_schema(&txn, &engine);
        let optional = schema_ref! {
            nullable "tags": { STRING => nullable STRING },
            nullable "clusteringProvider": STRING,
        };
        let schema = schema_ref! {
            ..(base.fields().cloned()),
            ..(optional.fields()
                .filter(|field| if field.name() == "tags" { tags } else { provider })
                .cloned()),
        };
        let mut first = json!({
            "path": "first.parquet", "size": 1, "modificationTime": 2, "partitionValues": {},
            "stats": {
                "numRecords": 1, "nullCount": {"id": 0},
                "minValues": {"id": 1}, "maxValues": {"id": 1},
            },
        });
        let mut second = first.clone();
        second["path"] = json!("second.parquet");
        if tags {
            first["tags"] = json!({"source": "test"});
        }
        if provider {
            first["clusteringProvider"] = json!("custom");
        }
        let arrow: ArrowSchema = schema.as_ref().try_into_arrow()?;
        let mut decoder = ReaderBuilder::new(Arc::new(arrow)).build_decoder()?;
        decoder.serialize(&[&first, &second])?;
        let relation = executor.create_ref("files", schema, decoder.flush()?.unwrap())?;

        // WHEN: the connector supplies the actual schema to the staging export.
        assert!(ok_or_panic(stage_adds(
            &mut txn,
            ffi_str(relation.id()),
            relation.schema(),
            &engine,
        )));
        let result = commit_declarative(txn, &engine, executor);
        unsafe { free_engine(engine) };

        // THEN: commit enforces the writer feature and preserves each file's optional values.
        if provider && !clustered {
            assert_extern_result_error_contains(
                result,
                FFIKernelError::InvalidTransactionStateError,
                "sets clusteringProvider",
            );
            return Ok(());
        }
        assert_eq!(unsafe { version_and_free(ok_or_panic(result)) }, 1);
        let rows = read_commit_actions(&*store, &url, 1).await;
        for expected in [first, second] {
            let add = rows
                .iter()
                .filter_map(|row| row.get("add"))
                .find(|add| add["path"] == expected["path"])
                .unwrap();
            assert_eq!(add["tags"], expected["tags"]);
            assert_eq!(add["clusteringProvider"], expected["clusteringProvider"]);
        }
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    fn metadata_builder(
        url: &Url,
        engine: &Handle<SharedExternEngine>,
        domain: &str,
    ) -> Handle<ExclusiveUpdateTableTransactionBuilder> {
        let builder = update_transaction_builder(
            url.as_str(),
            engine,
            /* data_change */ false,
            "test",
            KernelUpdateTableOperation::Write,
        );
        unsafe {
            let builder = ok_or_panic(
                transaction_id::update_table_txn_builder_with_transaction_id(
                    builder,
                    ffi_str("app"),
                    7,
                    engine.shallow_copy(),
                ),
            );
            ok_or_panic(update_table_txn_builder_with_domain_metadata(
                builder,
                ffi_str(domain),
                ffi_str("{}"),
                engine.shallow_copy(),
            ))
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::supported(false)]
    #[case::engine_commit_info(true)]
    #[tokio::test]
    async fn declarative_update_shared_metadata(
        #[case] engine_commit_info: bool,
    ) -> KernelResult<()> {
        // GIVEN: an in-memory table with domain metadata enabled.
        let (url, store) =
            create_domain_metadata_table("shared_metadata", /* extra_feature */ None).await?;
        let engine = engine_handle_for_store(store.clone());
        let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let domain = "testDomain";
        let metrics = [FfiNullableStringMapEntry {
            key: ffi_str("files"),
            value: OptionalValue::Some(ffi_str("0")),
        }];

        // WHEN: an empty commit combines builder metadata and late-bound metrics.
        let builder = metadata_builder(&url, &engine, domain);
        unsafe {
            let builder = if engine_commit_info {
                let fields = vec![StructField::nullable("connectorField", DataType::STRING)];
                let schema = EngineSchema {
                    schema: std::ptr::from_ref(&fields).cast_mut().cast(),
                    visitor: visit_test_schema,
                };
                ok_or_panic(update_table_txn_builder_with_commit_info(
                    builder,
                    commit_info_engine_data("test"),
                    &schema,
                    engine.shallow_copy(),
                ))
            } else {
                builder
            };
            let txn = ok_or_panic(update_table_txn_builder_build_declarative(
                builder,
                engine.shallow_copy(),
            ));
            let txn = ok_or_panic(declarative_update_table_txn_with_operation_metrics(
                txn,
                &FfiNullableStringMap::new_unsafe(&metrics),
                engine.shallow_copy(),
            ));
            let result = commit_declarative(txn, &engine, executor);
            free_engine(engine);

            // THEN: commit rejects imperative-only input supplied through the shared builder.
            if engine_commit_info {
                assert_extern_result_error_contains(
                    result,
                    FFIKernelError::UnsupportedError,
                    "EngineData commit info",
                );
                return Ok(());
            }
            assert_eq!(version_and_free(ok_or_panic(result)), 1);
        }

        let rows = read_commit_actions(&*store, &url, 1).await;
        let id = commit_action(&rows, "txn");
        assert_eq!(id["appId"], "app");
        assert_eq!(id["version"], 7);
        let info = commit_action(&rows, "commitInfo");
        assert_eq!(info["operationMetrics"]["files"], "0");
        let added = commit_action(&rows, "domainMetadata");
        assert_eq!(added["domain"], domain);
        assert_eq!(added["removed"], false);

        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn declarative_update_sets_metadata_after_staging_and_removes_it() -> KernelResult<()> {
        // GIVEN: the connector learns the application version and configuration after writing.
        let (url, store, engine) = setup_domain_metadata_table("late_metadata", false).await?;
        let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let txn = stage_file(&url, &engine, &executor, "part.parquet")?;
        let domain = "testDomain";
        let config = r#"{"files":1}"#;

        // WHEN: set both actions on the built transaction and remove the domain in the next one.
        unsafe {
            let txn = ok_or_panic(declarative_update_table_txn_with_transaction_id(
                txn,
                ffi_str("writer"),
                42,
                engine.shallow_copy(),
            ));
            let txn = ok_or_panic(declarative_update_table_txn_with_domain_metadata(
                txn,
                ffi_str(domain),
                ffi_str(config),
                engine.shallow_copy(),
            ));
            let committed = ok_or_panic(commit_declarative(txn, &engine, executor));
            assert_eq!(version_and_free(committed), 1);

            let txn = ok_or_panic(declarative_update_table_txn_with_domain_metadata_removed(
                declarative_update(url.as_str(), &engine),
                ffi_str(domain),
                engine.shallow_copy(),
            ));
            let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
            let committed = ok_or_panic(commit_declarative(txn, &engine, executor));
            assert_eq!(version_and_free(committed), 2);
            free_engine(engine);
        }

        // THEN: the staged file survives both setters and the tombstone retains the configuration.
        let first = read_commit_actions(&*store, &url, 1).await;
        assert_eq!(commit_action(&first, "add")["path"], "part.parquet");
        let id = commit_action(&first, "txn");
        assert_eq!(id["appId"], "writer");
        assert_eq!(id["version"], 42);
        let second = read_commit_actions(&*store, &url, 2).await;
        for (rows, removed) in [(&first, false), (&second, true)] {
            let action = commit_action(rows, "domainMetadata");
            assert_eq!(action["domain"], domain);
            assert_eq!(action["configuration"], config);
            assert_eq!(action["removed"], removed);
        }
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::duplicate_app_id(true, "app_id app already exists in transaction")]
    #[case::set_and_remove_domain(false, "Metadata for domain dup already specified")]
    #[tokio::test]
    async fn declarative_update_rejects_duplicate_metadata_across_build(
        #[case] duplicate_app_id: bool,
        #[case] expected: &str,
    ) -> KernelResult<()> {
        // GIVEN: the builder already has an application ID and a user domain.
        let (url, store, engine) = setup_domain_metadata_table("duplicate_metadata", false).await?;
        let builder = metadata_builder(&url, &engine, "dup");
        let txn = unsafe {
            let txn = ok_or_panic(update_table_txn_builder_build_declarative(
                builder,
                engine.shallow_copy(),
            ));

            // WHEN: the connector supplies a conflicting action after build.
            if duplicate_app_id {
                ok_or_panic(declarative_update_table_txn_with_transaction_id(
                    txn,
                    ffi_str("app"),
                    2,
                    engine.shallow_copy(),
                ))
            } else {
                ok_or_panic(declarative_update_table_txn_with_domain_metadata_removed(
                    txn,
                    ffi_str("dup"),
                    engine.shallow_copy(),
                ))
            }
        };
        let result = commit_declarative(txn, &engine, Arc::new(SyncPlanExecutor::new(Some(store))));
        unsafe { free_engine(engine) };

        // THEN: Kernel checks the combined actions at commit.
        assert_extern_result_error_contains(result, FFIKernelError::GenericError, expected);
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn concurrent_commits_release_retained_relations_independently() -> KernelResult<()> {
        use std::sync::mpsc;

        use delta_kernel::plans::{Plan, RelationRef};
        use delta_kernel::{Operation, PlanResult};

        struct CommitExecutor {
            inner: SyncPlanExecutor,
            before_actions: Box<dyn Fn() -> KernelResult<()> + Send + Sync>,
        }

        impl PlanExecutor for CommitExecutor {
            fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
                self.inner.execute_op(op)
            }

            fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
                if name == "commit_actions" {
                    (self.before_actions)()?;
                }
                self.inner.execute_and_retain(name, plan)
            }
        }

        // GIVEN: two commits share the engine but retain their actions in separate stores.
        let (url, store, engine) = setup_domain_metadata_table("concurrent_commits", false).await?;
        let (ready, paused) = mpsc::channel();
        let first = Arc::new(CommitExecutor {
            inner: SyncPlanExecutor::new(Some(store.clone())),
            before_actions: Box::new(move || {
                let (resume, wait) = mpsc::channel();
                ready.send(resume).unwrap();
                wait.recv().unwrap();
                Ok(())
            }),
        });
        let second = Arc::new(CommitExecutor {
            inner: SyncPlanExecutor::new(Some(store.clone())),
            before_actions: Box::new(|| Err(KernelError::generic("failed to retain actions"))),
        });
        let winner = stage_file(&url, &engine, &first.inner, "winner.parquet")?;
        let loser = stage_file(&url, &engine, &second.inner, "loser.parquet")?;

        // WHEN: the first commit has retained commitInfo, fail the second and free its executor.
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let result = commit_declarative(winner, &engine, first);
                unsafe { version_and_free(ok_or_panic(result)) }
            });
            let resume = paused.recv().unwrap();
            let failure = commit_declarative(loser, &engine, second);
            assert_extern_result_error_contains(
                failure,
                FFIKernelError::GenericError,
                "failed to retain actions",
            );
            resume.send(()).unwrap();

            // THEN: the first executor still resolves its own retained relations for publication.
            assert_eq!(worker.join().unwrap(), 1);
        });
        unsafe { free_engine(engine) };
        let published = read_commit_actions(&*store, &url, 1).await;
        assert!(published[0].get("commitInfo").is_some());
        assert_eq!(commit_action(&published, "add")["path"], "winner.parquet");
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[test]
    fn declarative_write_schemas_include_new_physical_column() {
        // GIVEN: a mapped table whose original snapshot has only id and name.
        let (store, _, url) = test_utils::engine_store_setup("mapped_update", None);
        let (engine, create, context) = cm_table_write_context(&store, &url, Some("name"));
        unsafe {
            free_write_context(context);
            let result = create_table_txn_commit(create, engine.shallow_copy());
            assert_eq!(version_and_free(ok_or_panic(result)), 0);
        }
        let builder = update_transaction_builder(
            url.as_str(),
            &engine,
            true,
            "test",
            KernelUpdateTableOperation::Write,
        );
        let fields = vec![StructField::nullable("added", DataType::LONG)];
        let field = EngineSchema {
            schema: std::ptr::from_ref(&fields).cast_mut().cast(),
            visitor: visit_test_schema,
        };

        // WHEN: Kernel generates a physical name at build, use its statistics schema for staging.
        unsafe {
            let builder = ok_or_panic(update_table_txn_builder_add_column(
                builder,
                &field,
                engine.shallow_copy(),
            ));
            let mut txn = ok_or_panic(update_table_txn_builder_build_declarative(
                builder,
                engine.shallow_copy(),
            ));
            let state = ok_or_panic(declarative_update_table_txn_write_state(
                txn.shallow_copy(),
                engine.shallow_copy(),
            ));
            let schema = add_relation_schema(&txn, &engine);
            assert!(ok_or_panic(stage_adds(
                &mut txn,
                ffi_str("files"),
                &schema,
                &engine
            )));
            free_declarative_update_table_txn(txn);

            // THEN: the independent write state and staged statistics use the same generated name.
            let builder = write_context::write_context_builder(state.shallow_copy());
            write_context::free_write_state(state);
            let context = ok_or_panic(write_context_builder_build(builder, engine.shallow_copy()));
            let physical = get_physical_write_schema(context.shallow_copy()).into_inner();
            free_write_context(context);
            free_engine(engine);
            let added = physical.field_at_index(2).unwrap().name();
            assert!(added.starts_with("col-"));
            let path = [
                "stats".to_string(),
                "minValues".to_string(),
                added.to_string(),
            ];
            assert_eq!(schema.field_at_path(&path).data_type(), &DataType::LONG);
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn declarative_update_rejects_invalid_relations_at_staging() -> KernelResult<()> {
        // GIVEN: a single transaction for all staging attempts.
        let (url, _, engine) = setup_domain_metadata_table("invalid_relation", false).await?;
        let mut txn = declarative_update(url.as_str(), &engine);
        let base = add_relation_schema(&txn, &engine);

        // WHEN: the connector supplies an invalid ID, a missing schema or malformed tags.
        // THEN: each staging call rejects the input before commit.
        let empty_id = KernelStringSlice {
            ptr: std::ptr::null(),
            len: 0,
        };
        assert_extern_result_error_contains(
            stage_adds(&mut txn, empty_id, &base, &engine),
            FFIKernelError::MissingDataError,
            "file additions relation ID",
        );
        assert_extern_result_error_contains(
            unsafe {
                declarative_update_table_txn_stage_file_additions_ref(
                    txn.shallow_copy(),
                    ffi_str("files"),
                    std::ptr::null(),
                    engine.shallow_copy(),
                )
            },
            FFIKernelError::MissingDataError,
            "file additions schema",
        );
        let invalid = schema_ref! { ..(base.fields().cloned()), nullable "tags": STRING };
        assert_extern_result_error_contains(
            stage_adds(&mut txn, ffi_str("files"), &invalid, &engine),
            FFIKernelError::SchemaError,
            "Unexpected staged schema",
        );

        unsafe {
            free_declarative_update_table_txn(txn);
            free_engine(engine);
        }
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn declarative_update_retries_staging_after_schema_error() -> KernelResult<()> {
        // GIVEN: the first file is staged without tags.
        let (url, store, engine) = setup_domain_metadata_table("retry_staging", false).await?;
        let executor = Arc::new(SyncPlanExecutor::new(Some(store.clone())));
        let mut txn = stage_file(&url, &engine, &executor, "first.parquet")?;
        let base = add_relation_schema(&txn, &engine);
        let batch =
            test_utils::create_add_files_metadata(&base, vec![("second.parquet", 1, 1, Some(1))])?
                .try_into_record_batch()?;
        let second = executor.create_ref("__kernel_files", base.clone(), batch)?;
        let tagged = schema_ref! {
            ..(base.fields().cloned()),
            nullable "tags": { STRING => nullable STRING },
        };

        // WHEN: the second schema incorrectly includes tags, correct it and retry in place.
        assert_extern_result_error_contains(
            stage_adds(&mut txn, ffi_str(second.id()), &tagged, &engine),
            FFIKernelError::SchemaError,
            "all staged adds must have the same",
        );
        assert!(ok_or_panic(stage_adds(
            &mut txn,
            ffi_str(second.id()),
            second.schema(),
            &engine,
        )));
        let committed = ok_or_panic(commit_declarative(txn, &engine, executor));
        unsafe { free_engine(engine) };

        // THEN: the same transaction publishes each file exactly once.
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let rows = read_commit_actions(&*store, &url, 1).await;
        let paths = rows
            .iter()
            .filter_map(|row| row["add"]["path"].as_str())
            .sorted()
            .collect_vec();
        assert_eq!(paths, ["first.parquet", "second.parquet"]);
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[tokio::test]
    async fn declarative_update_rejects_invalid_setters() -> KernelResult<()> {
        // GIVEN: one transaction per failing setter.
        let (url, store) =
            create_domain_metadata_table("invalid_setters", Some("rowTracking")).await?;
        let engine = engine_handle_for_store(store);
        let build = || declarative_update(url.as_str(), &engine);

        // WHEN: metrics are missing or a second mark would replace an explicit value.
        let missing_metrics = unsafe {
            declarative_update_table_txn_with_operation_metrics(
                build(),
                std::ptr::null(),
                engine.shallow_copy(),
            )
        };
        let set_mark = |txn, mark| unsafe {
            declarative_update_table_txn_with_row_tracking_high_water_mark(
                txn,
                mark,
                engine.shallow_copy(),
            )
        };
        let txn = ok_or_panic(set_mark(build(), 5));
        let duplicate_mark = set_mark(txn, 6);
        unsafe { free_engine(engine) };

        // THEN: distinguish missing input from conflicting configuration.
        assert_extern_result_error_contains(
            missing_metrics,
            FFIKernelError::MissingDataError,
            "operation metrics",
        );
        assert_extern_result_error_contains(
            duplicate_mark,
            FFIKernelError::GenericError,
            "high-water mark already specified",
        );
        Ok(())
    }

    fn create_file_metadata(
        path: &str,
        file_size_bytes: u64,
        num_rows: i64,
        metadata_schema: ArrowSchema,
    ) -> KernelResult<ArrowFFIData> {
        let current_time: i64 = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let file_metadata = format!(
            r#"{{"path":"{path}", "partitionValues": {{}}, "size": {file_size_bytes}, "modificationTime": {current_time}, "stats": {{"numRecords": {num_rows}}}}}"#,
        );

        create_arrow_ffi_from_json(metadata_schema, file_metadata.as_str())
    }

    fn write_parquet_file(
        delta_path: &str,
        file_path: &str,
        batch: &RecordBatch,
        metadata_schema: ArrowSchema,
    ) -> KernelResult<ArrowFFIData> {
        // WriterProperties can be used to set Parquet file options
        let props = WriterProperties::builder().build();

        let full_path = format!("{delta_path}{file_path}");
        let file = std::fs::File::create(&full_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();

        writer.write(batch).expect("Writing batch");

        // writer must be closed to write footer
        let res = writer.close().unwrap();
        let file_size_bytes = std::fs::metadata(&full_path)?.len();
        let num_rows = res.file_metadata().num_rows();
        create_file_metadata(file_path, file_size_bytes, num_rows, metadata_schema)
    }

    /// Write `batch` as parquet into `store` at `file_path` and return its Add-action metadata.
    ///
    /// The store-based counterpart to [`write_parquet_file`], for tests that must avoid
    /// `std::fs` so they can run under Miri.
    async fn put_parquet_file(
        store: &Arc<DynObjectStore>,
        table_url: &Url,
        file_path: &str,
        batch: &RecordBatch,
        metadata_schema: ArrowSchema,
    ) -> KernelResult<ArrowFFIData> {
        let mut buf = Vec::new();
        let props = WriterProperties::builder().build();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
        writer.write(batch)?;
        let res = writer.close()?;

        let file_size_bytes = buf.len() as u64;
        let url = table_url.join(file_path)?;
        let path = Path::from_url_path(url.path())?;
        store.put(&path, buf.into()).await?;

        create_file_metadata(
            file_path,
            file_size_bytes,
            res.file_metadata().num_rows(),
            metadata_schema,
        )
    }

    #[tokio::test]
    // Keeps local storage: `canonicalize` on the FFI-returned write path has no in-memory
    // equivalent.
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior. Put it in a test that
    // runs under Miri.
    #[cfg_attr(
        miri,
        ignore = "local-filesystem commit calls `linkat`, unsupported under Miri"
    )]
    async fn test_basic_append() -> KernelResult<(), Box<dyn std::error::Error>> {
        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "string": STRING,
        };

        // TODO: test with partitions
        let (_tmp_test_dir, tables) = setup_local_test_tables(schema, &[], "test_table").await?;
        for (table_url, _engine, store, _table_name) in tables {
            let table_path = table_url.to_file_path().unwrap();
            let table_path_str = table_path.to_str().unwrap();
            let engine = get_default_engine(table_path_str);

            let txn = unsafe {
                build_update_transaction(
                    table_path_str,
                    &engine,
                    false,
                    "default_engine",
                    KernelUpdateTableOperation::Write,
                )
            };

            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_unpartitioned_write_context(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                )
            });

            // Ensure we get the correct schema
            let write_schema = unsafe { get_write_schema(write_context.shallow_copy()) };
            let write_schema_ref = unsafe { write_schema.as_ref() };
            assert_eq!(write_schema_ref.num_fields(), 2);
            assert_eq!(write_schema_ref.field_at_index(0).unwrap().name, "number");
            assert_eq!(
                write_schema_ref.field_at_index(0).unwrap().data_type,
                DataType::INTEGER
            );
            assert_eq!(write_schema_ref.field_at_index(1).unwrap().name, "string");
            assert_eq!(
                write_schema_ref.field_at_index(1).unwrap().data_type,
                DataType::STRING
            );

            // Ensure the ffi returns the correct table path
            let write_path = unsafe { get_write_path(write_context.shallow_copy(), allocate_str) };
            assert!(write_path.is_some());
            let unwrapped_url = recover_string(write_path.unwrap());
            let parsed_unwrapped_url = Url::parse(&unwrapped_url)?;
            assert_eq!(
                std::fs::canonicalize(parsed_unwrapped_url.to_file_path().unwrap())?,
                std::fs::canonicalize(table_url.to_file_path().unwrap())?
            );

            // Create some test data
            let batch = RecordBatch::try_from_iter(vec![
                (
                    "number",
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
                ),
                (
                    "string",
                    Arc::new(StringArray::from(vec![
                        "value-1", "value-2", "value-3", "value-4", "value-5",
                    ])) as ArrayRef,
                ),
            ])
            .unwrap();
            let parquet_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() };
            let file_info = write_parquet_file(
                table_path_str,
                "my_file.parquet",
                &batch,
                parquet_schema.as_ref().try_into_arrow()?,
            )?;

            let file_info_engine_data = ok_or_panic(unsafe {
                get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
            });

            unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };

            let committed =
                ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
            unsafe { free_committed_transaction(committed) };

            // Confirm that our commit is what we expect
            let commit1_url = table_url
                .join("_delta_log/00000000000000000001.json")
                .unwrap();
            let commit1 = store
                .get(&Path::from_url_path(commit1_url.path()).unwrap())
                .await?;
            let mut parsed_commits: Vec<_> = Deserializer::from_slice(&commit1.bytes().await?)
                .into_iter::<serde_json::Value>()
                .try_collect()?;

            check_txn_id_exists(&parsed_commits[0]["commitInfo"]);

            // set timestamps to 0, paths and txn_id to known string values for comparison
            // (otherwise timestamps are non-deterministic, paths and txn_id are random UUIDs)
            set_json_value(&mut parsed_commits[0], "commitInfo.timestamp", json!(0))?;
            set_json_value(&mut parsed_commits[0], "commitInfo.txnId", json!(ZERO_UUID))?;
            set_json_value(&mut parsed_commits[1], "add.modificationTime", json!(0))?;
            set_json_value(&mut parsed_commits[1], "add.size", json!(0))?;

            let expected_commit = vec![
                json!({
                    "commitInfo": {
                        "timestamp": 0,
                        "engineInfo": "default_engine",
                        "operation": "WRITE",
                        "kernelVersion": format!("v{}", env!("CARGO_PKG_VERSION")),
                        "operationParameters": {},
                        "txnId": ZERO_UUID
                    }
                }),
                json!({
                    "add": {
                        "path": "my_file.parquet",
                        "partitionValues": {},
                        "size": 0,
                        "modificationTime": 0,
                        "dataChange": false,
                        "stats": "{\"numRecords\":5}"
                    }
                }),
            ];

            assert_eq!(parsed_commits, expected_commit);

            // Confirm that the data matches what we appended
            let test_batch = ArrowEngineData::from(batch);
            test_read(&test_batch, &table_url, unsafe { engine.as_ref().engine() })?;

            unsafe { free_schema(write_schema) };
            unsafe { free_write_context(write_context) };
            unsafe { free_engine(engine) };
        }

        Ok(())
    }

    /// Callback for [`visit_partition_values`] that collects each entry into a
    /// `Vec<(key, value, is_null)>` passed via the engine context pointer.
    extern "C" fn collect_partition_value(
        engine_context: NullableCvoid,
        key: KernelStringSlice,
        value: KernelStringSlice,
        is_null: bool,
    ) {
        let collected =
            unsafe { &mut *(engine_context.unwrap().as_ptr() as *mut Vec<(String, String, bool)>) };
        let key = unsafe { String::try_from_slice(&key) }.unwrap();
        let value = unsafe { String::try_from_slice(&value) }.unwrap();
        collected.push((key, value, is_null));
    }

    extern "C" fn allocate_column_names(columns: FfiColumnNameArray) -> NullableCvoid {
        let columns = unsafe { columns.try_as_slice() }.unwrap();
        let columns: Vec<Vec<String>> = columns
            .iter()
            .map(|column| {
                let path = unsafe { column.path.try_as_slice() }.unwrap();
                path.iter()
                    .map(|part| unsafe { String::try_from_slice(part) }.unwrap())
                    .collect()
            })
            .collect();
        std::ptr::NonNull::new(Box::into_raw(Box::new(columns)).cast())
    }

    fn recover_column_names(ptr: std::ptr::NonNull<c_void>) -> Vec<Vec<String>> {
        *unsafe { Box::from_raw(ptr.as_ptr().cast()) }
    }

    #[rstest]
    #[case::unpartitioned(false)]
    #[case::partitioned(true)]
    #[tokio::test]
    async fn test_distributed_write_state_outlives_transaction(
        #[case] partitioned: bool,
        #[values(false, true)] roundtrip: bool,
        #[values(false, true)] physical_partition_keys: bool,
    ) -> KernelResult<()> {
        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "part": INTEGER,
        };
        let columns = if partitioned { vec!["part"] } else { vec![] };
        let tables = setup_test_tables(schema, &columns, None, "distributed_write").await?;
        for (table_url, _engine, store, _table_name) in tables {
            let engine = engine_handle_for_store(store);
            let table_url_str = table_url.as_str();
            let txn = ok_or_panic(unsafe {
                build_update_table_txn(kernel_string_slice!(table_url_str), engine.shallow_copy())
            });
            let state = ok_or_panic(unsafe {
                write_context::update_table_txn_write_state(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                )
            });
            unsafe { free_update_table_txn(txn) };
            let state = if roundtrip {
                let encoded = recover_bytes(
                    ok_or_panic(unsafe {
                        write_context::write_state_encode(
                            state.shallow_copy(),
                            allocate_bytes,
                            engine.shallow_copy(),
                        )
                    })
                    .unwrap(),
                );
                unsafe { write_context::free_write_state(state) };
                ok_or_panic(unsafe {
                    write_context::write_state_decode(
                        kernel_bytes_slice!(encoded),
                        engine.shallow_copy(),
                    )
                })
            } else {
                state
            };

            let stats = recover_column_names(
                unsafe {
                    write_context::get_write_state_stats_columns(
                        state.shallow_copy(),
                        allocate_column_names,
                    )
                }
                .unwrap(),
            );
            assert!(stats.contains(&vec!["number".to_string()]));

            let invalid_partitions = partition_value_map_new();
            let unknown = "unknown";
            ok_or_panic(unsafe {
                partition_value_map_insert_int(
                    invalid_partitions.shallow_copy(),
                    kernel_string_slice!(unknown),
                    1,
                    engine.shallow_copy(),
                )
            });
            let builder = unsafe { write_context::write_context_builder(state.shallow_copy()) };
            let builder =
                unsafe { write_context_builder_with_partition_values(builder, invalid_partitions) };
            let invalid_partition_build =
                unsafe { write_context_builder_build(builder, engine.shallow_copy()) };
            assert_extern_result_error_contains(
                invalid_partition_build,
                FFIKernelError::UnknownError,
                if partitioned {
                    "unknown partition column 'unknown'"
                } else {
                    "table is not partitioned; partition values are not allowed"
                },
            );

            if partitioned {
                let builder = unsafe { write_context::write_context_builder(state.shallow_copy()) };
                let builder = unsafe {
                    write_context_builder_with_partition_values(builder, partition_value_map_new())
                };
                let missing_partition_build =
                    unsafe { write_context_builder_build(builder, engine.shallow_copy()) };
                assert_extern_result_error_contains(
                    missing_partition_build,
                    FFIKernelError::UnknownError,
                    "missing partition column 'part'",
                );
            }

            let invalid_utf8 = [0xff];
            let builder = unsafe { write_context::write_context_builder(state.shallow_copy()) };
            let invalid_columns = FfiRowTrackingMetadataColumns {
                row_id_col_name: OptionalValue::Some(KernelStringSlice {
                    ptr: invalid_utf8.as_ptr().cast(),
                    len: invalid_utf8.len(),
                }),
                row_commit_version_col_name: OptionalValue::None,
            };
            let invalid_row_tracking = unsafe {
                write_context::write_context_builder_with_row_tracking_columns(
                    builder,
                    &invalid_columns,
                    engine.shallow_copy(),
                )
            };
            assert_extern_result_error_with_message(
                invalid_row_tracking,
                FFIKernelError::Utf8Error,
                None,
            );

            let mut builder = unsafe { write_context::write_context_builder(state.shallow_copy()) };
            if partitioned {
                let partitions = partition_value_map_new();
                let part_name = "part";
                ok_or_panic(unsafe {
                    partition_value_map_insert_int(
                        partitions.shallow_copy(),
                        kernel_string_slice!(part_name),
                        1,
                        engine.shallow_copy(),
                    )
                });
                builder =
                    unsafe { write_context_builder_with_partition_values(builder, partitions) };
            }
            let row_id_col_name = "row_id";
            let row_commit_version_col_name = "row_commit_version";
            let columns = FfiRowTrackingMetadataColumns {
                row_id_col_name: OptionalValue::Some(kernel_string_slice!(row_id_col_name)),
                row_commit_version_col_name: OptionalValue::Some(kernel_string_slice!(
                    row_commit_version_col_name
                )),
            };
            let builder = ok_or_panic(unsafe {
                write_context::write_context_builder_with_row_tracking_columns(
                    builder,
                    &columns,
                    engine.shallow_copy(),
                )
            });
            let unsupported_row_tracking_build =
                unsafe { write_context_builder_build(builder, engine.shallow_copy()) };
            assert_extern_result_error_with_message(
                unsupported_row_tracking_build,
                FFIKernelError::UnsupportedError,
                None,
            );

            let unused_builder =
                unsafe { write_context::write_context_builder(state.shallow_copy()) };
            unsafe { write_context::free_write_context_builder(unused_builder) };

            let mut builders = Vec::new();
            for value in [42, 43] {
                let mut builder =
                    unsafe { write_context::write_context_builder(state.shallow_copy()) };
                if partitioned {
                    let partitions = partition_value_map_new();
                    let part_name = "part";
                    ok_or_panic(unsafe {
                        partition_value_map_insert_int(
                            partitions.shallow_copy(),
                            kernel_string_slice!(part_name),
                            value,
                            engine.shallow_copy(),
                        )
                    });
                    builder = if physical_partition_keys {
                        unsafe {
                            write_context_builder_with_physical_partition_values(
                                builder, partitions,
                            )
                        }
                    } else {
                        unsafe { write_context_builder_with_partition_values(builder, partitions) }
                    };
                }
                builders.push((value, builder));
            }
            unsafe { write_context::free_write_state(state) };

            let mut contexts = Vec::new();
            for (value, builder) in builders {
                let context = ok_or_panic(unsafe {
                    write_context_builder_build(builder, engine.shallow_copy())
                });
                contexts.push((value, context));
            }
            for (value, context) in contexts {
                let dir = recover_string(
                    unsafe { get_write_dir(context.shallow_copy(), allocate_str) }.unwrap(),
                );
                assert_eq!(dir.ends_with(&format!("part={value}/")), partitioned);
                let mut collected: Vec<(String, String, bool)> = Vec::new();
                unsafe {
                    visit_partition_values(
                        context.shallow_copy(),
                        Some(std::ptr::NonNull::from_mut(&mut collected).cast()),
                        collect_partition_value,
                    );
                }
                assert_eq!(collected.len(), usize::from(partitioned));
                if partitioned {
                    assert_eq!(collected[0], ("part".into(), value.to_string(), false));
                }
                let malformed = b"{}".to_vec();
                let result = unsafe {
                    write_context::write_state_decode(
                        kernel_bytes_slice!(malformed),
                        engine.shallow_copy(),
                    )
                };
                assert_extern_result_error_with_message(
                    result,
                    FFIKernelError::MalformedJsonError,
                    None,
                );
                let snapshot = unsafe {
                    build_snapshot(kernel_string_slice!(table_url_str), engine.shallow_copy())
                };
                let physical = unsafe { crate::snapshot_physical_schema(snapshot.shallow_copy()) };
                assert_eq!(unsafe { physical.as_ref() }.num_fields(), 2);
                unsafe {
                    crate::free_schema(physical);
                    free_snapshot(snapshot);
                    free_write_context(context);
                }
            }
            unsafe { free_engine(engine) };
        }
        Ok(())
    }

    #[tokio::test]
    // Keeps local storage: the test creates the Hive partition directory on disk, which an object
    // store does not have.
    // DO NOT ADD NEW `unsafe` HERE (unsafe not already run by a Miri test): Miri never runs this
    // test, so unsafe unique to it goes unchecked for undefined behavior. Put it in a test that
    // runs under Miri.
    #[cfg_attr(
        miri,
        ignore = "local-filesystem commit calls `linkat`, unsupported under Miri"
    )]
    async fn test_partitioned_append() -> delta_kernel::Result<()> {
        // Partition column `part` is listed last in the schema; the physical write schema must
        // exclude it (CM=none, partition columns are not materialized).
        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "string": STRING,
            nullable "part": INTEGER,
        };

        let (_tmp_test_dir, tables) =
            setup_local_test_tables(schema, &["part"], "test_partitioned_table").await?;
        for (table_url, _engine, store, _table_name) in tables {
            let table_path = table_url.to_file_path().unwrap();
            let table_path_str = table_path.to_str().unwrap();
            let engine = get_default_engine(table_path_str);

            let txn = unsafe {
                build_update_transaction(
                    table_path_str,
                    &engine,
                    true,
                    "default_engine",
                    KernelUpdateTableOperation::Write,
                )
            };

            // Build the partition values map: part = 100.
            let part_name = "part";
            let partition_values = partition_value_map_new();
            let inserted = ok_or_panic(unsafe {
                partition_value_map_insert_int(
                    partition_values.shallow_copy(),
                    kernel_string_slice!(part_name),
                    100,
                    engine.shallow_copy(),
                )
            });
            assert!(inserted);

            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_partitioned_write_context(
                    txn.shallow_copy(),
                    partition_values,
                    engine.shallow_copy(),
                )
            });

            // Physical write schema excludes the partition column.
            let write_schema = unsafe { get_physical_write_schema(write_context.shallow_copy()) };
            let write_schema_ref = unsafe { write_schema.as_ref() };
            assert_eq!(write_schema_ref.num_fields(), 2);
            assert_eq!(write_schema_ref.field_at_index(0).unwrap().name, "number");
            assert_eq!(write_schema_ref.field_at_index(1).unwrap().name, "string");

            // The write directory carries the Hive-style partition prefix.
            let write_dir_str = recover_string(
                unsafe { get_write_dir(write_context.shallow_copy(), allocate_str) }.unwrap(),
            );
            let write_dir_url = Url::parse(&write_dir_str).map_err(KernelError::from)?;
            assert!(
                write_dir_url.path().ends_with("part=100/"),
                "unexpected write dir: {write_dir_str}"
            );

            // The serialized partition values surface the physical name and value.
            let mut collected: Vec<(String, String, bool)> = Vec::new();
            let ctx = Some(std::ptr::NonNull::from_mut(&mut collected).cast());
            unsafe {
                visit_partition_values(write_context.shallow_copy(), ctx, collect_partition_value)
            };
            assert_eq!(
                collected,
                vec![("part".to_string(), "100".to_string(), false)]
            );

            // Write the parquet data (partition column excluded) into the partition directory.
            let batch = RecordBatch::try_from_iter(vec![
                (
                    "number",
                    Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                ),
                (
                    "string",
                    Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
                ),
            ])
            .unwrap();
            let dir_path = write_dir_url.to_file_path().unwrap();
            std::fs::create_dir_all(&dir_path).map_err(KernelError::from)?;
            let file_name = "my_file.parquet";
            let file_fs_path = dir_path.join(file_name);
            let parquet_file = std::fs::File::create(&file_fs_path).map_err(KernelError::from)?;
            let mut writer = ArrowWriter::try_new(
                parquet_file,
                batch.schema(),
                Some(WriterProperties::builder().build()),
            )
            .map_err(KernelError::from)?;
            writer.write(&batch).map_err(KernelError::from)?;
            let parquet_meta = writer.close().map_err(KernelError::from)?;
            let num_rows = parquet_meta.file_metadata().num_rows();
            let size = std::fs::metadata(&file_fs_path)
                .map_err(KernelError::from)?
                .len();

            // Resolve the relative add.path from the absolute file URL.
            let file_url = write_dir_url.join(file_name).map_err(KernelError::from)?;
            let file_url_str = file_url.as_str();
            let add_path = recover_string(
                ok_or_panic(unsafe {
                    resolve_file_path(
                        write_context.shallow_copy(),
                        kernel_string_slice!(file_url_str),
                        allocate_str,
                        engine.shallow_copy(),
                    )
                })
                .unwrap(),
            );
            assert_eq!(add_path, "part=100/my_file.parquet");

            // Build the add metadata with the populated partitionValues.
            let metadata_json = format!(
                r#"{{"path":"{add_path}", "partitionValues": {{"part":"100"}}, "size": {size}, "modificationTime": 0, "stats": {{"numRecords": {num_rows}}}}}"#,
            );
            let metadata_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() }
                .as_ref()
                .try_into_arrow()
                .map_err(KernelError::from)?;
            let file_info = create_arrow_ffi_from_json(metadata_schema, &metadata_json)?;
            let file_info_engine_data = ok_or_panic(unsafe {
                get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
            });
            unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };

            let committed =
                ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
            unsafe { free_committed_transaction(committed) };

            // The commit's add action records the partition values and Hive-style path.
            let commit1_url = table_url
                .join("_delta_log/00000000000000000001.json")
                .unwrap();
            let commit1 = store
                .get(&Path::from_url_path(commit1_url.path()).unwrap())
                .await
                .map_err(KernelError::from)?;
            let parsed_commits: Vec<_> =
                Deserializer::from_slice(&commit1.bytes().await.map_err(KernelError::from)?)
                    .into_iter::<serde_json::Value>()
                    .try_collect()
                    .map_err(KernelError::from)?;
            let add = &parsed_commits[1]["add"];
            assert_eq!(add["path"], json!("part=100/my_file.parquet"));
            assert_eq!(add["partitionValues"], json!({ "part": "100" }));

            // The read reconstructs the partition column for every row.
            let expected = RecordBatch::try_from_iter(vec![
                (
                    "number",
                    Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                ),
                (
                    "string",
                    Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
                ),
                (
                    "part",
                    Arc::new(Int32Array::from(vec![100, 100, 100])) as ArrayRef,
                ),
            ])
            .unwrap();
            let expected_engine_data = ArrowEngineData::from(expected);
            test_read(&expected_engine_data, &table_url, unsafe {
                engine.as_ref().engine()
            })?;

            unsafe { free_schema(write_schema) };
            unsafe { free_write_context(write_context) };
            unsafe { free_engine(engine) };
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partitioned_write_context_rejects_unpartitioned_table() -> KernelResult<()> {
        let schema = schema_ref! { nullable "number": INTEGER };
        let tables = setup_test_tables(schema, &[], None, "test_unpartitioned").await?;

        for (table_url, _engine, store, _table_name) in tables {
            let table_url_str = table_url.as_str();
            let engine = engine_handle_for_store(store);
            let txn = ok_or_panic(unsafe {
                build_update_table_txn(kernel_string_slice!(table_url_str), engine.shallow_copy())
            });

            // Supplying partition values for a non-partitioned table is an error, and the call
            // still consumes the map handle.
            let partition_values = partition_value_map_new();
            let name = "nope";
            let _ = ok_or_panic(unsafe {
                partition_value_map_insert_int(
                    partition_values.shallow_copy(),
                    kernel_string_slice!(name),
                    1,
                    engine.shallow_copy(),
                )
            });
            let result = unsafe {
                update_table_txn_get_partitioned_write_context(
                    txn.shallow_copy(),
                    partition_values,
                    engine.shallow_copy(),
                )
            };
            let err = match result {
                ExternResult::Err(e) => unsafe { recover_error(e) },
                ExternResult::Ok(_) => panic!("expected error for unpartitioned table"),
            };
            assert!(
                err.message.contains("not partitioned"),
                "unexpected error: {}",
                err.message
            );
            unsafe { free_update_table_txn(txn) };
            unsafe { free_engine(engine) };
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_visit_partition_values_surfaces_null() -> KernelResult<()> {
        // A null partition value must surface across the visitor as `is_null = true` with an
        // empty value slice (the documented C contract).
        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "part": INTEGER,
        };
        let tables = setup_test_tables(schema, &["part"], None, "test_null_partition").await?;

        for (table_url, _engine, store, _table_name) in tables {
            let table_url_str = table_url.as_str();
            let engine = engine_handle_for_store(store);
            let txn = ok_or_panic(unsafe {
                build_update_table_txn(kernel_string_slice!(table_url_str), engine.shallow_copy())
            });

            let partition_values = partition_value_map_new();
            let part_name = "part";
            let _ = ok_or_panic(unsafe {
                partition_value::partition_value_map_insert_null(
                    partition_values.shallow_copy(),
                    kernel_string_slice!(part_name),
                    crate::FfiTypeDescriptor::Integer,
                    engine.shallow_copy(),
                )
            });
            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_partitioned_write_context(
                    txn.shallow_copy(),
                    partition_values,
                    engine.shallow_copy(),
                )
            });

            let mut collected: Vec<(String, String, bool)> = Vec::new();
            let ctx = Some(std::ptr::NonNull::from_mut(&mut collected).cast());
            unsafe {
                visit_partition_values(write_context.shallow_copy(), ctx, collect_partition_value)
            };
            assert_eq!(collected, vec![("part".to_string(), String::new(), true)]);

            unsafe { free_write_context(write_context) };
            unsafe { free_update_table_txn(txn) };
            unsafe { free_engine(engine) };
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_visit_partition_values_is_sorted_by_key() -> KernelResult<()> {
        // Multiple partition columns must be visited in deterministic (sorted) key order,
        // regardless of insertion order or the underlying HashMap layout.
        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "region": STRING,
            nullable "year": INTEGER,
        };
        let tables =
            setup_test_tables(schema, &["year", "region"], None, "test_multi_partition").await?;

        for (table_url, _engine, store, _table_name) in tables {
            let table_url_str = table_url.as_str();
            let engine = engine_handle_for_store(store);
            let txn = ok_or_panic(unsafe {
                build_update_table_txn(kernel_string_slice!(table_url_str), engine.shallow_copy())
            });

            let partition_values = partition_value_map_new();
            // Insert in a different order than the expected sorted output.
            let year = "year";
            let _ = ok_or_panic(unsafe {
                partition_value_map_insert_int(
                    partition_values.shallow_copy(),
                    kernel_string_slice!(year),
                    2024,
                    engine.shallow_copy(),
                )
            });
            let region = "region";
            let region_val = "US";
            let _ = ok_or_panic(unsafe {
                partition_value_map_insert_string(
                    partition_values.shallow_copy(),
                    kernel_string_slice!(region),
                    kernel_string_slice!(region_val),
                    engine.shallow_copy(),
                )
            });
            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_partitioned_write_context(
                    txn.shallow_copy(),
                    partition_values,
                    engine.shallow_copy(),
                )
            });

            let mut collected: Vec<(String, String, bool)> = Vec::new();
            let ctx = Some(std::ptr::NonNull::from_mut(&mut collected).cast());
            unsafe {
                visit_partition_values(write_context.shallow_copy(), ctx, collect_partition_value)
            };
            let keys: Vec<&str> = collected.iter().map(|(k, _, _)| k.as_str()).collect();
            assert_eq!(keys, vec!["region", "year"]);

            unsafe { free_write_context(write_context) };
            unsafe { free_update_table_txn(txn) };
            unsafe { free_engine(engine) };
        }

        Ok(())
    }

    fn commit_action<'a>(rows: &'a [serde_json::Value], name: &str) -> &'a serde_json::Value {
        rows.iter()
            .find_map(|row| row.get(name))
            .unwrap_or_else(|| panic!("missing {name} action"))
    }

    async fn read_commit_actions(
        store: &DynObjectStore,
        table_url: &Url,
        version: u64,
    ) -> Vec<serde_json::Value> {
        let path = format!("_delta_log/{version:020}.json");
        let commit_url = table_url.join(&path).unwrap();
        let data = store
            .get(&Path::from_url_path(commit_url.path()).unwrap())
            .await
            .unwrap();
        Deserializer::from_slice(&data.bytes().await.unwrap())
            .into_iter::<serde_json::Value>()
            .try_collect()
            .unwrap()
    }

    async fn read_domain_metadata_action(
        store: &DynObjectStore,
        table_url: &Url,
        version: u64,
    ) -> serde_json::Value {
        read_commit_actions(store, table_url, version)
            .await
            .into_iter()
            .find(|a| a.get("domainMetadata").is_some())
            .expect("commit should contain a domainMetadata action")
    }

    async fn read_commit_info_action(
        store: &DynObjectStore,
        table_url: &Url,
        version: u64,
    ) -> serde_json::Value {
        read_commit_actions(store, table_url, version)
            .await
            .into_iter()
            .find(|action| action.get("commitInfo").is_some())
            .expect("commit should contain a commitInfo action")
    }

    async fn create_domain_metadata_table(
        name: &str,
        extra_feature: Option<&str>,
    ) -> KernelResult<(Url, Arc<DynObjectStore>)> {
        let schema = schema_ref! { nullable "id": INTEGER };
        let (store, _, table_location) =
            test_utils::engine_store_setup(name, /* local_directory */ None);
        let mut writer_features = vec!["domainMetadata"];
        writer_features.extend(extra_feature);
        let table_url = test_utils::create_table(
            store.clone(),
            table_location,
            schema,
            &[],
            /* use_37_protocol */ true,
            vec![],
            writer_features,
        )
        .await?;
        Ok((table_url, store))
    }

    async fn setup_domain_metadata_table(
        name: &str,
        row_tracking: bool,
    ) -> KernelResult<(Url, Arc<DynObjectStore>, Handle<SharedExternEngine>)> {
        let (table_url, store) =
            create_domain_metadata_table(name, row_tracking.then_some("rowTracking")).await?;
        let engine = engine_handle_for_store(Arc::clone(&store));
        Ok((table_url, store, engine))
    }

    #[tokio::test]
    async fn test_domain_metadata_add_and_remove() -> KernelResult<()> {
        let (table_url, store, engine) = setup_domain_metadata_table("test_dm", false).await?;
        let table_path_str = table_url.as_str();

        // === Transaction 1: add domain metadata ===
        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                false,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let domain = "testDomain";
        let configuration = r#"{"key": "value"}"#;
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(domain),
                kernel_string_slice!(configuration),
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        let version = unsafe { version_and_free(committed) };
        assert_eq!(version, 1);

        let dm = read_domain_metadata_action(&*store, &table_url, 1).await;
        assert_eq!(dm["domainMetadata"]["domain"], "testDomain");
        assert_eq!(dm["domainMetadata"]["configuration"], r#"{"key": "value"}"#);
        assert_eq!(dm["domainMetadata"]["removed"], false);

        // === Transaction 2: remove domain metadata ===
        let snapshot =
            unsafe { build_snapshot(kernel_string_slice!(table_path_str), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        unsafe { free_snapshot(snapshot) };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_domain_metadata_removed(
                builder,
                kernel_string_slice!(domain),
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let missing_domain = "missingDomain";
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata_removed(
                txn,
                kernel_string_slice!(missing_domain),
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        let version = unsafe { version_and_free(committed) };
        assert_eq!(version, 2);

        let dm = read_domain_metadata_action(&*store, &table_url, 2).await;
        assert_eq!(dm["domainMetadata"]["domain"], "testDomain");
        assert_eq!(dm["domainMetadata"]["removed"], true);
        assert_eq!(dm["domainMetadata"]["configuration"], r#"{"key": "value"}"#);

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_domain_metadata_system_domain_rejected_at_commit() -> KernelResult<()> {
        let (table_url, _store, engine) = setup_domain_metadata_table("test_dm_sys", false).await?;
        let table_path_str = table_url.as_str();

        // update_table_txn_with_domain_metadata succeeds (validation is lazy), but commit should
        // fail
        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                false,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let sys_domain = "delta.system";
        let config = "config";
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(sys_domain),
                kernel_string_slice!(config),
                engine.shallow_copy(),
            )
        });

        let result = unsafe { update_table_txn_commit(txn, engine.shallow_copy()) };
        assert_extern_result_error_with_message(
            result,
            FFIKernelError::GenericError,
            Some(
                "Generic delta kernel error: Cannot modify domains that start with 'delta.' as those are system controlled",
            ),
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_requires_row_tracking_feature() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm_feature", false).await?;
        let table_path = table_url.as_str();
        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 7, engine.shallow_copy())
        });

        assert_extern_result_error_contains(
            unsafe { update_table_txn_commit(txn, engine.shallow_copy()) },
            FFIKernelError::GenericError,
            "requires the 'rowTracking' feature",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_rejects_duplicate() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm_duplicate", true).await?;
        let table_path = table_url.as_str();
        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 7, engine.shallow_copy())
        });

        assert_extern_result_error_contains(
            unsafe {
                update_table_txn_with_row_tracking_high_water_mark(txn, 8, engine.shallow_copy())
            },
            FFIKernelError::GenericError,
            "already specified in this transaction",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_commit() -> KernelResult<()> {
        let (table_url, store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm", true).await?;
        let table_path = table_url.as_str();
        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 7, engine.shallow_copy())
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let row_tracking = read_domain_metadata_action(&store, &table_url, 1).await;
        assert_eq!(
            row_tracking["domainMetadata"]["domain"],
            "delta.rowTracking"
        );
        assert_eq!(
            row_tracking["domainMetadata"]["configuration"],
            r#"{"rowIdHighWaterMark":7}"#
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_rejects_regression() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm_regression", true).await?;
        let table_path = table_url.as_str();

        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 7, engine.shallow_copy())
        });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);

        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 6, engine.shallow_copy())
        });
        assert_extern_result_error_contains(
            unsafe { update_table_txn_commit(txn, engine.shallow_copy()) },
            FFIKernelError::GenericError,
            "cannot be less than the calculated value 7",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_with_add_files() -> KernelResult<()> {
        let (table_url, store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm_with_adds", true).await?;
        let table_path = table_url.as_str();
        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });

        let metadata_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() }
            .as_ref()
            .try_into_arrow()?;
        let file_info = create_file_metadata("file.parquet", 1, 2, metadata_schema)?;
        let file_info_engine_data = ok_or_panic(unsafe {
            get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
        });
        unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };

        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 7, engine.shallow_copy())
        });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let row_tracking = read_domain_metadata_action(&store, &table_url, 1).await;
        assert_eq!(
            row_tracking["domainMetadata"]["configuration"],
            r#"{"rowIdHighWaterMark":7}"#
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_row_tracking_high_water_mark_rejects_value_below_added_files() -> KernelResult<()>
    {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_row_tracking_hwm_below_adds", true).await?;
        let table_path = table_url.as_str();
        let txn = ok_or_panic(unsafe {
            build_update_table_txn(kernel_string_slice!(table_path), engine.shallow_copy())
        });

        let metadata_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() }
            .as_ref()
            .try_into_arrow()?;
        let file_info = create_file_metadata("file.parquet", 1, 2, metadata_schema)?;
        let file_info_engine_data = ok_or_panic(unsafe {
            get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
        });
        unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };

        let txn = ok_or_panic(unsafe {
            update_table_txn_with_row_tracking_high_water_mark(txn, 0, engine.shallow_copy())
        });
        assert_extern_result_error_contains(
            unsafe { update_table_txn_commit(txn, engine.shallow_copy()) },
            FFIKernelError::GenericError,
            "cannot be less than the calculated value 1",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_domain_metadata_duplicate_domain_rejected_at_commit() -> KernelResult<()> {
        let (table_url, _store, engine) = setup_domain_metadata_table("test_dm_dup", false).await?;
        let table_path_str = table_url.as_str();

        // Adding the same domain twice should cause commit to fail
        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                false,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let dup_domain = "dup";
        let config_a = "a";
        let config_b = "b";
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(dup_domain),
                kernel_string_slice!(config_a),
                engine.shallow_copy(),
            )
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(dup_domain),
                kernel_string_slice!(config_b),
                engine.shallow_copy(),
            )
        });

        let result = unsafe { update_table_txn_commit(txn, engine.shallow_copy()) };
        assert_extern_result_delta_error(
            result,
            "DELTA_DUPLICATE_DOMAIN_METADATA_INTERNAL_ERROR",
            "Internal error: two DomainMetadata actions within the same transaction have the same domain dup",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_domain_metadata_rejected_without_feature() -> KernelResult<()> {
        let tmp_test_dir = tempdir()?;
        let tmp_dir_url = Url::from_directory_path(tmp_test_dir.path()).unwrap();

        // Create a table WITHOUT the domainMetadata writer feature (v1/v1 protocol)
        let schema = schema_ref! { nullable "id": INTEGER };
        let (store, _test_engine, table_location) =
            test_utils::engine_store_setup("test_dm_no_feature", Some(&tmp_dir_url));
        let table_url = test_utils::create_table(
            store.clone(),
            table_location,
            schema,
            &[],
            false,
            vec![],
            vec![],
        )
        .await?;
        let table_path = table_url.to_file_path().unwrap();
        let table_path_str = table_path.to_str().unwrap();
        let engine = get_default_engine(table_path_str);

        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                false,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let domain = "myDomain";
        let config = "config";
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(domain),
                kernel_string_slice!(config),
                engine.shallow_copy(),
            )
        });

        let result = unsafe { update_table_txn_commit(txn, engine.shallow_copy()) };
        assert_extern_result_delta_error(
            result,
            "DELTA_DOMAIN_METADATA_NOT_SUPPORTED",
            "Detected DomainMetadata action(s) for domains myDomain, but \
             DomainMetadataTableFeature is not enabled.",
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[cfg(feature = "delta-kernel-unity-catalog")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_transaction_with_uc_committer() -> KernelResult<()> {
        use delta_kernel_ffi::{
            get_snapshot_builder, snapshot_builder_build, snapshot_builder_with_max_catalog_version,
        };

        use crate::delta_kernel_unity_catalog::tests::{
            cast_test_context, get_test_context, recover_test_context,
        };
        use crate::delta_kernel_unity_catalog::{
            CommitRequest, free_uc_commit_client, get_uc_commit_client, get_uc_committer,
        };
        use crate::{Handle, NullableCvoid, OptionalValue, snapshot_publish_with_committer};

        #[unsafe(no_mangle)]
        extern "C" fn test_uc_commit(
            context: NullableCvoid,
            request: CommitRequest,
        ) -> OptionalValue<Handle<crate::ExclusiveRustString>> {
            let context = cast_test_context(context).unwrap();
            context.commit_called = true;

            let table_id = unsafe { String::try_from_slice(&request.table_id).unwrap() };

            context.last_commit_table_id = Some(table_id.clone());

            // Capture the staged commit file name if present
            if let OptionalValue::Some(commit_info) = request.commit_info {
                let file_name = unsafe { String::try_from_slice(&commit_info.file_name).unwrap() };
                context.last_staged_filename = Some(file_name);
            }

            OptionalValue::None
        }

        let schema = schema_ref! {
            nullable "number": INTEGER,
            nullable "string": STRING,
        };

        // Create a catalog-managed table so UCCommitter (a catalog committer) is allowed.
        let (store, _test_engine, table_location) =
            test_utils::engine_store_setup("test_uc_table", None);
        let table_url = test_utils::create_table(
            store.clone(),
            table_location,
            schema,
            &[],
            true, // use v3/v7 protocol
            vec!["catalogManaged", "vacuumProtocolCheck"],
            vec!["inCommitTimestamp", "catalogManaged", "vacuumProtocolCheck"],
        )
        .await?;

        {
            let table_path_str = table_url.as_str();
            let engine = engine_handle_for_store(Arc::clone(&store));

            let snapshot = unsafe {
                let ptr = ok_or_panic(get_snapshot_builder(
                    kernel_string_slice!(table_path_str),
                    engine.shallow_copy(),
                ));
                let ptr = snapshot_builder_with_max_catalog_version(ptr, 0);
                ok_or_panic(snapshot_builder_build(ptr))
            };

            let context = get_test_context(false);

            let uc_client = unsafe { get_uc_commit_client(context, test_uc_commit) };
            let table_id = "test_id";
            let catalog = "test_catalog";
            let schema = "test_schema";
            let table_name = "test_table";
            let uc_committer = unsafe {
                ok_or_panic(get_uc_committer(
                    uc_client.shallow_copy(),
                    kernel_string_slice!(table_id),
                    kernel_string_slice!(catalog),
                    kernel_string_slice!(schema),
                    kernel_string_slice!(table_name),
                    &TEST_ERROR_ALLOCATORS,
                ))
            };

            let builder = unsafe {
                ok_or_panic(new_update_table_txn_builder(
                    snapshot.shallow_copy(),
                    KernelUpdateTableOperation::Write,
                    ffi_str("uc_test_engine"),
                    false,
                    engine.shallow_copy(),
                ))
            };
            let txn = ok_or_panic(unsafe {
                update_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    uc_committer,
                )
            });

            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_unpartitioned_write_context(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                )
            });

            let batch = RecordBatch::try_from_iter(vec![
                (
                    "number",
                    Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef,
                ),
                (
                    "string",
                    Arc::new(StringArray::from(vec!["uc-1", "uc-2", "uc-3"])) as ArrayRef,
                ),
            ])
            .unwrap();

            let parquet_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() };
            let file_info = put_parquet_file(
                &store,
                &table_url,
                "uc_test_file.parquet",
                &batch,
                parquet_schema.as_ref().try_into_arrow()?,
            )
            .await?;

            let file_info_engine_data = ok_or_panic(unsafe {
                get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
            });

            unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };

            let commit_result = unsafe { update_table_txn_commit(txn, engine.shallow_copy()) };

            // UC committer returns success from our mock callback
            let committed = ok_or_panic(commit_result);
            let post_commit_snapshot =
                match unsafe { committed_transaction_post_commit_snapshot(&committed) } {
                    OptionalValue::Some(snapshot) => snapshot,
                    OptionalValue::None => {
                        panic!("UC commit should produce a post-commit snapshot")
                    }
                };
            assert_eq!(unsafe { version(post_commit_snapshot.shallow_copy()) }, 1);

            let publish_committer = unsafe {
                ok_or_panic(get_uc_committer(
                    uc_client.shallow_copy(),
                    kernel_string_slice!(table_id),
                    kernel_string_slice!(catalog),
                    kernel_string_slice!(schema),
                    kernel_string_slice!(table_name),
                    &TEST_ERROR_ALLOCATORS,
                ))
            };
            let published_snapshot = ok_or_panic(unsafe {
                snapshot_publish_with_committer(
                    post_commit_snapshot.shallow_copy(),
                    publish_committer,
                    engine.shallow_copy(),
                )
            });
            assert_eq!(unsafe { version(published_snapshot.shallow_copy()) }, 1);
            assert!(
                !std::ptr::eq(unsafe { post_commit_snapshot.as_ref() }, unsafe {
                    published_snapshot.as_ref()
                },),
                "first publish should return a new snapshot carrying published state"
            );

            let published_commit_url = table_url
                .join("_delta_log/00000000000000000001.json")
                .unwrap();
            let published_commit = store
                .get(&Path::from_url_path(published_commit_url.path()).unwrap())
                .await?;
            let published_content = published_commit.bytes().await?;
            let published_actions: Vec<_> = Deserializer::from_slice(&published_content)
                .into_iter::<serde_json::Value>()
                .try_collect()?;
            assert!(
                published_actions.iter().any(|a| a.get("add").is_some()),
                "Published commit should contain the add action"
            );

            // Second publish is a no-op when all staged commits are already published.
            // Publish consumes the committer, so mint a fresh one for the second call.
            let republish_committer = unsafe {
                ok_or_panic(get_uc_committer(
                    uc_client.shallow_copy(),
                    kernel_string_slice!(table_id),
                    kernel_string_slice!(catalog),
                    kernel_string_slice!(schema),
                    kernel_string_slice!(table_name),
                    &TEST_ERROR_ALLOCATORS,
                ))
            };
            let republished_snapshot = ok_or_panic(unsafe {
                snapshot_publish_with_committer(
                    published_snapshot.shallow_copy(),
                    republish_committer,
                    engine.shallow_copy(),
                )
            });
            assert!(
                std::ptr::eq(unsafe { published_snapshot.as_ref() }, unsafe {
                    republished_snapshot.as_ref()
                },),
                "second publish should short-circuit and return the same snapshot"
            );

            unsafe { free_snapshot(republished_snapshot) };
            unsafe { free_snapshot(published_snapshot) };
            unsafe { free_snapshot(post_commit_snapshot) };
            unsafe { free_snapshot(snapshot) };
            unsafe { free_committed_transaction(committed) };

            let context = recover_test_context(context).unwrap();

            assert!(
                context.commit_called,
                "Commit callback should be called after commit"
            );

            {
                // scope so we don't hold mutex across the await lower down
                let last_table_id = context.last_commit_table_id.unwrap();
                assert_eq!(
                    last_table_id, "test_id",
                    "Table ID should match the one passed to UCCommitter"
                );
            }

            let staged_file_name = {
                // scope so we don't hold mutex across await
                assert!(
                    context.last_staged_filename.is_some(),
                    "Staged commit file name should be captured"
                );

                context.last_staged_filename.clone().unwrap()
            };

            // Read the staged commit
            let staged_commit_url = table_url
                .join(&format!("_delta_log/_staged_commits/{staged_file_name}"))
                .unwrap();
            let staged_commit = store
                .get(&Path::from_url_path(staged_commit_url.path()).unwrap())
                .await?;
            let staged_content = staged_commit.bytes().await?;
            let staged_actions: Vec<_> = Deserializer::from_slice(&staged_content)
                .into_iter::<serde_json::Value>()
                .try_collect()?;

            assert!(
                !staged_actions.is_empty(),
                "Staged commit should have actions"
            );

            // Should have commitInfo and add action
            let has_commit_info = staged_actions.iter().any(|a| a.get("commitInfo").is_some());
            let has_add = staged_actions.iter().any(|a| a.get("add").is_some());

            assert!(has_commit_info, "Staged commit should contain commitInfo");
            assert!(has_add, "Staged commit should contain add action");

            let add_action = staged_actions
                .iter()
                .find(|a| a.get("add").is_some())
                .unwrap();
            assert_eq!(
                add_action["add"]["path"].as_str().unwrap(),
                "uc_test_file.parquet",
                "Add action should reference the correct file"
            );

            let commit_info = staged_actions
                .iter()
                .find(|a| a.get("commitInfo").is_some())
                .unwrap();
            assert_eq!(
                commit_info["commitInfo"]["engineInfo"].as_str().unwrap(),
                "uc_test_engine",
                "CommitInfo should contain the engine info"
            );

            unsafe { free_write_context(write_context) };
            unsafe { free_engine(engine) };
            unsafe { free_uc_commit_client(uc_client) };
        }

        Ok(())
    }

    /// The caller lends a `Vec<StructField>` for the duration of the visit.
    extern "C" fn visit_test_schema(
        schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        fn visit_struct<'a>(
            state: &mut KernelSchemaVisitorState,
            name: &str,
            fields: impl Iterator<Item = &'a StructField>,
            nullable: bool,
        ) -> usize {
            let ids = fields
                .map(|field| visit(state, field.name(), field.data_type(), field.nullable))
                .collect_vec();
            unsafe {
                ok_or_panic(visit_field_struct(
                    state,
                    ffi_str(name),
                    ids.as_ptr(),
                    ids.len(),
                    nullable,
                    std::ptr::null(),
                    &TEST_ERROR_ALLOCATORS,
                ))
            }
        }

        fn visit(
            state: &mut KernelSchemaVisitorState,
            name: &str,
            ty: &DataType,
            nullable: bool,
        ) -> usize {
            let metadata = std::ptr::null();
            let allocators = &TEST_ERROR_ALLOCATORS;
            let primitive = match ty {
                DataType::Struct(fields) => {
                    return visit_struct(state, name, fields.fields(), nullable);
                }
                DataType::Map(map) => {
                    let key = visit(state, "key", &map.key_type, /* nullable */ false);
                    let value = visit(state, "value", &map.value_type, map.value_contains_null);
                    return ok_or_panic(unsafe {
                        visit_field_map(
                            state,
                            ffi_str(name),
                            key,
                            value,
                            nullable,
                            metadata,
                            allocators,
                        )
                    });
                }
                &DataType::INTEGER => visit_field_integer,
                &DataType::STRING => visit_field_string,
                &DataType::LONG => visit_field_long,
                &DataType::BOOLEAN => visit_field_boolean,
                _ => panic!("Unsupported test field type: {ty:?}"),
            };
            ok_or_panic(unsafe { primitive(state, ffi_str(name), nullable, metadata, allocators) })
        }

        let fields = unsafe { &*schema_ptr.cast::<Vec<StructField>>() };
        visit_struct(state, "schema", fields.iter(), /* nullable */ false)
    }

    extern "C" fn visit_invalid_schema_not_struct(
        _schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        let field = "field";
        unsafe {
            ok_or_panic(visit_field_integer(
                state,
                kernel_string_slice!(field),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        }
    }

    #[rstest]
    #[case::ordinary(&[], false)]
    #[case::collated(&["ICU.en_US.72"], false)]
    #[case::invalid(&["invalid"], true)]
    #[tokio::test]
    async fn collation_statistics_schema_preserves_borrowed_inputs(
        #[case] collations: &[&str],
        #[case] invalid: bool,
        #[values(false, true)] create_table: bool,
    ) -> KernelResult<()> {
        // GIVEN: a live write transaction whose physical data schema contains a string.
        let (store, _kernel_engine, table_url) =
            test_utils::engine_store_setup("ffi_collation_statistics", None);
        let (path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("text", DataType::STRING)],
        );
        if create_table {
            let txn = ok_or_panic(unsafe {
                create_table_txn_builder_build(builder, engine.shallow_copy())
            });
            assert_collation_statistics_schema_ownership(
                txn,
                create_table_txn_stats_schema_with_collations,
                free_create_table_txn,
                &engine,
                collations,
                invalid,
            );
        } else {
            build_and_commit(builder, &engine);
            let txn = unsafe {
                build_update_transaction(
                    &path,
                    &engine,
                    true,
                    "test",
                    KernelUpdateTableOperation::Write,
                )
            };
            assert_collation_statistics_schema_ownership(
                txn,
                update_table_txn_stats_schema_with_collations,
                free_update_table_txn,
                &engine,
                collations,
                invalid,
            );
            #[cfg(feature = "declarative-plans")]
            assert_collation_statistics_schema_ownership(
                declarative_update(&path, &engine),
                declarative_update_table_txn_stats_schema_with_collations,
                free_declarative_update_table_txn,
                &engine,
                collations,
                invalid,
            );
        }
        unsafe { free_engine(engine) };
        Ok(())
    }

    fn assert_collation_statistics_schema_ownership<T>(
        txn: T,
        stats_schema: unsafe extern "C" fn(
            *const T,
            FfiStringArray,
            Handle<SharedExternEngine>,
        ) -> ExternResult<Handle<crate::SharedSchema>>,
        free_txn: unsafe extern "C" fn(T),
        engine: &Handle<SharedExternEngine>,
        collations: &[&str],
        invalid: bool,
    ) {
        let identifiers: Vec<_> = collations.iter().map(|value| ffi_str(value)).collect();

        // WHEN: the schema accessor borrows the transaction on both success and failure.
        let result = unsafe {
            stats_schema(
                &txn,
                FfiStringArray::new_unsafe(&identifiers),
                engine.shallow_copy(),
            )
        };
        let requested_schema = if invalid {
            assert_extern_result_error_contains(
                result,
                FFIKernelError::StatsValidationError,
                "Invalid statistics collation",
            );
            None
        } else {
            Some(ok_or_panic(result))
        };
        assert_extern_result_error_contains(
            unsafe {
                stats_schema(
                    std::ptr::null(),
                    FfiStringArray::empty(),
                    engine.shallow_copy(),
                )
            },
            FFIKernelError::GenericError,
            "transaction must not be null",
        );
        let schema = ok_or_panic(unsafe {
            stats_schema(&txn, FfiStringArray::empty(), engine.shallow_copy())
        });

        // THEN: the transaction remains usable, and the independent schema outlives it.
        unsafe { free_txn(txn) };
        assert_eq!(
            unsafe { schema.as_ref() }
                .field("numRecords")
                .unwrap()
                .data_type(),
            &DataType::LONG,
        );
        if let Some(schema) = requested_schema {
            assert_eq!(
                unsafe { schema.as_ref() }
                    .field("statsWithCollation")
                    .is_some(),
                !collations.is_empty(),
            );
            unsafe { free_schema(schema) };
        }
        unsafe { free_schema(schema) };
    }

    /// Create a [`CreateTableTransactionBuilder`] handle via the FFI, using the given schema
    /// fields. Returns `(table_path, engine_handle, builder_handle)`. The caller is responsible
    /// for freeing/consuming the engine and builder handles.
    fn create_table_txn_builder(
        data_change: bool,
        store: &Arc<DynObjectStore>,
        table_url: &Url,
        fields: Vec<StructField>,
    ) -> (
        String,
        Handle<SharedExternEngine>,
        Handle<ExclusiveCreateTableTransactionBuilder>,
    ) {
        let table_path = table_url.to_string();
        let engine = engine_handle_for_store(Arc::clone(store));
        let engine_info = "test-engine/1.0";
        let schema_arg = EngineSchema {
            schema: &fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };
        let builder = ok_or_panic(unsafe {
            new_create_table_txn_builder(
                kernel_string_slice!(table_path),
                &schema_arg,
                kernel_string_slice!(engine_info),
                data_change,
                engine.shallow_copy(),
            )
        });
        (table_path, engine, builder)
    }

    /// Build and commit a create-table builder with default (null) committer, asserting that
    /// the committed version is 0.
    fn build_and_commit(
        builder: Handle<ExclusiveCreateTableTransactionBuilder>,
        engine: &Handle<SharedExternEngine>,
    ) -> u64 {
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        let version = unsafe { version_and_free(committed) };
        assert_eq!(version, 0);
        version
    }

    #[test]
    fn create_table_build_panic_drops_consumed_builder_and_committer() {
        // GIVEN: owned builder and committer handles and an engine that panics when accessed.
        let engine = error_only_engine_handle();
        let schema = schema_ref! { nullable "id": INTEGER };
        let schema_weak = Arc::downgrade(&schema);
        let builder = create_table("memory:///", schema, "test-engine/1.0", false);
        let drops = Arc::new(AtomicUsize::new(0));
        let committer: Box<dyn Committer> = Box::new(DropTrackingCommitter(Arc::clone(&drops)));

        // WHEN: the caller transfers both handles to the builder export.
        let result = unsafe {
            create_table_txn_builder_build_with_committer(
                Box::new(builder).into(),
                engine.shallow_copy(),
                committer.into(),
            )
        };

        // THEN: the caller gets an internal error and Rust drops both transferred inputs.
        assert_extern_result_error_contains(
            result,
            FFIKernelError::InternalError,
            "error-only test engine",
        );
        assert!(schema_weak.upgrade().is_none());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::builder(2, false)]
    #[case::transaction(0, false)]
    #[case::mixed(1, false)]
    #[case::duplicate_app_id_after_build(0, true)]
    #[case::duplicate_app_id_across_build(1, true)]
    #[tokio::test]
    async fn create_table_transaction_ids(
        #[case] builder_ids: usize,
        #[case] duplicate_app_id: bool,
    ) -> delta_kernel::Result<()> {
        let (store, test_engine, table_url) =
            test_utils::engine_store_setup("test_create_transaction_ids", None);
        let (_table_path, engine, mut builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let second_app_id = if duplicate_app_id {
            "app_id1"
        } else {
            "app_id2"
        };
        let ids = [("app_id1", 1), (second_app_id, 2)];
        for (app_id, version) in ids.iter().take(builder_ids) {
            builder = ok_or_panic(unsafe {
                create_table_txn_builder_with_transaction_id(
                    builder,
                    ffi_str(app_id),
                    *version,
                    engine.shallow_copy(),
                )
            });
        }
        let mut txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        for (app_id, version) in ids.iter().skip(builder_ids) {
            txn = ok_or_panic(unsafe {
                create_table_txn_with_transaction_id(
                    txn,
                    ffi_str(app_id),
                    *version,
                    engine.shallow_copy(),
                )
            });
        }
        let result = unsafe { create_table_txn_commit(txn, engine.shallow_copy()) };
        if duplicate_app_id {
            assert_extern_result_error_contains(
                result,
                FFIKernelError::GenericError,
                "app_id app_id1",
            );
        } else {
            assert_eq!(unsafe { version_and_free(ok_or_panic(result)) }, 0);
            let snapshot = Snapshot::builder_for(table_url).build(&test_engine)?;
            assert_eq!(
                snapshot
                    .reader()
                    .get_app_id_version("app_id1", &test_engine)?,
                Some(1)
            );
            assert_eq!(
                snapshot
                    .reader()
                    .get_app_id_version("app_id2", &test_engine)?,
                Some(2)
            );
        }
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn transaction_id_setters_consume_transaction_and_borrow_engine(
        #[values(false, true)] create_table: bool,
        #[values(false, true)] invalid_utf8: bool,
    ) {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_transaction_id_ownership", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let app_id_bytes: &[u8] = if invalid_utf8 { &[0xff] } else { b"app_id" };
        let app_id = KernelStringSlice {
            ptr: app_id_bytes.as_ptr().cast(),
            len: app_id_bytes.len(),
        };
        let engine_owner = unsafe { engine.clone_as_arc() };
        let engine_reference_count = Arc::strong_count(&engine_owner);
        let drops = Arc::new(AtomicUsize::new(0));
        let committer: Box<dyn Committer> = Box::new(DropTrackingCommitter(Arc::clone(&drops)));
        if create_table {
            let txn = ok_or_panic(unsafe {
                create_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    committer.into(),
                )
            });
            assert_transaction_id_setter_ownership(
                unsafe {
                    create_table_txn_with_transaction_id(txn, app_id, 1, engine.shallow_copy())
                },
                free_create_table_txn,
                &drops,
                invalid_utf8,
            );
        } else {
            build_and_commit(builder, &engine);
            let snapshot =
                unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
            let builder = ok_or_panic(unsafe {
                new_update_table_txn_builder(
                    snapshot.shallow_copy(),
                    KernelUpdateTableOperation::Write,
                    ffi_str("test-engine/1.0"),
                    true,
                    engine.shallow_copy(),
                )
            });
            unsafe { free_snapshot(snapshot) };
            let txn = ok_or_panic(unsafe {
                update_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    committer.into(),
                )
            });
            assert_transaction_id_setter_ownership(
                unsafe {
                    update_table_txn_with_transaction_id(txn, app_id, 1, engine.shallow_copy())
                },
                free_update_table_txn,
                &drops,
                invalid_utf8,
            );
        }
        assert_eq!(Arc::strong_count(&engine_owner), engine_reference_count);
        unsafe { free_engine(engine) };
        assert_eq!(Arc::strong_count(&engine_owner), engine_reference_count - 1);
    }

    fn assert_transaction_id_setter_ownership<T>(
        result: ExternResult<T>,
        free_txn: unsafe extern "C" fn(T),
        drops: &AtomicUsize,
        invalid_utf8: bool,
    ) {
        if invalid_utf8 {
            assert_extern_result_error_with_message(result, FFIKernelError::Utf8Error, None);
        } else {
            let txn = ok_or_panic(result);
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            unsafe { free_txn(txn) };
        }
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn test_create_table_basic_preserves_data_change(
        #[values(false, true)] expected_data_change: bool,
    ) -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (table_path, engine, builder) = create_table_txn_builder(
            expected_data_change,
            &store,
            &table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("name", DataType::STRING),
            ],
        );
        let table_path_str = table_path.as_str();
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        build_and_commit(builder, &engine);
        let metrics = reporter
            .events()
            .into_iter()
            .find_map(|event| match event {
                MetricEvent::TransactionCommitSuccess(metrics) => Some(metrics),
                _ => None,
            })
            .expect("create-table commit metrics");
        assert_eq!(metrics.data_change, expected_data_change);
        assert_eq!(metrics.num_add_files, 0);
        assert_eq!(metrics.num_remove_files, 0);

        // Verify by opening a snapshot of the created table
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_path_str), engine.shallow_copy()) };
        let snap_version = unsafe { version(snap.shallow_copy()) };
        assert_eq!(snap_version, 0);

        // Verify schema
        let snap_schema = unsafe { logical_schema(snap.shallow_copy()) };
        let snap_schema_ref = unsafe { snap_schema.as_ref() };
        assert_eq!(snap_schema_ref.num_fields(), 2);
        assert_eq!(snap_schema_ref.field_at_index(0).unwrap().name, "id");
        assert_eq!(snap_schema_ref.field_at_index(1).unwrap().name, "name");

        unsafe { free_schema(snap_schema) };
        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    /// Schema visitor callback for tests: builds a one-field `{geom: geometry(OGC:CRS84)}` schema.
    #[cfg(feature = "geo-type-in-dev")]
    extern "C" fn visit_single_geometry_field_schema(
        _schema_ptr: *mut c_void,
        state: &mut KernelSchemaVisitorState,
    ) -> usize {
        let name = "geom";
        let crs = "OGC:CRS84";
        let field_id = unsafe {
            ok_or_panic(visit_field_geometry(
                state,
                kernel_string_slice!(name),
                kernel_string_slice!(crs),
                true,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        };
        let field_ids = [field_id];
        let root = "schema";
        unsafe {
            ok_or_panic(visit_field_struct(
                state,
                kernel_string_slice!(root),
                field_ids.as_ptr(),
                field_ids.len(),
                false,
                std::ptr::null(),
                &TEST_ERROR_ALLOCATORS,
            ))
        }
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[tokio::test]
    async fn test_create_table_with_geospatial_schema() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table_with_geospatial_schema", None);
        let table_path = table_url.to_string();
        let engine = engine_handle_for_store(Arc::clone(&store));
        let engine_info = "test-engine/1.0";
        let schema_arg = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_single_geometry_field_schema,
        };
        let builder = ok_or_panic(unsafe {
            new_create_table_txn_builder(
                kernel_string_slice!(table_path),
                &schema_arg,
                kernel_string_slice!(engine_info),
                true,
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 0);
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_create_table_txn_with_domain_metadata() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table_domain_metadata", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let domain_feature = "delta.feature.domainMetadata";
        let supported = "supported";
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_table_property(
                builder,
                kernel_string_slice!(domain_feature),
                kernel_string_slice!(supported),
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let domain = "test.domain";
        let configuration = r#"{"key":"value"}"#;
        let txn = ok_or_panic(unsafe {
            create_table_txn_with_domain_metadata(
                txn,
                kernel_string_slice!(domain),
                kernel_string_slice!(configuration),
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 0);
        let domain_metadata = read_domain_metadata_action(&store, &table_url, 0).await;
        assert_eq!(domain_metadata["domainMetadata"]["domain"], domain);
        assert_eq!(
            domain_metadata["domainMetadata"]["configuration"],
            configuration
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_create_table_builder_commit_info_setters() {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_builder_setters", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_table_property(
                builder,
                ffi_str("delta.feature.domainMetadata"),
                ffi_str("supported"),
                engine.shallow_copy(),
            )
        });

        let parameter_entries = [
            FfiNullableStringMapEntry {
                key: ffi_str("key"),
                value: OptionalValue::Some(ffi_str("parameter")),
            },
            FfiNullableStringMapEntry {
                key: ffi_str("nullParameter"),
                value: OptionalValue::None,
            },
        ];
        let parameters = unsafe { FfiNullableStringMap::new_unsafe(&parameter_entries) };
        let builder_metric_entries = [FfiNullableStringMapEntry {
            key: ffi_str("key"),
            value: OptionalValue::Some(ffi_str("builder")),
        }];
        let builder_metrics = unsafe { FfiNullableStringMap::new_unsafe(&builder_metric_entries) };
        let transaction_metric_entries = [
            FfiNullableStringMapEntry {
                key: ffi_str("key"),
                value: OptionalValue::Some(ffi_str("transaction")),
            },
            FfiNullableStringMapEntry {
                key: ffi_str("nullMetric"),
                value: OptionalValue::None,
            },
        ];
        let transaction_metrics =
            unsafe { FfiNullableStringMap::new_unsafe(&transaction_metric_entries) };
        let commit_info_fields = vec![StructField::nullable("connectorField", DataType::STRING)];
        let commit_info_schema = EngineSchema {
            schema: &commit_info_fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };

        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_correlation_id(
                builder,
                ffi_str("create-correlation"),
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_operation_parameters(
                builder,
                &parameters,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_operation_metrics(
                builder,
                &builder_metrics,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_commit_info(
                builder,
                commit_info_engine_data("builder"),
                &commit_info_schema,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_domain_metadata(
                builder,
                ffi_str("connector.domain"),
                ffi_str("{}"),
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_transaction_id(
                builder,
                ffi_str("create-app"),
                7,
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let txn = ok_or_panic(unsafe {
            create_table_txn_with_operation_metrics(
                txn,
                &transaction_metrics,
                engine.shallow_copy(),
            )
        });
        let txn = ok_or_panic(unsafe {
            create_table_txn_with_commit_info(
                txn,
                commit_info_engine_data("transaction"),
                &commit_info_schema,
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 0);
        let rows = read_commit_actions(&*store, &table_url, 0).await;
        let info = commit_action(&rows, "commitInfo");
        assert_eq!(info["operationParameters"]["key"], "parameter");
        assert!(info["operationParameters"]["nullParameter"].is_null());
        assert_eq!(info["operationMetrics"]["key"], "transaction");
        assert!(info["operationMetrics"]["nullMetric"].is_null());
        assert_eq!(info["connectorField"], "transaction");
        let txn = commit_action(&rows, "txn");
        assert_eq!(txn["appId"], "create-app");
        assert_eq!(txn["version"], 7);
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_update_table_builder_commit_info_setters() -> KernelResult<()> {
        let (table_url, store, engine) =
            setup_domain_metadata_table("test_update_builder_setters", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = ok_or_panic(unsafe {
            new_update_table_txn_builder_with_custom_operation(
                snapshot.shallow_copy(),
                ffi_str("CUSTOM"),
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            )
        });

        let parameter_entries = [
            FfiNullableStringMapEntry {
                key: ffi_str("key"),
                value: OptionalValue::Some(ffi_str("parameter")),
            },
            FfiNullableStringMapEntry {
                key: ffi_str("nullParameter"),
                value: OptionalValue::None,
            },
        ];
        let parameters = unsafe { FfiNullableStringMap::new_unsafe(&parameter_entries) };
        let builder_metric_entries = [FfiNullableStringMapEntry {
            key: ffi_str("key"),
            value: OptionalValue::Some(ffi_str("builder")),
        }];
        let builder_metrics = unsafe { FfiNullableStringMap::new_unsafe(&builder_metric_entries) };
        let transaction_metric_entries = [
            FfiNullableStringMapEntry {
                key: ffi_str("key"),
                value: OptionalValue::Some(ffi_str("transaction")),
            },
            FfiNullableStringMapEntry {
                key: ffi_str("nullMetric"),
                value: OptionalValue::None,
            },
        ];
        let transaction_metrics =
            unsafe { FfiNullableStringMap::new_unsafe(&transaction_metric_entries) };
        let commit_info_fields = vec![StructField::nullable("connectorField", DataType::STRING)];
        let commit_info_schema = EngineSchema {
            schema: &commit_info_fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };

        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_correlation_id(
                builder,
                ffi_str("update-correlation"),
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_operation_parameters(
                builder,
                &parameters,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_operation_metrics(
                builder,
                &builder_metrics,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_commit_info(
                builder,
                commit_info_engine_data("builder"),
                &commit_info_schema,
                engine.shallow_copy(),
            )
        });
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_domain_metadata(
                builder,
                ffi_str("connector.domain"),
                ffi_str("{}"),
                engine.shallow_copy(),
            )
        });
        let added_fields = vec![StructField::nullable("added", DataType::LONG)];
        let added_field = EngineSchema {
            schema: &added_fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_add_column(builder, &added_field, engine.shallow_copy())
        });
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_operation_metrics(
                txn,
                &transaction_metrics,
                engine.shallow_copy(),
            )
        });
        let txn = ok_or_panic(unsafe {
            update_table_txn_with_commit_info(
                txn,
                commit_info_engine_data("transaction"),
                &commit_info_schema,
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let commit_info = read_commit_info_action(&store, &table_url, 1).await;
        assert_eq!(commit_info["commitInfo"]["operation"], "CUSTOM");
        assert_eq!(
            commit_info["commitInfo"]["operationParameters"]["key"],
            "parameter"
        );
        assert!(commit_info["commitInfo"]["operationParameters"]["nullParameter"].is_null());
        assert_eq!(
            commit_info["commitInfo"]["operationMetrics"]["key"],
            "transaction"
        );
        assert!(commit_info["commitInfo"]["operationMetrics"]["nullMetric"].is_null());
        assert_eq!(commit_info["commitInfo"]["connectorField"], "transaction");
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[test]
    fn create_table_builder_rejects_duplicate_operation_parameter_keys() {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_builder_duplicate_parameters", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let entries = [
            FfiNullableStringMapEntry {
                key: ffi_str("duplicate"),
                value: OptionalValue::Some(ffi_str("first")),
            },
            FfiNullableStringMapEntry {
                key: ffi_str("duplicate"),
                value: OptionalValue::Some(ffi_str("second")),
            },
        ];
        let values = unsafe { FfiNullableStringMap::new_unsafe(&entries) };

        assert_extern_result_error_contains(
            unsafe {
                create_table_txn_builder_with_operation_parameters(
                    builder,
                    &values,
                    engine.shallow_copy(),
                )
            },
            FFIKernelError::GenericError,
            "duplicate map key: duplicate",
        );
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn update_table_builder_accepts_empty_operation_parameter_key() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_builder_empty_parameter", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        let entries = [FfiNullableStringMapEntry {
            key: ffi_str(""),
            value: OptionalValue::Some(ffi_str("value")),
        }];
        let values = unsafe { FfiNullableStringMap::new_unsafe(&entries) };

        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_operation_parameters(
                builder,
                &values,
                engine.shallow_copy(),
            )
        });
        unsafe {
            free_update_table_txn_builder(builder);
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn commit_info_builder_setters_consume_inputs_on_schema_error() -> KernelResult<()> {
        let invalid_schema = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_invalid_schema_not_struct,
        };

        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_builder_invalid_commit_info", None);
        let (_table_path, create_engine, create_builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        assert_extern_result_error_contains(
            unsafe {
                create_table_txn_builder_with_commit_info(
                    create_builder,
                    commit_info_engine_data("create"),
                    &invalid_schema,
                    create_engine.shallow_copy(),
                )
            },
            FFIKernelError::SchemaError,
            "Final returned id was not a struct",
        );
        unsafe { free_engine(create_engine) };

        let (table_url, _store, update_engine) =
            setup_domain_metadata_table("test_update_builder_invalid_commit_info", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), update_engine.shallow_copy()) };
        let update_builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                update_engine.shallow_copy(),
            ))
        };
        assert_extern_result_error_contains(
            unsafe {
                update_table_txn_builder_with_commit_info(
                    update_builder,
                    commit_info_engine_data("update"),
                    &invalid_schema,
                    update_engine.shallow_copy(),
                )
            },
            FFIKernelError::SchemaError,
            "Final returned id was not a struct",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(update_engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn commit_info_transaction_setters_consume_inputs_on_schema_error() -> KernelResult<()> {
        let invalid_schema = EngineSchema {
            schema: std::ptr::null_mut(),
            visitor: visit_invalid_schema_not_struct,
        };

        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_txn_invalid_commit_info", None);
        let (_table_path, create_engine, create_builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let create_txn = ok_or_panic(unsafe {
            create_table_txn_builder_build(create_builder, create_engine.shallow_copy())
        });
        assert_extern_result_error_contains(
            unsafe {
                create_table_txn_with_commit_info(
                    create_txn,
                    commit_info_engine_data("create"),
                    &invalid_schema,
                    create_engine.shallow_copy(),
                )
            },
            FFIKernelError::SchemaError,
            "Final returned id was not a struct",
        );
        unsafe { free_engine(create_engine) };

        let (table_url, _store, update_engine) =
            setup_domain_metadata_table("test_update_txn_invalid_commit_info", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), update_engine.shallow_copy()) };
        let update_builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                update_engine.shallow_copy(),
            ))
        };
        let update_txn = ok_or_panic(unsafe {
            update_table_txn_builder_build(update_builder, update_engine.shallow_copy())
        });
        assert_extern_result_error_contains(
            unsafe {
                update_table_txn_with_commit_info(
                    update_txn,
                    commit_info_engine_data("update"),
                    &invalid_schema,
                    update_engine.shallow_copy(),
                )
            },
            FFIKernelError::SchemaError,
            "Final returned id was not a struct",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(update_engine);
        }
        Ok(())
    }

    #[rstest]
    #[case::zero(0)]
    #[case::two(2)]
    #[tokio::test]
    async fn update_table_add_column_requires_exactly_one_field(
        #[case] field_count: usize,
        #[values(false, true)] nested: bool,
    ) -> KernelResult<()> {
        let table_name = format!("test_update_add_column_{field_count}_{nested}");
        let (table_url, _store, engine) = setup_domain_metadata_table(&table_name, false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        let fields = (0..field_count)
            .map(|index| StructField::nullable(format!("field_{index}"), DataType::INTEGER))
            .collect::<Vec<_>>();
        let schema = EngineSchema {
            schema: &fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };
        let parent_parts = [ffi_str("id")];
        let parent = FfiColumnName {
            path: unsafe { FfiStringArray::new_unsafe(&parent_parts) },
        };
        let result = if nested {
            unsafe {
                update_table_txn_builder_add_column_at(
                    builder,
                    &parent,
                    &schema,
                    engine.shallow_copy(),
                )
            }
        } else {
            unsafe { update_table_txn_builder_add_column(builder, &schema, engine.shallow_copy()) }
        };

        assert_extern_result_error_with_message(
            result,
            FFIKernelError::InvalidTransactionStateError,
            Some("Invalid transaction state: add-column schema must contain exactly one field"),
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[derive(Debug)]
    enum InvalidUpdateIntent {
        EmptyCustomOperation,
        ReservedCustomOperation,
        BlindAppendWithoutDataChange,
        BlindAppendWithSchemaChange,
        AlterTableWithDataChange,
    }

    #[rstest]
    #[case::empty_custom(
        InvalidUpdateIntent::EmptyCustomOperation,
        "custom operation name cannot be empty"
    )]
    #[case::reserved_custom(
        InvalidUpdateIntent::ReservedCustomOperation,
        "custom operation name 'WRITE' is reserved"
    )]
    #[case::blind_without_data_change(
        InvalidUpdateIntent::BlindAppendWithoutDataChange,
        "blind append requires data_change to be true"
    )]
    #[case::blind_with_schema_change(
        InvalidUpdateIntent::BlindAppendWithSchemaChange,
        "blind append cannot include schema changes"
    )]
    #[case::alter_with_data_change(
        InvalidUpdateIntent::AlterTableWithDataChange,
        "ALTER TABLE requires data_change to be false"
    )]
    #[tokio::test]
    async fn invalid_update_table_intent_maps_through_ffi(
        #[case] intent: InvalidUpdateIntent,
        #[case] expected: &str,
        #[values(false, true)] custom_committer: bool,
    ) -> KernelResult<()> {
        let table_name = format!("test_invalid_update_intent_{intent:?}").to_lowercase();
        let (table_url, _store, engine) = setup_domain_metadata_table(&table_name, false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let snapshot_arc = unsafe { snapshot.clone_as_arc() };
        let builder = match intent {
            InvalidUpdateIntent::EmptyCustomOperation => ok_or_panic(unsafe {
                new_update_table_txn_builder_with_custom_operation(
                    snapshot.shallow_copy(),
                    ffi_str(""),
                    ffi_str("test-engine/1.0"),
                    true,
                    engine.shallow_copy(),
                )
            }),
            InvalidUpdateIntent::ReservedCustomOperation => ok_or_panic(unsafe {
                new_update_table_txn_builder_with_custom_operation(
                    snapshot.shallow_copy(),
                    ffi_str("WRITE"),
                    ffi_str("test-engine/1.0"),
                    true,
                    engine.shallow_copy(),
                )
            }),
            InvalidUpdateIntent::BlindAppendWithoutDataChange => {
                let builder = unsafe {
                    ok_or_panic(new_update_table_txn_builder(
                        snapshot.shallow_copy(),
                        KernelUpdateTableOperation::Write,
                        ffi_str("test-engine/1.0"),
                        false,
                        engine.shallow_copy(),
                    ))
                };
                unsafe { update_table_txn_builder_with_blind_append(builder) }
            }
            InvalidUpdateIntent::BlindAppendWithSchemaChange
            | InvalidUpdateIntent::AlterTableWithDataChange => {
                let operation = if matches!(intent, InvalidUpdateIntent::AlterTableWithDataChange) {
                    KernelUpdateTableOperation::AlterTable
                } else {
                    KernelUpdateTableOperation::Write
                };
                let builder = unsafe {
                    ok_or_panic(new_update_table_txn_builder(
                        snapshot.shallow_copy(),
                        operation,
                        ffi_str("test-engine/1.0"),
                        true,
                        engine.shallow_copy(),
                    ))
                };
                let fields = vec![StructField::nullable("added", DataType::INTEGER)];
                let field = EngineSchema {
                    schema: &fields as *const Vec<StructField> as *mut c_void,
                    visitor: visit_test_schema,
                };
                let builder = ok_or_panic(unsafe {
                    update_table_txn_builder_add_column(builder, &field, engine.shallow_copy())
                });
                if matches!(intent, InvalidUpdateIntent::BlindAppendWithSchemaChange) {
                    unsafe { update_table_txn_builder_with_blind_append(builder) }
                } else {
                    builder
                }
            }
        };

        let snapshot_ref_count = Arc::strong_count(&snapshot_arc);
        let drops = Arc::new(AtomicUsize::new(0));
        let result = if custom_committer {
            let committer: Box<dyn Committer> = Box::new(DropTrackingCommitter(Arc::clone(&drops)));
            unsafe {
                update_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    committer.into(),
                )
            }
        } else {
            unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) }
        };
        assert_extern_result_error_contains(
            result,
            FFIKernelError::InvalidTransactionStateError,
            expected,
        );
        assert_eq!(drops.load(Ordering::SeqCst), usize::from(custom_committer));
        assert_eq!(Arc::strong_count(&snapshot_arc), snapshot_ref_count - 1,);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[rstest]
    #[tokio::test]
    async fn update_table_blind_append_commits_expected_flag(
        #[values(false, true)] blind_append: bool,
        #[values(false, true)] custom_committer: bool,
    ) -> KernelResult<()> {
        let (table_url, store, engine) =
            setup_domain_metadata_table("test_update_blind_append", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        unsafe { free_snapshot(snapshot) };
        let builder = if blind_append {
            unsafe { update_table_txn_builder_with_blind_append(builder) }
        } else {
            builder
        };
        let txn = if custom_committer {
            let committer: Box<dyn Committer> = Box::new(FileSystemCommitter::new());
            ok_or_panic(unsafe {
                update_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    committer.into(),
                )
            })
        } else {
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) })
        };

        let metadata_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() }
            .as_ref()
            .try_into_arrow()?;
        let file_info = create_file_metadata("file.parquet", 1, 2, metadata_schema)?;
        let metadata = ok_or_panic(unsafe {
            get_engine_data(file_info.array, &file_info.schema, &TEST_ERROR_ALLOCATORS)
        });
        unsafe { update_table_txn_add_files(txn.shallow_copy(), metadata) };

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let commit_info = read_commit_info_action(&store, &table_url, 1).await;
        if blind_append {
            assert_eq!(commit_info["commitInfo"]["isBlindAppend"], true);
        } else {
            assert!(commit_info["commitInfo"].get("isBlindAppend").is_none());
        }

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn update_table_build_error_drops_consumed_custom_committer() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_build_error_drops_committer", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = ok_or_panic(unsafe {
            new_update_table_txn_builder_with_custom_operation(
                snapshot.shallow_copy(),
                ffi_str(""),
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            )
        });
        let drops = Arc::new(AtomicUsize::new(0));
        let committer: Box<dyn Committer> = Box::new(DropTrackingCommitter(Arc::clone(&drops)));

        assert_extern_result_error_contains(
            unsafe {
                update_table_txn_builder_build_with_committer(
                    builder,
                    engine.shallow_copy(),
                    committer.into(),
                )
            },
            FFIKernelError::InvalidTransactionStateError,
            "custom operation name cannot be empty",
        );
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[rstest]
    #[case::custom_operation(true, true)]
    #[case::custom_engine_info(true, false)]
    #[case::typed_engine_info(false, false)]
    #[tokio::test]
    async fn update_table_constructor_rejects_invalid_utf8_without_retaining_snapshot(
        #[case] custom_operation: bool,
        #[case] invalid_operation: bool,
    ) {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_custom_operation_invalid_utf8", false)
                .await
                .unwrap();
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let snapshot_arc = unsafe { snapshot.clone_as_arc() };
        let snapshot_ref_count = Arc::strong_count(&snapshot_arc);
        let invalid_utf8 = [0xffu8];
        let invalid_string = || KernelStringSlice {
            ptr: invalid_utf8.as_ptr().cast(),
            len: invalid_utf8.len(),
        };
        let operation = if invalid_operation {
            invalid_string()
        } else {
            ffi_str("CUSTOM")
        };
        let engine_info = if invalid_operation {
            ffi_str("test-engine/1.0")
        } else {
            invalid_string()
        };

        assert_extern_result_error_contains(
            unsafe {
                if custom_operation {
                    new_update_table_txn_builder_with_custom_operation(
                        snapshot.shallow_copy(),
                        operation,
                        engine_info,
                        true,
                        engine.shallow_copy(),
                    )
                } else {
                    new_update_table_txn_builder(
                        snapshot.shallow_copy(),
                        KernelUpdateTableOperation::Write,
                        engine_info,
                        true,
                        engine.shallow_copy(),
                    )
                }
            },
            FFIKernelError::Utf8Error,
            "invalid utf-8",
        );
        assert_eq!(Arc::strong_count(&snapshot_arc), snapshot_ref_count);
        assert_eq!(snapshot_arc.version(), 0);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    #[rstest]
    #[case::typed(false, "WRITE")]
    #[case::custom(true, "CUSTOM")]
    #[tokio::test]
    async fn update_table_constructor_preserves_intent_after_inputs_are_dropped(
        #[case] custom_operation: bool,
        #[case] expected_operation: &str,
        #[values(false, true)] data_change: bool,
    ) {
        let (table_url, store, engine) =
            setup_domain_metadata_table("test_constructor_intent", false)
                .await
                .unwrap();
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let operation = "CUSTOM".to_string();
        let engine_info = "constructor-engine/1.0".to_string();
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let builder = ok_or_panic(unsafe {
            if custom_operation {
                new_update_table_txn_builder_with_custom_operation(
                    snapshot.shallow_copy(),
                    ffi_str(&operation),
                    ffi_str(&engine_info),
                    data_change,
                    engine.shallow_copy(),
                )
            } else {
                new_update_table_txn_builder(
                    snapshot.shallow_copy(),
                    KernelUpdateTableOperation::Write,
                    ffi_str(&engine_info),
                    data_change,
                    engine.shallow_copy(),
                )
            }
        });
        drop(operation);
        drop(engine_info);
        unsafe { free_snapshot(snapshot) };

        let transaction =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed =
            ok_or_panic(unsafe { update_table_txn_commit(transaction, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let commit_info = read_commit_info_action(&store, &table_url, 1).await;
        assert_eq!(commit_info["commitInfo"]["operation"], expected_operation);
        assert_eq!(
            commit_info["commitInfo"]["engineInfo"],
            "constructor-engine/1.0"
        );
        let metrics = reporter
            .events()
            .into_iter()
            .find_map(|event| match event {
                MetricEvent::TransactionCommitSuccess(metrics) => Some(metrics),
                _ => None,
            })
            .expect("update-table commit metrics");
        assert_eq!(metrics.data_change, data_change);
        assert_eq!(metrics.num_add_files, 0);
        assert_eq!(metrics.num_remove_files, 0);
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case(KernelUpdateTableOperation::Write, "WRITE")]
    #[case(KernelUpdateTableOperation::StreamingUpdate, "STREAMING UPDATE")]
    #[case(KernelUpdateTableOperation::Delete, "DELETE")]
    #[case(KernelUpdateTableOperation::Update, "UPDATE")]
    #[case(KernelUpdateTableOperation::Merge, "MERGE")]
    #[case(KernelUpdateTableOperation::Optimize, "OPTIMIZE")]
    #[case(KernelUpdateTableOperation::Reorg, "REORG")]
    #[tokio::test]
    async fn update_table_operation_variants_commit_expected_history_name(
        #[case] operation: KernelUpdateTableOperation,
        #[case] expected: &str,
    ) -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_builder_operation", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                operation,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        let commit_info = read_commit_info_action(&_store, &table_url, 1).await;
        assert_eq!(commit_info["commitInfo"]["operation"], expected);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn alter_table_operation_without_schema_change_is_rejected() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_alter_requires_schema_change", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        assert_extern_result_error_contains(
            unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) },
            FFIKernelError::InvalidTransactionStateError,
            "ALTER TABLE requires at least one table change",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn update_table_builder_adds_table_properties_via_ffi() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_builder_add_property", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        let owner_key = "app.owner";
        let owner_value = "kernel";
        let interval_key = "DELTA.checkpointInterval";
        let interval_value = "7";
        let properties = [
            FfiStringMapEntry {
                key: kernel_string_slice!(owner_key),
                value: kernel_string_slice!(owner_value),
            },
            FfiStringMapEntry {
                key: kernel_string_slice!(interval_key),
                value: kernel_string_slice!(interval_value),
            },
        ];
        let properties = unsafe { FfiStringMap::new_unsafe(&properties) };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_table_properties_added(
                builder,
                &properties,
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);

        let reloaded =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let props = unsafe { reloaded.as_ref() }.table_properties();
        assert_eq!(
            props
                .unknown_properties
                .get("app.owner")
                .map(String::as_str),
            Some("kernel")
        );
        assert_eq!(props.checkpoint_interval.map(|v| v.get()), Some(7));
        unsafe {
            free_snapshot(reloaded);
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn update_table_builder_rejects_feature_enabling_property_via_ffi() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_builder_reject_property", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        let key = "delta.enableChangeDataFeed";
        let value = "true";
        let properties = [FfiStringMapEntry {
            key: kernel_string_slice!(key),
            value: kernel_string_slice!(value),
        }];
        let properties = unsafe { FfiStringMap::new_unsafe(&properties) };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_table_properties_added(
                builder,
                &properties,
                engine.shallow_copy(),
            )
        });
        assert_extern_result_error_contains(
            unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) },
            FFIKernelError::InvalidTransactionStateError,
            "Cannot modify the table property",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn update_table_builder_removes_table_properties_via_ffi() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_builder_remove_property", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        let owner_key = "app.owner";
        let owner_value = "kernel";
        let properties = [FfiStringMapEntry {
            key: kernel_string_slice!(owner_key),
            value: kernel_string_slice!(owner_value),
        }];
        let properties = unsafe { FfiStringMap::new_unsafe(&properties) };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_table_properties_added(
                builder,
                &properties,
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 1);
        unsafe { free_snapshot(snapshot) };

        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };
        let keys = [kernel_string_slice!(owner_key)];
        let keys = unsafe { FfiStringArray::new_unsafe(&keys) };
        let builder = ok_or_panic(unsafe {
            update_table_txn_builder_with_table_properties_removed(
                builder,
                keys,
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        assert_eq!(unsafe { version_and_free(committed) }, 2);

        let reloaded =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let props = unsafe { reloaded.as_ref() }.table_properties();
        assert!(!props.unknown_properties.contains_key("app.owner"));
        unsafe {
            free_snapshot(reloaded);
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn update_table_commit_conflict_is_reported_through_ffi() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_commit_conflict", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let first = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        let first =
            ok_or_panic(unsafe { update_table_txn_builder_build(first, engine.shallow_copy()) });
        let second = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        let second =
            ok_or_panic(unsafe { update_table_txn_builder_build(second, engine.shallow_copy()) });

        let committed =
            ok_or_panic(unsafe { update_table_txn_commit(first, engine.shallow_copy()) });
        unsafe { free_committed_transaction(committed) };
        assert_extern_result_error_contains(
            unsafe { update_table_txn_commit(second, engine.shallow_copy()) },
            FFIKernelError::GenericError,
            "commit conflict at version 1",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[tokio::test]
    async fn update_table_retryable_error_is_reported_through_ffi() -> KernelResult<()> {
        let (table_url, _store, engine) =
            setup_domain_metadata_table("test_update_retryable_error", false).await?;
        let snapshot =
            unsafe { build_snapshot(ffi_str(table_url.as_str()), engine.shallow_copy()) };
        let builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot.shallow_copy(),
                KernelUpdateTableOperation::Write,
                ffi_str("test-engine/1.0"),
                true,
                engine.shallow_copy(),
            ))
        };
        let committer: Box<dyn Committer> = Box::new(IoErrorCommitter);
        let txn = ok_or_panic(unsafe {
            update_table_txn_builder_build_with_committer(
                builder,
                engine.shallow_copy(),
                committer.into(),
            )
        });
        assert_extern_result_error_contains(
            unsafe { update_table_txn_commit(txn, engine.shallow_copy()) },
            FFIKernelError::UnsupportedError,
            "retryable transaction not supported in FFI",
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn root_manifest_file_meta(manifest_path: &str) -> FileMeta {
        FileMeta {
            path: kernel_string_slice!(manifest_path),
            last_modified: 0,
            size: 1024,
        }
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::feature_enabled(true)]
    #[case::feature_disabled(false)]
    #[tokio::test]
    async fn test_with_root_manifest_file_commit(
        #[case] feature_enabled: bool,
    ) -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_root_manifest_file", None);
        let schema = schema_ref! { nullable "id": INTEGER };
        let mut reader_features = vec!["columnMapping", "deletionVectors"];
        let mut writer_features = vec![
            "columnMapping",
            "deletionVectors",
            "rowTracking",
            "domainMetadata",
            "inCommitTimestamp",
        ];
        if feature_enabled {
            reader_features.push("adaptiveMetadata-preview");
            writer_features.push("adaptiveMetadata-preview");
        }
        test_utils::create_table_with_column_mapping_mode(
            store.clone(),
            table_url.clone(),
            schema,
            &[],
            true,
            reader_features,
            writer_features,
            "id",
        )
        .await?;

        let engine = engine_handle_for_store(Arc::clone(&store));
        let table_path = table_url.to_string();
        let txn = unsafe {
            build_update_transaction(
                &table_path,
                &engine,
                true,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let manifest_path = table_url.join("metadata/root-v1.parquet")?.to_string();
        let file = root_manifest_file_meta(&manifest_path);
        let staged =
            unsafe { update_table_txn_with_root_manifest_file(txn, &file, engine.shallow_copy()) };

        if feature_enabled {
            let txn = ok_or_panic(staged);
            let committed =
                ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
            assert_eq!(unsafe { version_and_free(committed) }, 1);
        } else {
            assert_extern_result_error_with_message(
                staged,
                FFIKernelError::UnsupportedError,
                Some(
                    "Unsupported: root manifest file commit requires the \
                     adaptiveMetadata-preview feature",
                ),
            );
        }

        unsafe { free_engine(engine) };
        Ok(())
    }

    /// Reads the v0 commit file (`_delta_log/00..00.json`) of a freshly created table.
    async fn read_v0_commit(store: &Arc<DynObjectStore>, table_url: &Url) -> String {
        let path = table_url
            .join("_delta_log/00000000000000000000.json")
            .expect("valid commit url");
        let path = Path::from_url_path(path.path()).expect("valid object store path");
        let bytes = store
            .get(&path)
            .await
            .expect("v0 commit file should exist")
            .bytes()
            .await
            .expect("v0 commit body");
        String::from_utf8(bytes.to_vec()).expect("v0 commit is utf-8")
    }

    #[tokio::test]
    async fn test_create_table_with_clustering_columns() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("name", DataType::STRING),
            ],
        );

        let col = "id";
        let path = [kernel_string_slice!(col)];
        let columns = [FfiColumnName {
            path: unsafe { FfiStringArray::new_unsafe(&path) },
        }];
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_clustering_columns(
                builder,
                FfiColumnNameArray::new_unsafe(&columns),
                engine.shallow_copy(),
            )
        });
        build_and_commit(builder, &engine);

        // A clustered create records the `delta.clustering` domain metadata (listing the
        // clustering columns, JSON-escaped inside the configuration string) and adds the
        // `clustering` writer feature to the protocol.
        let log = read_v0_commit(&store, &table_url).await;
        assert!(
            log.contains("delta.clustering"),
            "missing clustering domain metadata: {log}"
        );
        assert!(
            log.contains("clusteringColumns") && log.contains(r#"[[\"id\"]]"#),
            "missing clustering columns: {log}"
        );
        assert!(
            log.contains(r#""clustering""#),
            "missing clustering writer feature: {log}"
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_create_table_with_clustering_column_paths(
        #[case] column_mapping: bool,
        #[values(false, true)] empty_columns: bool,
    ) -> delta_kernel::Result<()> {
        let (store, test_engine, table_url) =
            test_utils::engine_store_setup("clustering_paths", None);
        let engine = engine_handle_for_store(Arc::clone(&store));
        let schema = schema_ref! {
            nullable "parent": { nullable "child": STRING },
            nullable "parent.child": INTEGER,
            nullable "grandgrandparent": {
                nullable "grandparent": { nullable "parent": { nullable "child": STRING } },
            },
        };
        let mut builder = create_table(&table_url, schema, "test-engine/1.0", false)
            .with_data_layout(DataLayout::partitioned(["parent.child"]));
        if column_mapping {
            builder = builder.with_table_properties([("delta.columnMapping.mode", "name")]);
        }
        // Drop every input allocation before build so Miri can detect retained pointers.
        let builder = {
            let names = [
                "parent",
                "child",
                "parent.child",
                "grandgrandparent",
                "grandparent",
            ]
            .map(String::from);
            let parent_path = Box::new([ffi_str(&names[0]), ffi_str(&names[1])]);
            let literal_path = Box::new([ffi_str(&names[2])]);
            let deep_path = Box::new([
                ffi_str(&names[3]),
                ffi_str(&names[4]),
                ffi_str(&names[0]),
                ffi_str(&names[1]),
            ]);
            let columns = Box::new([
                FfiColumnName {
                    path: unsafe { FfiStringArray::new_unsafe(parent_path.as_slice()) },
                },
                FfiColumnName {
                    path: unsafe { FfiStringArray::new_unsafe(literal_path.as_slice()) },
                },
                FfiColumnName {
                    path: unsafe { FfiStringArray::new_unsafe(deep_path.as_slice()) },
                },
            ]);
            ok_or_panic(unsafe {
                create_table_txn_builder_with_clustering_columns(
                    Box::new(builder).into(),
                    if empty_columns {
                        FfiColumnNameArray::empty()
                    } else {
                        FfiColumnNameArray::new_unsafe(columns.as_slice())
                    },
                    engine.shallow_copy(),
                )
            })
        };
        build_and_commit(builder, &engine);
        let snapshot = Snapshot::builder_for(table_url).build(&test_engine)?;
        let infos = snapshot
            .reader()
            .get_clustering_column_infos(&test_engine)?
            .unwrap();
        if empty_columns {
            assert!(infos.is_empty());
        } else {
            assert_eq!(infos.len(), 3);
            assert_eq!(
                infos[0].logical_column,
                ColumnName::new(["parent", "child"])
            );
            assert_eq!(infos[1].logical_column, ColumnName::new(["parent.child"]));
            assert_eq!(
                infos[2].logical_column,
                ColumnName::new(["grandgrandparent", "grandparent", "parent", "child"])
            );
            assert_eq!(infos[0].data_type, DataType::STRING);
            assert_eq!(infos[1].data_type, DataType::INTEGER);
        }
        for info in &infos {
            assert_eq!(info.physical_column != info.logical_column, column_mapping);
        }
        assert!(
            snapshot
                .table_configuration()
                .logical_partition_columns()
                .is_empty()
        );
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[rstest]
    #[case::empty_path(vec![vec![]], "Column path cannot be empty", None)]
    #[case::empty_segment(vec![vec![""]], "field '' not found in schema", None)]
    #[case::missing_column(vec![vec!["missing"]], "field 'missing' not found in schema", None)]
    #[case::duplicate_column(
        vec![vec!["id"], vec!["id"]],
        "Found duplicate column(s): id. The duplicate was found in CLUSTER BY.",
        Some("DELTA_DUPLICATE_COLUMNS_FOUND.CLUSTER_BY"),
    )]
    #[case::dotted_not_split(
        vec![vec!["parent.child"]],
        "field 'parent.child' not found in schema", None,
    )]
    #[case::missing_nested_field(
        vec![vec!["parent", "missing"]],
        "field 'missing' not found in schema", None,
    )]
    #[case::traverse_primitive(
        vec![vec!["id", "child"]],
        "intermediate field 'id' is not a struct or `file` type", None,
    )]
    #[case::struct_as_leaf(
        vec![vec!["parent"]],
        "CLUSTER BY is not supported because the following column(s): \
         parent : struct<child: string> don't support data skipping.",
        Some("DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED"),
    )]
    #[case::duplicate_nested_path(
        vec![vec!["parent", "child"], vec!["parent", "child"]],
        "Found duplicate column(s): parent.child. The duplicate was found in CLUSTER BY.",
        Some("DELTA_DUPLICATE_COLUMNS_FOUND.CLUSTER_BY"),
    )]
    fn test_create_table_clustering_column_paths_validate_at_build(
        #[case] paths: Vec<Vec<&str>>,
        #[case] expected_message: &str,
        #[case] condition: Option<&str>,
    ) {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("clustering_paths", None);
        let engine = engine_handle_for_store(Arc::clone(&store));
        let schema = schema_ref! {
            nullable "id": INTEGER,
            nullable "parent": { nullable "child": STRING },
        };
        let builder = create_table(&table_url, schema, "test-engine/1.0", false);
        let paths: Vec<Vec<_>> = paths
            .iter()
            .map(|path| path.iter().map(|part| ffi_str(part)).collect())
            .collect();
        let columns: Vec<_> = paths
            .iter()
            .map(|path| FfiColumnName {
                path: if path.is_empty() {
                    FfiStringArray::empty()
                } else {
                    unsafe { FfiStringArray::new_unsafe(path) }
                },
            })
            .collect();
        let columns = if columns.is_empty() {
            FfiColumnNameArray::empty()
        } else {
            unsafe { FfiColumnNameArray::new_unsafe(&columns) }
        };
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_clustering_columns(
                Box::new(builder).into(),
                columns,
                engine.shallow_copy(),
            )
        });
        let result = unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) };
        match condition {
            Some(condition) => {
                assert_extern_result_delta_error(result, condition, expected_message)
            }
            None => assert_extern_result_error_contains(
                result,
                FFIKernelError::GenericError,
                expected_message,
            ),
        }
        unsafe { free_engine(engine) };
    }

    #[rstest]
    #[case::null_array(true, false)]
    #[case::null_path(false, false)]
    #[case::invalid_utf8(false, true)]
    fn test_create_table_clustering_column_paths_reject_malformed_input(
        #[case] null_array: bool,
        #[case] invalid_utf8: bool,
    ) {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("clustering_paths", None);
        let (_, engine, builder) = create_table_txn_builder(
            false,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let invalid_bytes = [0xff];
        let path = [KernelStringSlice {
            ptr: invalid_bytes.as_ptr().cast(),
            len: invalid_bytes.len(),
        }];
        let columns = [FfiColumnName {
            path: if invalid_utf8 {
                unsafe { FfiStringArray::new_unsafe(&path) }
            } else {
                FfiStringArray {
                    ptr: std::ptr::null(),
                    len: 1,
                }
            },
        }];
        let columns = if null_array {
            FfiColumnNameArray {
                ptr: std::ptr::null(),
                len: 1,
            }
        } else {
            unsafe { FfiColumnNameArray::new_unsafe(&columns) }
        };
        let result = unsafe {
            create_table_txn_builder_with_clustering_columns(
                builder,
                columns,
                engine.shallow_copy(),
            )
        };
        assert_extern_result_error_with_message(
            result,
            if invalid_utf8 {
                FFIKernelError::Utf8Error
            } else {
                FFIKernelError::GenericError
            },
            None,
        );
        // The setter consumes the builder on error; Miri checks its release.
        unsafe { free_engine(engine) };
    }

    #[tokio::test]
    async fn test_create_table_with_partition_columns() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        // Partitioning requires at least one non-partition column, so partition on `date`
        // while keeping `id` as data.
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("date", DataType::STRING),
            ],
        );

        let col = "date";
        let columns = [kernel_string_slice!(col)];
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_partition_columns(
                builder,
                columns.as_ptr(),
                columns.len(),
                engine.shallow_copy(),
            )
        });
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });

        let partition_values = partition_value_map_new();
        let value = "2024-01-01";
        assert!(ok_or_panic(unsafe {
            partition_value_map_insert_string(
                partition_values.shallow_copy(),
                kernel_string_slice!(col),
                kernel_string_slice!(value),
                engine.shallow_copy(),
            )
        }));
        let write_context = ok_or_panic(unsafe {
            create_table_txn_get_partitioned_write_context(
                txn.shallow_copy(),
                partition_values,
                engine.shallow_copy(),
            )
        });
        let write_dir = recover_string(
            unsafe { get_write_dir(write_context.shallow_copy(), allocate_str) }.unwrap(),
        );
        assert!(write_dir.ends_with("date=2024-01-01/"), "{write_dir}");
        unsafe { free_write_context(write_context) };

        let missing_partition_value = unsafe {
            create_table_txn_get_partitioned_write_context(
                txn.shallow_copy(),
                partition_value_map_new(),
                engine.shallow_copy(),
            )
        };
        assert_extern_result_error_with_message(
            missing_partition_value,
            FFIKernelError::UnknownError,
            Some("Invalid partition values: missing partition column 'date'. Provided: []"),
        );

        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        let version = unsafe { version_and_free(committed) };
        assert_eq!(version, 0);

        // A partitioned create records the partition columns in the table metadata.
        let log = read_v0_commit(&store, &table_url).await;
        assert!(
            log.contains(r#""partitionColumns":["date"]"#),
            "missing partitionColumns in metadata: {log}"
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_create_table_with_multiple_clustering_columns() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("name", DataType::STRING),
            ],
        );

        // Two columns: order must be preserved in the serialized clustering domain metadata.
        let c0 = "id";
        let c1 = "name";
        let path0 = [kernel_string_slice!(c0)];
        let path1 = [kernel_string_slice!(c1)];
        let columns = [
            FfiColumnName {
                path: unsafe { FfiStringArray::new_unsafe(&path0) },
            },
            FfiColumnName {
                path: unsafe { FfiStringArray::new_unsafe(&path1) },
            },
        ];
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_clustering_columns(
                builder,
                FfiColumnNameArray::new_unsafe(&columns),
                engine.shallow_copy(),
            )
        });
        build_and_commit(builder, &engine);

        let log = read_v0_commit(&store, &table_url).await;
        assert!(
            log.contains(r#"[[\"id\"],[\"name\"]]"#),
            "clustering column order not preserved: {log}"
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_create_table_data_layout_last_call_wins() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("date", DataType::STRING),
            ],
        );

        // Set clustering, then partition: the layouts are mutually exclusive and the last call
        // wins, so the committed table must be partitioned with no clustering domain metadata.
        let c_col = "id";
        let c_path = [kernel_string_slice!(c_col)];
        let c_cols = [FfiColumnName {
            path: unsafe { FfiStringArray::new_unsafe(&c_path) },
        }];
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_clustering_columns(
                builder,
                FfiColumnNameArray::new_unsafe(&c_cols),
                engine.shallow_copy(),
            )
        });
        let p_col = "date";
        let p_cols = [kernel_string_slice!(p_col)];
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_partition_columns(
                builder,
                p_cols.as_ptr(),
                p_cols.len(),
                engine.shallow_copy(),
            )
        });
        build_and_commit(builder, &engine);

        let log = read_v0_commit(&store, &table_url).await;
        assert!(
            log.contains(r#""partitionColumns":["date"]"#),
            "partition layout should win: {log}"
        );
        assert!(
            !log.contains("delta.clustering"),
            "stale clustering layout leaked: {log}"
        );

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[test]
    fn test_collect_create_table_columns_empty_is_null_safe() {
        // num_columns == 0 must short-circuit before from_raw_parts, so a null pointer is sound.
        let columns = unsafe { collect_create_table_columns(std::ptr::null(), 0) };
        assert_eq!(columns.unwrap(), Vec::<String>::new());
    }

    #[test]
    fn test_with_data_layout_impl_propagates_column_error() {
        // A column-collection error must short-circuit the shared lowering and drop the consumed
        // builder, never producing a layout or a dangling handle.
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (_table_path, engine, builder_handle) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let builder = unsafe { *builder_handle.into_inner() };
        let layout: KernelResult<DataLayout> =
            Err(delta_kernel::KernelError::generic("bad column"));
        let result = create_table_txn_builder_with_data_layout_impl(builder, layout);
        assert!(result.is_err());
        unsafe { free_engine(engine) };
    }

    /// CREATE TABLE: the committed transaction must expose a post-commit snapshot at version 0
    /// without re-listing the log.
    #[tokio::test]
    async fn test_post_commit_snapshot_create_table() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );

        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });

        assert_eq!(unsafe { committed_transaction_version(&committed) }, 0);

        let snap = match unsafe { committed_transaction_post_commit_snapshot(&committed) } {
            OptionalValue::Some(snap) => snap,
            OptionalValue::None => {
                panic!("create_table commit should produce a post-commit snapshot")
            }
        };
        assert_eq!(unsafe { version(snap.shallow_copy()) }, 0);

        unsafe { free_snapshot(snap) };
        unsafe { free_committed_transaction(committed) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    /// Existing-table commit: the committed transaction's post-commit snapshot must be at the
    /// just-committed version. Also verifies that calling the accessor a second time yields an
    /// independent handle (Arc clone).
    #[tokio::test]
    async fn test_post_commit_snapshot_existing_table() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_post_commit_existing", None);
        // create_table_with_one_file commits v0 (create) and v1 (file add).
        let (table_path, engine) = create_table_with_one_file(&store, &table_url).await?;

        // Blind no-op commit on top of v1 -> v2.
        let txn = unsafe {
            build_update_transaction(
                &table_path,
                &engine,
                false,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        let v = unsafe { committed_transaction_version(&committed) };
        assert_eq!(v, 2);

        let snap = match unsafe { committed_transaction_post_commit_snapshot(&committed) } {
            OptionalValue::Some(snap) => snap,
            OptionalValue::None => {
                panic!("existing-table commit should produce a post-commit snapshot")
            }
        };
        assert_eq!(unsafe { version(snap.shallow_copy()) }, v);

        // Calling the accessor a second time must yield an independent handle (Arc clone).
        let snap2 = match unsafe { committed_transaction_post_commit_snapshot(&committed) } {
            OptionalValue::Some(snap) => snap,
            OptionalValue::None => {
                panic!("existing-table commit should produce a second post-commit snapshot")
            }
        };
        assert_eq!(unsafe { version(snap2.shallow_copy()) }, v);

        // Free the CommittedTransaction handle first to verify the post-commit snapshot
        // remains valid afterwards (per Arc::clone semantics in
        // committed_transaction_post_commit_snapshot).
        unsafe { free_committed_transaction(committed) };
        assert_eq!(unsafe { version(snap.shallow_copy()) }, v);
        assert_eq!(unsafe { version(snap2.shallow_copy()) }, v);
        unsafe { free_snapshot(snap2) };
        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[test]
    fn test_create_table_with_properties() {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );

        // Set properties
        let prop_key1 = "delta.appendOnly";
        let prop_val1 = "true";
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_table_property(
                builder,
                kernel_string_slice!(prop_key1),
                kernel_string_slice!(prop_val1),
                engine.shallow_copy(),
            )
        });
        let prop_key2 = "custom.key";
        let prop_val2 = "custom_value";
        let builder = ok_or_panic(unsafe {
            create_table_txn_builder_with_table_property(
                builder,
                kernel_string_slice!(prop_key2),
                kernel_string_slice!(prop_val2),
                engine.shallow_copy(),
            )
        });

        build_and_commit(builder, &engine);

        // Verify properties via snapshot
        let table_path_str = table_path.as_str();
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_path_str), engine.shallow_copy()) };
        let snap_ref = unsafe { snap.as_ref() };

        // Verify parsed table properties
        let props = snap_ref.table_properties();
        assert_eq!(props.append_only, Some(true));
        assert_eq!(
            props
                .unknown_properties
                .get("custom.key")
                .map(|s| s.as_str()),
            Some("custom_value")
        );

        // Verify feature is enabled in protocol (property set + protocol supports it)
        let config = snap_ref.table_configuration();
        assert!(config.is_feature_enabled(&TableFeature::AppendOnly));

        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
    }

    /// Builds a create-table transaction and its unpartitioned write context, optionally
    /// enabling column mapping. Returns handles the caller must free.
    fn cm_table_write_context(
        store: &Arc<DynObjectStore>,
        table_url: &Url,
        cm_mode: Option<&str>,
    ) -> (
        Handle<SharedExternEngine>,
        Handle<ExclusiveCreateTableTransaction>,
        Handle<SharedWriteContext>,
    ) {
        let (_table_path, engine, mut builder) = create_table_txn_builder(
            true,
            store,
            table_url,
            vec![
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("name", DataType::STRING),
            ],
        );
        if let Some(mode) = cm_mode {
            let cm_key = "delta.columnMapping.mode";
            builder = ok_or_panic(unsafe {
                create_table_txn_builder_with_table_property(
                    builder,
                    kernel_string_slice!(cm_key),
                    kernel_string_slice!(mode),
                    engine.shallow_copy(),
                )
            });
        }
        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        let write_context = ok_or_panic(unsafe {
            create_table_txn_get_unpartitioned_write_context(
                txn.shallow_copy(),
                engine.shallow_copy(),
            )
        });
        (engine, txn, write_context)
    }

    #[rstest]
    #[case::no_column_mapping(None)]
    #[case::name_mode(Some("name"))]
    #[case::id_mode(Some("id"))]
    fn test_write_context_accessors(#[case] cm_mode: Option<&str>) {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (engine, txn, write_context) = cm_table_write_context(&store, &table_url, cm_mode);

        let logical = unsafe { get_write_schema(write_context.shallow_copy()) };
        let physical = unsafe { get_physical_write_schema(write_context.shallow_copy()) };
        let l2p = unsafe { get_logical_to_physical(write_context.shallow_copy()) };

        let logical_ref = unsafe { logical.as_ref() };
        let physical_ref = unsafe { physical.as_ref() };
        assert_eq!(logical_ref.num_fields(), 2);
        assert_eq!(physical_ref.num_fields(), 2);
        assert_eq!(logical_ref.field_at_index(0).unwrap().name, "id");
        assert_eq!(logical_ref.field_at_index(1).unwrap().name, "name");

        let field_id_key = ColumnMetadataKey::ParquetFieldId.as_ref();
        for (i, logical_name) in ["id", "name"].iter().enumerate() {
            let field = physical_ref.field_at_index(i).unwrap();
            let field_id = field.metadata.get(field_id_key);
            match cm_mode {
                Some(_) => {
                    // Column mapping rewrites each logical name to a fresh `col-<uuid>` per
                    // the Delta protocol's column-mapping section, and stamps a numeric
                    // `parquet.field.id` so the field id reaches the parquet file.
                    assert!(
                        field.name.starts_with("col-"),
                        "field {i}: expected `col-<uuid>` physical name, got {:?}",
                        field.name,
                    );
                    assert_ne!(&field.name, logical_name);
                    assert!(
                        matches!(field_id, Some(MetadataValue::Number(_))),
                        "field {i}: parquet.field.id should be a Number, got {field_id:?}",
                    );
                }
                None => {
                    assert_eq!(&field.name, logical_name);
                    assert!(
                        field_id.is_none(),
                        "field {i}: parquet.field.id should be absent without column mapping, got {field_id:?}",
                    );
                }
            }
        }

        // Smoke-check that (logical, l2p, physical) compose into a valid evaluator.
        let evaluator = ok_or_panic(unsafe {
            new_expression_evaluator(
                engine.shallow_copy(),
                logical.shallow_copy(),
                l2p.as_ref(),
                physical.shallow_copy(),
            )
        });

        unsafe {
            free_expression_evaluator(evaluator);
            free_kernel_expression(l2p);
            free_schema(physical);
            free_schema(logical);
            free_write_context(write_context);
            free_create_table_txn(txn);
            free_engine(engine);
        }
    }

    #[tokio::test]
    async fn test_create_table_already_exists() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);

        // Create the table first time -- should succeed
        let (_table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        build_and_commit(builder, &engine);

        // Try to create the same table again -- build should error (table already exists)
        let (_, engine2, builder2) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let result = unsafe { create_table_txn_builder_build(builder2, engine2.shallow_copy()) };
        match result {
            ExternResult::Err(e) => {
                // Clean up the error to prevent leaks
                let error = unsafe { recover_error(e) };
                assert_eq!(
                    error.condition.as_deref(),
                    Some("DELTA_TABLE_ALREADY_EXISTS")
                );
                assert!(
                    error.message.contains("already exists"),
                    "Expected 'already exists' error, got: {}",
                    error.message
                );
            }
            ExternResult::Ok(txn) => {
                unsafe { free_create_table_txn(txn) };
                panic!("Expected error for table that already exists");
            }
        }

        unsafe { free_engine(engine2) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    #[test]
    fn test_free_create_table_txn_builder() {
        let schema = schema_ref! { nullable "id": INTEGER };
        let builder = delta_kernel::transaction::create_table::create_table(
            "memory:///test",
            schema,
            "test",
            true,
        );
        let handle: Handle<ExclusiveCreateTableTransactionBuilder> = Box::new(builder).into();
        // Should not panic or leak
        unsafe { free_create_table_txn_builder(handle) };
    }

    #[tokio::test]
    async fn test_create_table_build_with_empty_schema_succeeds() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        // CREATE TABLE with no columns is permitted by the Delta protocol; users may
        // populate the schema later via ALTER TABLE ADD COLUMN.
        let (_table_path, engine, builder) =
            create_table_txn_builder(true, &store, &table_url, vec![]);

        let txn =
            ok_or_panic(unsafe { create_table_txn_builder_build(builder, engine.shallow_copy()) });
        unsafe { free_create_table_txn(txn) };

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[tokio::test]
    async fn test_update_table_txn_builder_applies_nested_schema_changes()
    -> delta_kernel::Result<()> {
        let (store, kernel_engine, table_url) =
            test_utils::engine_store_setup("test_nested_schema_changes", None);
        let nested =
            StructType::try_new(vec![StructField::not_null("required", DataType::STRING)])?;
        let schema = Arc::new(StructType::try_new(vec![StructField::nullable(
            "profile", nested,
        )])?);
        delta_kernel::transaction::create_table::create_table(
            table_url.as_str(),
            schema,
            "test-engine/1.0",
            true,
        )
        .build(&kernel_engine)?
        .commit(&kernel_engine, &FileSystemCommitter)?
        .unwrap_committed();
        let engine = engine_handle_for_store(store);

        let snapshot =
            delta_kernel::Snapshot::builder_for(table_url.clone()).build(&kernel_engine)?;
        let snapshot_handle: Handle<SharedSnapshot> = snapshot.into();
        let mut builder = unsafe {
            ok_or_panic(new_update_table_txn_builder(
                snapshot_handle.shallow_copy(),
                KernelUpdateTableOperation::AlterTable,
                ffi_str("test-engine/1.0"),
                false,
                engine.shallow_copy(),
            ))
        };

        let profile_name = "profile";
        let required_name = "required";
        let parent_parts = [kernel_string_slice!(profile_name)];
        let parent = FfiColumnName {
            path: unsafe { crate::delta_types::FfiStringArray::new_unsafe(&parent_parts) },
        };
        let added_fields = vec![StructField::nullable("added", DataType::LONG)];
        let added_field = EngineSchema {
            schema: &added_fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };
        builder = ok_or_panic(unsafe {
            update_table_txn_builder_add_column_at(
                builder,
                &parent,
                &added_field,
                engine.shallow_copy(),
            )
        });

        let nullable_parts = [
            kernel_string_slice!(profile_name),
            kernel_string_slice!(required_name),
        ];
        let nullable_column = FfiColumnName {
            path: unsafe { crate::delta_types::FfiStringArray::new_unsafe(&nullable_parts) },
        };
        builder = ok_or_panic(unsafe {
            update_table_txn_builder_set_nullable(builder, &nullable_column, engine.shallow_copy())
        });

        let txn =
            ok_or_panic(unsafe { update_table_txn_builder_build(builder, engine.shallow_copy()) });
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        unsafe {
            free_committed_transaction(committed);
            free_snapshot(snapshot_handle);
            free_engine(engine);
        }

        let snapshot = delta_kernel::Snapshot::builder_for(table_url).build(&kernel_engine)?;
        let schema = snapshot.schema();
        let profile = schema.field("profile").expect("profile field");
        let DataType::Struct(profile) = &profile.data_type else {
            panic!("profile must remain a struct");
        };
        assert!(profile.field("added").is_some());
        assert!(profile.field("required").expect("required field").nullable);
        Ok(())
    }

    #[tokio::test]
    async fn test_create_table_with_custom_committer() -> KernelResult<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_create_table", None);
        let (table_path, engine, builder) = create_table_txn_builder(
            true,
            &store,
            &table_url,
            vec![StructField::nullable("id", DataType::INTEGER)],
        );
        let table_path_str = table_path.as_str();

        // Create a FileSystemCommitter handle and pass it to build_with_committer
        let committer: Box<dyn delta_kernel::committer::Committer> =
            Box::new(FileSystemCommitter::new());
        let committer_handle: Handle<MutableCommitter> = committer.into();

        let txn = ok_or_panic(unsafe {
            create_table_txn_builder_build_with_committer(
                builder,
                engine.shallow_copy(),
                committer_handle,
            )
        });
        let committed = ok_or_panic(unsafe { create_table_txn_commit(txn, engine.shallow_copy()) });
        let committed_version = unsafe { version_and_free(committed) };
        assert_eq!(committed_version, 0);

        // Verify the table was created
        let snap =
            unsafe { build_snapshot(kernel_string_slice!(table_path_str), engine.shallow_copy()) };
        assert_eq!(unsafe { version(snap.shallow_copy()) }, 0);

        unsafe { free_snapshot(snap) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    /// Helper: create a table, write one parquet file, and return (table_path, engine_handle).
    /// The caller is responsible for freeing the engine handle.
    async fn create_table_with_one_file(
        store: &Arc<DynObjectStore>,
        table_url: &Url,
    ) -> KernelResult<(String, Handle<SharedExternEngine>)> {
        let table_path = table_url.as_str();
        let fields = vec![
            StructField::nullable("number", DataType::INTEGER),
            StructField::nullable("value", DataType::STRING),
        ];

        let engine = engine_handle_for_store(Arc::clone(store));

        // Create the table
        let engine_info = "test-engine/1.0";
        let schema_arg = EngineSchema {
            schema: &fields as *const Vec<StructField> as *mut c_void,
            visitor: visit_test_schema,
        };
        let builder = ok_or_panic(unsafe {
            new_create_table_txn_builder(
                kernel_string_slice!(table_path),
                &schema_arg,
                kernel_string_slice!(engine_info),
                true,
                engine.shallow_copy(),
            )
        });
        build_and_commit(builder, &engine);

        // Write a parquet file and commit it
        let batch = RecordBatch::try_from_iter(vec![
            (
                "number",
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            ),
        ])?;

        let txn = unsafe {
            build_update_transaction(
                table_path,
                &engine,
                true,
                "test-engine/1.0",
                KernelUpdateTableOperation::Write,
            )
        };

        let parquet_schema = unsafe { txn.shallow_copy().as_ref().add_files_schema() };
        let file_info = put_parquet_file(
            store,
            table_url,
            "file1.parquet",
            &batch,
            parquet_schema.as_ref().try_into_arrow()?,
        )
        .await?;
        let file_info_engine_data = ok_or_panic(unsafe {
            get_engine_data(
                file_info.array,
                &file_info.schema,
                &crate::ffi_test_utils::TEST_ERROR_ALLOCATORS,
            )
        });
        unsafe { update_table_txn_add_files(txn.shallow_copy(), file_info_engine_data) };
        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        unsafe { free_committed_transaction(committed) };

        Ok((table_path.to_string(), engine))
    }

    fn assert_no_active_files(
        kernel_engine: &Arc<dyn delta_kernel::Engine>,
        table_path: &str,
    ) -> delta_kernel::Result<()> {
        let snapshot =
            delta_kernel::snapshot::Snapshot::builder_for(delta_kernel::try_parse_uri(table_path)?)
                .build(kernel_engine.as_ref())?;
        let scan = snapshot.scan_builder().build()?;
        let scan_meta: Vec<_> = scan
            .scan_metadata(kernel_engine.as_ref())?
            .collect::<Result<_, _>>()?;
        let total_selected: usize = scan_meta
            .iter()
            .map(|m| {
                let sv = m.scan_files.selection_vector();
                let data_len = m.scan_files.data().len();
                if sv.is_empty() {
                    data_len
                } else {
                    sv.iter().filter(|&&b| b).count()
                }
            })
            .sum();
        assert_eq!(total_selected, 0, "Expected 0 files after removal");
        Ok(())
    }

    /// Helper: create a table with one file, build a snapshot, extract scan metadata, and
    /// return the components needed for remove_files tests. Caller must free the engine handle
    /// (and txn if not committed).
    #[allow(clippy::type_complexity)]
    async fn setup_remove_files_test(
        store: &Arc<DynObjectStore>,
        table_url: &Url,
    ) -> delta_kernel::Result<(
        Box<dyn delta_kernel::EngineData>,
        Vec<bool>,
        Handle<ExclusiveUpdateTableTransaction>,
        Handle<SharedExternEngine>,
        Arc<dyn delta_kernel::Engine>,
        String,
    )> {
        let (table_path, engine) = create_table_with_one_file(store, table_url).await?;
        let table_path_str = table_path.as_str();

        let kernel_engine = unsafe { engine.as_ref() }.engine();
        let snapshot = delta_kernel::snapshot::Snapshot::builder_for(delta_kernel::try_parse_uri(
            table_path_str,
        )?)
        .build(kernel_engine.as_ref())?;

        let scan = snapshot.scan_builder().build()?;
        let scan_meta_items: Vec<_> = scan
            .scan_metadata(kernel_engine.as_ref())?
            .collect::<Result<_, _>>()?;
        assert_eq!(scan_meta_items.len(), 1);

        let scan_meta = scan_meta_items.into_iter().next().unwrap();
        let (data, sv) = scan_meta.scan_files.into_parts();

        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                true,
                "test-engine/1.0",
                KernelUpdateTableOperation::Delete,
            )
        };

        Ok((data, sv, txn, engine, kernel_engine, table_path))
    }

    #[tokio::test]
    async fn test_remove_files_with_null_sv_commits_and_removes_all() -> delta_kernel::Result<()> {
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_remove_files", None);
        let (data, sv, txn, engine, kernel_engine, table_path) =
            setup_remove_files_test(&store, &table_url).await?;
        let data_handle: Handle<ExclusiveEngineData> = data.into();

        // Pass the original SV as u8 values
        let sv_u8: Vec<u8> = sv.iter().map(|&b| b as u8).collect();
        let sv_ptr = if sv_u8.is_empty() {
            std::ptr::null()
        } else {
            sv_u8.as_ptr()
        };
        ok_or_panic(unsafe {
            update_table_txn_remove_files(
                txn.shallow_copy(),
                data_handle,
                sv_ptr,
                sv_u8.len(),
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        unsafe { free_committed_transaction(committed) };
        assert_no_active_files(&kernel_engine, table_path.as_str())?;

        unsafe { free_engine(engine) };
        Ok(())
    }

    #[test]
    fn test_empty_sv_creates_filtered_data_selecting_all_rows() {
        // Verifies the FilteredEngineData contract that an empty selection vector means
        // "all rows selected". The remove_files FFI wrapper normalizes null/zero-length
        // pointers to an empty vec before constructing FilteredEngineData.
        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let data: Box<dyn delta_kernel::EngineData> = Box::new(ArrowEngineData::from(batch));

        let filtered = FilteredEngineData::try_new(data, vec![]).unwrap();
        assert_eq!(filtered.selection_vector().len(), 0);
        assert_eq!(filtered.data().len(), 3);
    }

    /// End-to-end FFI round trip for connector-authored deletion vector updates.
    #[tokio::test]
    async fn test_dv_update_round_trip_via_ffi() -> delta_kernel::Result<()> {
        use delta_kernel::actions::deletion_vector_writer::{
            KernelDeletionVector, StreamingDeletionVectorWriter,
        };
        use delta_kernel::object_store::path::Path as ObjectStorePath;
        use delta_kernel_ffi::scan::{free_scan, scan, scan_metadata_iter_init};
        use delta_kernel_ffi::transaction::{
            KernelDvStorageType, dv_descriptor_map_insert, dv_descriptor_map_new,
            dv_descriptor_new, update_table_txn_update_deletion_vectors,
        };
        use test_utils::record_batch_to_bytes;

        // Build a DV-enabled table; create_table sets delta.enableDeletionVectors for the
        // writer feature.
        let schema = schema_ref! { nullable "id": INTEGER };
        let (store, _test_engine, table_location) =
            test_utils::engine_store_setup("test_dv_ffi", None);
        let table_url = test_utils::create_table(
            store.clone(),
            table_location.clone(),
            schema.clone(),
            &[],
            true,
            vec!["deletionVectors"],
            vec!["deletionVectors"],
        )
        .await?;

        // Write a 4-row parquet file directly into the table.
        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])) as ArrayRef,
        )])
        .map_err(KernelError::from)?;
        let parquet_bytes = record_batch_to_bytes(&batch);
        let parquet_len = parquet_bytes.len();
        let data_file_path = "data_file.parquet".to_string();
        let data_url = table_url.join(&data_file_path).map_err(KernelError::from)?;
        store
            .put(
                &ObjectStorePath::from_url_path(data_url.path()).map_err(KernelError::from)?,
                parquet_bytes.into(),
            )
            .await
            .map_err(KernelError::from)?;

        // Add the file via a kernel transaction so the table has something to scan.
        // Build the kernel engine over the seeded store: `create_default_engine` resolves a fresh
        // store from the URL, which for `memory://` would not see this table.
        let kernel_engine: Arc<dyn delta_kernel::Engine> = Arc::new(
            delta_kernel_default_engine::DefaultEngineBuilder::new(Arc::clone(&store)).build(),
        );
        let snapshot = delta_kernel::snapshot::Snapshot::builder_for(table_url.clone())
            .build(kernel_engine.as_ref())?;
        let mut add_txn = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine/1.0", true)
            .build(kernel_engine.as_ref())?;
        let add_files_schema = add_txn.add_files_schema();
        let add_metadata = test_utils::create_add_files_metadata(
            add_files_schema,
            vec![(&data_file_path, parquet_len as i64, 1_000_000, Some(4))],
        )?;
        add_txn.stage_file_additions(add_metadata);
        let _ = add_txn
            .commit(kernel_engine.as_ref(), &FileSystemCommitter)?
            .unwrap_committed();

        // Build and write a connector-authored DV file deleting rows 1 and 2 (ids 20, 30).
        let mut dv = KernelDeletionVector::new();
        dv.add_deleted_row_indexes([1u64, 2]);
        let mut dv_bytes = Vec::new();
        let mut dv_writer = StreamingDeletionVectorWriter::new(&mut dv_bytes);
        let dv_write_result = dv_writer.write_deletion_vector(dv)?;
        dv_writer.finalize()?;
        let dv_url = table_url
            .join("connector_dv.bin")
            .map_err(KernelError::from)?;
        store
            .put(
                &ObjectStorePath::from_url_path(dv_url.path()).map_err(KernelError::from)?,
                dv_bytes.into(),
            )
            .await
            .map_err(KernelError::from)?;

        // === FFI surface under test ===
        let table_path_str = table_url.as_str();
        let engine = engine_handle_for_store(Arc::clone(&store));
        let txn = unsafe {
            build_update_transaction(
                table_path_str,
                &engine,
                true,
                "test-engine/1.0",
                KernelUpdateTableOperation::Delete,
            )
        };

        // Build a descriptor from the connector-authored DV file metadata.
        let dv_url_string = dv_url.to_string();
        let descriptor = ok_or_panic(unsafe {
            dv_descriptor_new(
                KernelDvStorageType::PersistedAbsolute as i32,
                kernel_string_slice!(dv_url_string),
                true,
                dv_write_result.offset,
                dv_write_result.size_in_bytes,
                dv_write_result.cardinality,
                engine.shallow_copy(),
            )
        });

        // Build the DV map and insert.
        let map = dv_descriptor_map_new();
        ok_or_panic(unsafe {
            dv_descriptor_map_insert(
                map.shallow_copy(),
                kernel_string_slice!(data_file_path),
                descriptor,
                engine.shallow_copy(),
            )
        });

        // Build a scan + iterator handle to feed the update call.
        let snap_handle =
            unsafe { build_snapshot(kernel_string_slice!(table_path_str), engine.shallow_copy()) };
        let scan_handle = ok_or_panic(unsafe {
            scan(
                snap_handle.shallow_copy(),
                engine.shallow_copy(),
                None,
                None,
            )
        });
        let scan_iter = ok_or_panic(unsafe {
            scan_metadata_iter_init(engine.shallow_copy(), scan_handle.shallow_copy())
        });

        ok_or_panic(unsafe {
            update_table_txn_update_deletion_vectors(
                txn.shallow_copy(),
                map,
                scan_iter,
                engine.shallow_copy(),
            )
        });

        let committed = ok_or_panic(unsafe { update_table_txn_commit(txn, engine.shallow_copy()) });
        let committed_version = unsafe { version_and_free(committed) };
        assert_eq!(committed_version, 2);

        // Verify: scan now returns 2 rows (10 and 40).
        let snapshot = delta_kernel::snapshot::Snapshot::builder_for(table_url.clone())
            .build(kernel_engine.as_ref())?;
        let scan_after = snapshot.scan_builder().build()?;
        let total: usize = scan_after
            .execute(kernel_engine.clone())?
            .map(|r| r.map(|data| data.len()))
            .sum::<delta_kernel::Result<_>>()?;
        assert_eq!(total, 2, "expected 2 surviving rows");

        unsafe {
            free_scan(scan_handle);
            free_snapshot(snap_handle);
            free_engine(engine);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_remove_files_with_non_empty_sv_exercises_from_raw_parts()
    -> delta_kernel::Result<()> {
        // Exercises the from_raw_parts code path in the remove_files FFI wrapper by passing
        // a non-null selection vector pointer with non-zero length. The null-SV test always
        // passes a null pointer because scan_metadata for a single-file table returns an
        // empty selection vector.
        let (store, _test_engine, table_url) =
            test_utils::engine_store_setup("test_remove_files_sv", None);
        let (data, _sv, txn, engine, _kernel_engine, _table_path) =
            setup_remove_files_test(&store, &table_url).await?;
        let num_rows = data.len();
        assert!(num_rows > 0);
        let data_handle: Handle<ExclusiveEngineData> = data.into();

        // Construct a non-empty all-true SV selecting every row. Uses u8 values to match
        // the FFI signature (nonzero = selected).
        let sv: Vec<u8> = vec![1; num_rows];
        ok_or_panic(unsafe {
            update_table_txn_remove_files(
                txn.shallow_copy(),
                data_handle,
                sv.as_ptr(),
                sv.len(),
                engine.shallow_copy(),
            )
        });

        // Don't commit -- the from_raw_parts path has been exercised. Committing with
        // a non-empty SV triggers a different code path in generate_remove_actions that
        // requires additional scan row fields not present in this test setup.
        unsafe { free_update_table_txn(txn) };
        unsafe { free_engine(engine) };
        Ok(())
    }

    /// The kernel's column-default acknowledgement gate, observed through the FFI: a write context
    /// is only obtainable after [`update_table_txn_ack_column_defaults`]. The column-default
    /// accessors themselves are tested in [`crate::column_default`].
    mod column_default_ack_gate {
        use delta_kernel_ffi::column_default::{
            update_table_txn_ack_column_defaults, update_table_txn_visit_top_level_column_defaults,
        };

        use super::*;

        /// A table declaring three top-level defaults and enabling `allowColumnDefaults`.
        const FIXTURE_WITH_DEFAULTS: &str = "../kernel/tests/data/table-with-column-defaults/";
        /// A table with no column defaults, so no acknowledgement is required.
        const FIXTURE_WITHOUT_DEFAULTS: &str = "../kernel/tests/data/table-with-dv-small/";

        extern "C" fn ignore_default(
            _engine_context: NullableCvoid,
            _name: KernelStringSlice,
            _raw_sql: KernelStringSlice,
        ) {
        }

        /// Open a transaction on the fixture at `table_path`, returning `(engine, txn)`.
        fn transaction_on(
            table_path: &str,
        ) -> (
            Handle<SharedExternEngine>,
            Handle<ExclusiveUpdateTableTransaction>,
        ) {
            let table_root = delta_kernel::try_parse_uri(table_path).unwrap().to_string();
            let engine = get_default_engine(&table_root);
            let txn = ok_or_panic(unsafe {
                build_update_table_txn(kernel_string_slice!(table_root), engine.shallow_copy())
            });
            (engine, txn)
        }

        #[test]
        fn write_context_is_blocked_until_the_defaults_are_acknowledged() {
            let (engine, txn) = transaction_on(FIXTURE_WITH_DEFAULTS);

            // Visiting the defaults must not implicitly acknowledge them.
            let visited = ok_or_panic(unsafe {
                update_table_txn_visit_top_level_column_defaults(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                    None,
                    ignore_default,
                )
            });
            assert_eq!(visited, 3);

            assert_extern_result_error_with_message(
                unsafe {
                    update_table_txn_get_unpartitioned_write_context(
                        txn.shallow_copy(),
                        engine.shallow_copy(),
                    )
                },
                FFIKernelError::InvalidTransactionStateError,
                Some(
                    "Invalid transaction state: Writing data to a table with column defaults \
                     requires calling Transaction::ack_column_defaults() first",
                ),
            );

            unsafe { update_table_txn_ack_column_defaults(txn.shallow_copy()) };
            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_unpartitioned_write_context(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                )
            });

            unsafe { free_write_context(write_context) };
            unsafe { free_update_table_txn(txn) };
            unsafe { free_engine(engine) };
        }

        #[test]
        fn write_context_needs_no_acknowledgement_without_defaults() {
            let (engine, txn) = transaction_on(FIXTURE_WITHOUT_DEFAULTS);

            let write_context = ok_or_panic(unsafe {
                update_table_txn_get_unpartitioned_write_context(
                    txn.shallow_copy(),
                    engine.shallow_copy(),
                )
            });

            unsafe { free_write_context(write_context) };
            unsafe { free_update_table_txn(txn) };
            unsafe { free_engine(engine) };
        }
    }
}
