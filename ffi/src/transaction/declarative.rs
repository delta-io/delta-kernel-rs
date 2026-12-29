use delta_kernel::plans::RelationRef;
use delta_kernel::transaction::Declarative;
use delta_kernel::{KernelError, Result};

use super::committed::commit_result_to_committed_handle;
use super::*;
use crate::panic::catch_panic;
use crate::plans::executor::{FfiPlanExecutor, RETAINED_ID_PREFIX};

/// An owned declarative update. Use only with `declarative_update_table_txn_*` and
/// [`free_declarative_update_table_txn`].
///
/// The connector owns the staged relations. Keep each ID bound to its original data until
/// commit returns, the transaction is freed, or a consuming call fails. Release each relation
/// when no transaction needs it.
#[handle_descriptor(target=FfiTransaction<UpdateTable, Declarative>, mutable=true, sized=true)]
pub struct ExclusiveDeclarativeUpdateTableTransaction;

/// Builds a declarative update with the filesystem committer.
///
/// Set transaction IDs and domain metadata before building. Connector commit information
/// supplied via [`update_table_txn_builder_with_commit_info`] is rejected at commit.
///
/// To stage files, the connector must know the effective physical schema. This handle
/// cannot report physical names that Kernel generates during schema evolution.
///
/// Use [`get_plan_executor_with_retention`](crate::plans::get_plan_executor_with_retention)
/// with [`get_plan_based_engine`](crate::plans::get_plan_based_engine). A missing executor
/// or a direct FFI executor without retention returns `UnsupportedError` at build. Other
/// executors can report unsupported retention at commit.
///
/// Both callbacks must support general relational query plans. Building the transaction
/// does not check this capability. Even with `IoOnly`, commit sends validation queries to
/// the execution callback and action assembly queries to the retention callback.
///
/// # Safety
///
/// Both handles must be valid. Borrows `engine` and consumes `builder` even on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_build_declarative(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> Result<_> {
        let builder = unsafe { builder.into_inner() };
        let engine = engine.engine();
        let executor = engine.require_plan_executor()?;
        if let Some(ffi) = executor
            .as_ref()
            .any_ref()
            .downcast_ref::<FfiPlanExecutor>()
        {
            ffi.require_retention()?;
        }
        let txn = builder
            .with_execution_mode::<Declarative>()
            .build(engine.as_ref())?;
        let txn = FfiTransaction::new(txn, Box::new(FileSystemCommitter::new()));
        Ok(Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces the operation metrics in `commitInfo`. Duplicate keys are rejected.
/// A null `metrics` pointer returns `MissingDataError`.
///
/// # Safety
///
/// Both handles must be valid. Consumes `txn` even on error and borrows `engine`.
/// A non-null `metrics` and all nested pointers must remain valid for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_with_operation_metrics(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    metrics: *const FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let metrics = unsafe { metrics.as_ref() }
            .ok_or_else(|| KernelError::missing_data("operation metrics"))?;
        unsafe { apply_nullable_string_map(txn, metrics, FfiTransaction::with_operation_metrics) }
            .map(|txn| Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Sets an explicit row-tracking high-water mark. A second call fails.
///
/// Commit requires the `domainMetadata` and `rowTracking` writer features. The mark must
/// cover all newly assigned row IDs. If Kernel calculates no new mark, the minimum is the
/// snapshot's mark (initially -1), even for an update without files.
///
/// # Safety
///
/// Both handles must be valid. Borrows `engine` and consumes `txn` even on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_with_row_tracking_high_water_mark(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    high_water_mark: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.into_inner() };
        let txn = txn.try_map(|txn| txn.with_row_tracking_high_water_mark(high_water_mark))?;
        Ok(Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Stages a retained write-metadata relation via [`Transaction::stage_file_additions_ref`].
///
/// Supply the actual schema of the retained relation. All staged additions must share the
/// same schema, including optional fields and the structure of `stats`. Field order is ignored.
///
/// The required non-null fields are `path STRING`, `partitionValues MAP<STRING, nullable STRING>`,
/// `size LONG` and `modificationTime LONG`.
/// The partition map must contain exactly the physical partition column names, including
/// keys for null values. Use an empty map for unpartitioned tables.
///
/// The required, nullable `stats STRUCT` must include every field of [`Transaction::stats_schema`].
/// Match physical names, types, nullability and metadata at every level. Kernel serializes
/// the supplied statistics, so the connector must provide valid bounds and null counts.
/// See [`Transaction::stats_schema_with_collations`] for the shape of collation bounds.
/// Each file needs a nonnegative `stats.numRecords` when Kernel assigns fresh row IDs or
/// the table has Iceberg compatibility V2 or V3 enabled.
///
/// The nullable fields `tags MAP<STRING, nullable STRING>` and `clusteringProvider STRING`
/// are independently optional. Use null for files without a value. Only set a provider
/// for files clustered by this operation on a table with the clustering writer feature.
///
/// Use a non-empty ID. The `__kernel_` prefix is reserved for Kernel-retained queries.
/// Kernel validates the schema at staging and rows at commit.
///
/// # Safety
///
/// Consumes a valid `txn` even on error. Commit or free the replacement handle on success.
/// Borrows a valid `engine` and `relation_id`. A null schema returns an error. Otherwise
/// the descriptor, visitor and context must remain valid for this call. The visitor must
/// not retain its state or unwind across the C boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_stage_file_additions_ref(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    relation_id: KernelStringSlice,
    schema: *const EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let mut txn = unsafe { txn.into_inner() };
        let id = unsafe { relation_id.try_to_string() }?;
        if id.is_empty() {
            return Err(KernelError::missing_data("file additions relation ID"));
        }
        if id.starts_with(RETAINED_ID_PREFIX) {
            return Err(KernelError::generic(format!(
                "Relation IDs starting with '{RETAINED_ID_PREFIX}' are reserved for Kernel"
            )));
        }
        let schema = unsafe { schema.as_ref() }
            .ok_or_else(|| KernelError::missing_data("file additions schema"))?;
        txn.stage_file_additions_ref(RelationRef::new(
            id,
            Arc::new(decode_engine_schema(schema)?),
        ))?;
        Ok(txn.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Commits through an executor that can resolve staged IDs and retain intermediate queries.
/// Release the result with [`free_committed_transaction`].
///
/// For the final `WriteJson` plan, `CExecuteOpFn` must preserve input order and atomically
/// create the file without overwriting it. Report `FileAlreadyExists` on conflict. On success,
/// return `CPlanResult::Data` with the single file metadata row projected by the plan.
///
/// Conflicts and retryable results are returned as errors. A panic or a failure decoding
/// the result can occur after publication. Check the table state before retrying if the
/// outcome is uncertain.
///
/// # Safety
///
/// Both handles must be valid. Borrows `engine` and consumes `txn` even on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_commit(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.into_inner() };
        commit_result_to_committed_handle(
            txn.transaction
                .commit_declarative(engine.engine().as_ref(), txn.committer.as_ref()),
        )
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Discards a declarative transaction without committing.
///
/// # Safety
///
/// Consumes a valid, unconsumed declarative transaction handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_declarative_update_table_txn(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
) {
    unsafe { txn.drop_handle() }
}
