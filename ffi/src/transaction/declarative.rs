use delta_kernel::plans::RelationRef;
use delta_kernel::transaction::Declarative;
use delta_kernel::{KernelError, Result};

use super::committed::commit_result_to_committed_handle;
use super::write_context::SharedWriteState;
use super::*;
use crate::delta_types::FfiStringArray;
use crate::panic::catch_panic;
use crate::plans::PlanExecutorEngine;
use crate::plans::executor::SharedPlanExecutor;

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
/// Set transaction IDs and domain metadata on the builder or the built transaction.
/// Connector commit information supplied via [`update_table_txn_builder_with_commit_info`]
/// is rejected at commit.
///
/// Use [`declarative_update_table_txn_write_state`] and
/// [`declarative_update_table_txn_stats_schema_with_collations`] to obtain the effective
/// schemas after any schema evolution. Supply the plan executor at commit.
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
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        build_declarative(builder, engine, Box::new(FileSystemCommitter::new()))
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Builds a declarative update with a supplied committer.
///
/// The committer must support [`Committer::commit_declarative`] for the table's management mode.
/// Use [`crate::committer::get_declarative_callback_committer`] for a connector-owned commit.
///
/// # Safety
///
/// All handles must be valid. Borrows `engine` and consumes both `builder` and `committer` even
/// on error. Successful setters transfer the committer to the replacement transaction. Follow
/// the callback lifetime requirements of [`crate::committer::get_declarative_callback_committer`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_build_declarative_with_committer(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
    committer: Handle<MutableCommitter>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let committer = unsafe { committer.into_inner() };
        build_declarative(builder, engine, committer)
    });
    unsafe { result.into_extern_result(&engine) }
}

fn build_declarative(
    builder: UpdateTableTransactionBuilder,
    engine: &dyn ExternEngine,
    committer: Box<dyn Committer>,
) -> Result<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let txn = builder
        .with_execution_mode::<Declarative>()
        .build(engine.engine().as_ref())?;
    Ok(Box::new(FfiTransaction::new(txn, committer)).into())
}

/// Returns the effective statistics schema, including any requested collation bounds.
/// Pass an empty array for ordinary statistics. Release the schema with [`crate::free_schema`].
///
/// # Safety
///
/// The handles are borrowed. A null `txn` pointer returns an error. Otherwise both handles,
/// `collations` and its strings must remain valid for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_stats_schema_with_collations(
    txn: *const Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    collations: FfiStringArray,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<crate::SharedSchema>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.as_ref() }
            .ok_or_else(|| KernelError::generic("transaction must not be null"))?;
        let collations = unsafe { collations.try_to_strings() }?;
        let schema = unsafe { txn.as_ref() }.stats_schema_with_collations(&collations)?;
        Ok(schema.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Returns the transaction's write state, including physical column names generated at build.
/// The state can outlive the transaction. Release it with `free_write_state`.
///
/// # Safety
///
/// Both handles are borrowed and must be valid for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_write_state(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<SharedWriteState>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| unsafe { txn.as_ref() }.write_state().map(Into::into));
    unsafe { result.into_extern_result(&engine) }
}

/// Adds a transaction identifier for `app_id` at `version`. Commit rejects duplicate
/// application IDs, including IDs already set on the builder.
///
/// # Safety
///
/// Both handles and the string slice must be valid. Borrows `engine` and `app_id` for the
/// call and consumes `txn` even on error. Commit or free the replacement handle on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_with_transaction_id(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    app_id: KernelStringSlice,
    version: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.into_inner() };
        let app_id = unsafe { app_id.try_to_string() }?;
        Ok(Box::new(txn.map(|txn| txn.with_transaction_id(app_id, version))).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Sets user domain metadata. Commit rejects multiple changes to the same domain,
/// including changes made on the builder.
///
/// # Safety
///
/// Both handles and string slices must be valid. Borrows `engine`, `domain` and `configuration`
/// for the call and consumes `txn` even on error. Commit or free the replacement handle on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_with_domain_metadata(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        unsafe {
            apply_domain_metadata(
                txn,
                domain,
                configuration,
                FfiTransaction::with_domain_metadata,
            )
        }
        .map(|txn| Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Removes an existing user domain by writing a tombstone with its previous configuration.
/// Removing a missing domain has no effect.
///
/// # Safety
///
/// Both handles and the string slice must be valid. Borrows `engine` and `domain` for the
/// call and consumes `txn` even on error. Commit or free the replacement handle on success.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_with_domain_metadata_removed(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    domain: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveDeclarativeUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.into_inner() };
        let domain = unsafe { domain.try_to_string() }?;
        Ok(Box::new(txn.map(|txn| txn.with_domain_metadata_removed(domain))).into())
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
/// The required, nullable `stats STRUCT` must include every field returned by
/// [`declarative_update_table_txn_stats_schema_with_collations`] for an empty collation list.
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
/// Use a non-empty ID that the commit executor can resolve.
/// Kernel validates the schema at staging and rows at commit. Returns `true` on success.
/// A validation error leaves previously staged relations intact. Correct the input and
/// retry with the same transaction handle.
///
/// # Safety
///
/// Mutably borrows a valid `txn` for this call. The caller must eventually commit or free it.
/// Borrows a valid `engine` and `relation_id`. A null schema returns an error. Otherwise
/// the descriptor, visitor and context must remain valid for this call. The visitor must
/// not retain its state or unwind across the C boundary.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_stage_file_additions_ref(
    mut txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    relation_id: KernelStringSlice,
    schema: *const EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<bool> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<bool> {
        let id = unsafe { relation_id.try_to_string() }?;
        if id.is_empty() {
            return Err(KernelError::missing_data("file additions relation ID"));
        }
        let schema = unsafe { schema.as_ref() }
            .ok_or_else(|| KernelError::missing_data("file additions schema"))?;
        let relation = RelationRef::new(id, Arc::new(decode_engine_schema(schema)?));
        // SAFETY: the caller grants exclusive access to the transaction for this call.
        unsafe { txn.as_mut() }.stage_file_additions_ref(relation)?;
        Ok(true)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Commits through an executor that can resolve staged IDs and retain intermediate queries.
/// For each commit, use [`get_plan_executor_with_retention`] to register callbacks that
/// support general relational queries even with `IoOnly`.
/// An executor without retention returns `UnsupportedError` when asked to retain a query.
///
/// After the call, including on error, release the executor with [`free_plan_executor`] and
/// discard this commit's retained relations. Release a successful result with
/// [`free_committed_transaction`].
///
/// [`get_plan_executor_with_retention`]: crate::plans::get_plan_executor_with_retention
/// [`free_plan_executor`]: crate::plans::free_plan_executor
///
/// A connector callback commits the ordered action IDs retained by this executor.
/// With the filesystem committer, `CExecuteOpFn` must execute the final `WriteJson` plan in
/// input order and atomically create the file without overwriting it. Report `FileAlreadyExists`
/// on conflict. On success, return `CPlanResult::Data` with the projected file metadata row.
///
/// Conflicts and retryable results are returned as errors. A panic or a failure decoding
/// the result can occur after publication. Check the table state before retrying if the
/// outcome is uncertain.
///
/// # Safety
///
/// All handles must be valid. Consumes `txn` even on error. Borrows `engine` and `executor`.
/// The executor's callbacks and context must remain valid throughout the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn declarative_update_table_txn_commit(
    txn: Handle<ExclusiveDeclarativeUpdateTableTransaction>,
    engine: Handle<SharedExternEngine>,
    executor: Handle<SharedPlanExecutor>,
) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.into_inner() };
        let commit_engine = PlanExecutorEngine {
            inner: engine.engine(),
            // SAFETY: the caller lends a valid shared handle for the duration of the commit.
            executor: unsafe { executor.clone_as_arc() },
        };
        commit_result_to_committed_handle(
            txn.transaction
                .commit_declarative(&commit_engine, txn.committer.as_ref()),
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
