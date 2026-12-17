//! Create-table transaction FFI lifecycle.

use super::committed::commit_result_to_committed_handle;
use super::*;
use crate::delta_types::{FfiColumnNameArray, FfiStringArray};
use crate::panic::catch_panic;

/// A handle for a create-table transaction (`Transaction<CreateTable>`).
///
/// Returned by [`create_table_txn_builder_build`]. Only supports operations valid during table
/// creation: adding files, late-bound commit information, domain metadata, and committing.
/// Operations like
/// file removal, blind append, and deletion vector updates are not available.
#[handle_descriptor(target=CreateTableTransaction, mutable=true, sized=true)]
pub struct ExclusiveCreateTableTransaction;

// ============================================================================
// Create-table transaction FFI functions
// ============================================================================

/// Adds a transaction identifier for application `app_id` at `version` before table creation.
///
/// Returns the updated transaction handle, or an error if `app_id` is not valid UTF-8. The
/// action's `lastUpdated` uses the transaction's commit timestamp. Each application id may occur
/// only once, including ids added through the builder; duplicates are rejected at commit.
///
/// # Safety
///
/// `txn` and `engine` must be [valid][Handle#Validity] handles, and `app_id` must be a valid string
/// slice. This call borrows `engine` and `app_id` for the call and unconditionally consumes `txn`,
/// including on error. The caller must commit or free the returned handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_with_transaction_id(
    txn: Handle<ExclusiveCreateTableTransaction>,
    app_id: KernelStringSlice,
    version: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let app_id: KernelResult<String> = unsafe { TryFromStringSlice::try_from_slice(&app_id) };
        app_id.map(|app_id| Box::new(txn.with_transaction_id(app_id, version)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces create-table operation metrics after writing and before commit.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `metrics`
/// and unconditionally consumes `txn`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_with_operation_metrics(
    txn: Handle<ExclusiveCreateTableTransaction>,
    metrics: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        unsafe {
            apply_nullable_string_map(txn, metrics, CreateTableTransaction::with_operation_metrics)
        }
        .map(|txn| Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces the connector-defined create-table `commitInfo` row before commit.
///
/// # Safety
///
/// All handles and `schema` must be valid. This call borrows `engine` and `schema` and
/// unconditionally consumes both `txn` and `commit_info`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_with_commit_info(
    txn: Handle<ExclusiveCreateTableTransaction>,
    commit_info: Handle<ExclusiveEngineData>,
    schema: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let commit_info = unsafe { commit_info.into_inner() };
        unsafe {
            apply_commit_info(
                txn,
                commit_info,
                schema,
                CreateTableTransaction::with_commit_info,
            )
        }
        .map(|txn| Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Free a create-table transaction handle without committing.
///
/// # Safety
///
/// `txn` must be a valid handle and is consumed. Do not use or free it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_create_table_txn(txn: Handle<ExclusiveCreateTableTransaction>) {
    unsafe { txn.drop_handle() }
}

/// Add domain metadata to a create-table transaction.
///
/// `domain` identifies the user-controlled metadata domain, and `configuration` is its arbitrary
/// string value. Returns the updated transaction handle. Invalid strings are returned as errors.
/// Domain and table-feature validation occurs when the transaction is committed.
///
/// # Safety
///
/// All handles and strings must be valid. This call borrows `engine`, `domain`, and `configuration`
/// and unconditionally consumes `txn`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_with_domain_metadata(
    txn: Handle<ExclusiveCreateTableTransaction>,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        unsafe {
            apply_domain_metadata(
                txn,
                domain,
                configuration,
                CreateTableTransaction::with_domain_metadata,
            )
        }
        .map(|txn| Box::new(txn).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Returns the expected file-statistics schema, including the requested collation bounds.
///
/// An empty identifier list returns the ordinary statistics schema. Identifiers and statistics
/// columns are validated by [`Transaction::stats_schema_with_collations`]. The returned schema
/// is independently owned and must be released with [`crate::free_schema`]. The transaction
/// remains owned by the caller on success and error.
///
/// # Safety
///
/// `engine` must be a valid borrowed handle. A non-null `txn` must point to a valid create-table
/// transaction handle, borrowed for this call; null returns an error. `collations` and its string
/// payloads must remain valid for this call and follow the [`crate::FfiSlice`] contract.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_stats_schema_with_collations(
    txn: *const Handle<ExclusiveCreateTableTransaction>,
    collations: FfiStringArray,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<crate::SharedSchema>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.as_ref() }
            .ok_or_else(|| delta_kernel::KernelError::generic("transaction must not be null"))?;
        let collations = unsafe { collations.try_to_strings() }?;
        let schema = unsafe { txn.as_ref() }.stats_schema_with_collations(&collations)?;
        Ok(schema.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Returns the typed file-statistics schema with collation and expression statistics.
///
/// `expression_result_types` declares registered result types keyed by registration ID. See
/// [`Transaction::stats_schema_with_extensions`] for validation and serialization semantics.
/// All inputs remain owned by the caller on success and error. Release the independently owned
/// returned schema with [`crate::free_schema`].
///
/// # Safety
///
/// `engine` must be a valid borrowed handle. Non-null `txn` and `expression_result_types` must
/// point to initialized values, borrowed for this call; `txn` must be a create-table transaction
/// handle. Null pointers return an error. `expression_result_types.visitor` must be a valid,
/// non-null function pointer. The visitor must not retain its Kernel-owned state or unwind across
/// the C ABI. `collations` and its string payloads must follow the [`crate::FfiSlice`] contract and
/// remain valid for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_stats_schema_with_extensions(
    txn: *const Handle<ExclusiveCreateTableTransaction>,
    collations: FfiStringArray,
    expression_result_types: *const EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<crate::SharedSchema>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> delta_kernel::Result<_> {
        let txn = unsafe { txn.as_ref() }
            .ok_or_else(|| delta_kernel::KernelError::generic("transaction must not be null"))?;
        let expression_result_types =
            unsafe { expression_result_types.as_ref() }.ok_or_else(|| {
                delta_kernel::KernelError::generic("expression result types must not be null")
            })?;
        let collations = unsafe { collations.try_to_strings() }?;
        let expression_result_types = decode_engine_schema(expression_result_types)?;
        let schema = unsafe { txn.as_ref() }
            .stats_schema_with_extensions(&collations, &expression_result_types)?;
        Ok(schema.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Add file metadata to a create-table transaction for files that have been written. The metadata
/// contains information about files written during the transaction that will be added to the
/// Delta log during commit.
///
/// # Safety
///
/// Both handles must be valid. This call mutably borrows `txn` and consumes `write_metadata`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_add_files(
    mut txn: Handle<ExclusiveCreateTableTransaction>,
    write_metadata: Handle<ExclusiveEngineData>,
) {
    let txn = unsafe { txn.as_mut() };
    let write_metadata = unsafe { write_metadata.into_inner() };
    txn.add_files(write_metadata);
}

/// Attempt to commit a create-table transaction. On success, returns a handle to the
/// [`CommittedTransaction`] from which the caller can read the version and the optional
/// post-commit snapshot. The returned handle must be freed with [`free_committed_transaction`].
///
/// Returns an error if the commit fails. If the call reports a panic, the commit outcome may be
/// unknown. Reconcile the table state before attempting another commit.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `txn`,
/// including on error. Do not use or free `txn` afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_commit(
    txn: Handle<ExclusiveCreateTableTransaction>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.into_inner() };
        let engine = extern_engine.engine();
        commit_result_to_committed_handle(txn.commit(engine.as_ref()))
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

// ============================================================================
// Create Table DDL
// ============================================================================

/// A handle representing an exclusive [`CreateTableTransactionBuilder`].
///
/// The caller must eventually either call [`create_table_txn_builder_build`] (which consumes the
/// handle and returns a transaction) or [`free_create_table_txn_builder`] (which drops it without
/// creating anything).
#[handle_descriptor(target=CreateTableTransactionBuilder, mutable=true, sized=true)]
pub struct ExclusiveCreateTableTransactionBuilder;

/// Attaches a correlation identifier to create transaction metric events.
///
/// Repeated calls replace the previous value. An empty value clears it.
///
/// # Safety
///
/// All handles and `correlation_id` must be valid. This call borrows `engine` and `correlation_id`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_correlation_id(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    correlation_id: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let correlation_id: KernelResult<String> =
            unsafe { TryFromStringSlice::try_from_slice(&correlation_id) };
        correlation_id.map(|id| Box::new(builder.with_correlation_id(id)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces create-table operation parameters recorded in `commitInfo`.
///
/// Duplicate keys are rejected by the FFI map decoder. Consecutive calls replace rather than
/// merge.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `parameters`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_operation_parameters(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    parameters: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_nullable_string_map(
                builder,
                parameters,
                CreateTableTransactionBuilder::with_operation_parameters,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces create-table operation metrics recorded in `commitInfo` before writes begin.
///
/// Metrics supplied to the built transaction replace these metrics. Dedicated metrics override
/// the nested `operationMetrics` field in connector commit information.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `metrics`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_operation_metrics(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    metrics: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_nullable_string_map(
                builder,
                metrics,
                CreateTableTransactionBuilder::with_operation_metrics,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Supplies one connector-defined `commitInfo` row to the create-table builder.
///
/// Repeated calls replace the prior row. Kernel-owned fields and dedicated parameter or metric
/// maps take precedence over same-named nested fields.
///
/// # Safety
///
/// All handles and `schema` must be valid. This call borrows `engine` and `schema` and
/// unconditionally consumes both `builder` and `commit_info`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_commit_info(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    commit_info: Handle<ExclusiveEngineData>,
    schema: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let commit_info = unsafe { commit_info.into_inner() };
        unsafe {
            apply_commit_info(
                builder,
                commit_info,
                schema,
                CreateTableTransactionBuilder::with_commit_info,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds an application transaction identifier to a create-table builder.
///
/// Duplicate application ids are rejected when the builder is built.
///
/// # Safety
///
/// All handles and `app_id` must be valid. This call borrows `engine` and `app_id` and
/// unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_transaction_id(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    app_id: KernelStringSlice,
    version: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let app_id: KernelResult<String> = unsafe { TryFromStringSlice::try_from_slice(&app_id) };
        app_id.map(|app_id| Box::new(builder.with_transaction_id(app_id, version)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds user-controlled domain metadata to the create-table builder.
///
/// Duplicate domains are rejected when the builder is built.
///
/// # Safety
///
/// All handles and strings must be valid. This call borrows `engine`, `domain`, and `configuration`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_domain_metadata(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_domain_metadata(
                builder,
                domain,
                configuration,
                CreateTableTransactionBuilder::with_domain_metadata,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Collect `num_columns` top-level partition column-name slices into owned `String`s.
///
/// Returns an empty `Vec` when `num_columns == 0` without dereferencing `columns`, so a null
/// pointer is sound in the empty case. Returns `Err` if any slice is not valid UTF-8.
///
/// # Safety
///
/// When `num_columns > 0`, `columns` must point to `num_columns` contiguous, valid
/// [`KernelStringSlice`] values whose backing bytes are readable for the duration of the call.
pub(super) unsafe fn collect_create_table_columns(
    columns: *const KernelStringSlice,
    num_columns: usize,
) -> KernelResult<Vec<String>> {
    if num_columns == 0 {
        return Ok(Vec::new());
    }
    let slices = unsafe { std::slice::from_raw_parts(columns, num_columns) };
    slices
        .iter()
        .map(|slice| {
            unsafe { TryFromStringSlice::try_from_slice(slice) }.map(|s: &str| s.to_string())
        })
        .collect()
}

/// Set ordered logical clustering column paths, replacing any prior data layout.
///
/// Each [`FfiColumnName`](crate::delta_types::FfiColumnName) contains literal field-name segments;
/// dots within a segment are not separators. Column validation (existence, supported types,
/// duplicates, and empty paths) happens at [`create_table_txn_builder_build`]. Returns an updated
/// builder, or an error if the borrowed arrays are malformed or strings are not valid UTF-8.
///
/// # Safety
///
/// `builder` and `engine` must be [valid][Handle#Validity] handles. The column array, nested path
/// arrays, and string bytes are borrowed for this call and must follow the [`crate::FfiSlice`]
/// contract: empty arrays may have null pointers; non-empty arrays must be aligned and readable.
/// `engine` is borrowed. `builder` is consumed on success and error; the caller must build or free
/// the returned builder and must not use or free the input handle afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_clustering_columns(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    columns: FfiColumnNameArray,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let columns = unsafe { columns.try_to_column_names() };
        create_table_txn_builder_with_data_layout_impl(
            builder,
            columns.map(|columns| DataLayout::Clustered { columns }),
        )
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Set a partitioned data layout on a [`CreateTableTransactionBuilder`] from an array of top-level
/// partition column names (in order). Clustering and partitioning are mutually exclusive. The last
/// data-layout call wins. Column validation (existence, primitive types, subset of schema) happens
/// later at [`create_table_txn_builder_build`].
///
/// Partition columns must be top-level fields, so each slice is a literal name rather than a
/// segmented path. Dots within a name are not separators.
///
/// # Safety
///
/// `builder` and `engine` must be valid. This call borrows `engine` and the column array. When
/// `num_columns > 0`, `columns` must point to `num_columns` contiguous, valid `KernelStringSlice`
/// values whose backing bytes are readable for the duration of the call. `columns` may be null
/// when `num_columns == 0`. `builder` is consumed even when this returns an error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_partition_columns(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    columns: *const KernelStringSlice,
    num_columns: usize,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let columns = unsafe { collect_create_table_columns(columns, num_columns) };
        create_table_txn_builder_with_data_layout_impl(
            builder,
            columns.map(DataLayout::partitioned),
        )
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Applies a parsed layout while preserving consuming-handle semantics on parse failure.
pub(super) fn create_table_txn_builder_with_data_layout_impl(
    builder: CreateTableTransactionBuilder,
    layout: KernelResult<DataLayout>,
) -> KernelResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    Ok(Box::new(builder.with_data_layout(layout?)).into())
}

/// Create a new [`CreateTableTransactionBuilder`] for creating a Delta table at the given path.
///
/// `schema` supplies the table schema through the [`EngineSchema`] visitor callback.
/// `engine_info` identifies the connector. `data_change` determines whether initial Add actions
/// change logical data. Use `true` when inserting initial rows, such as `CREATE TABLE AS SELECT`,
/// and `false` for schema-only creation with no staged files. Both values are immutable. An empty
/// creation may also use `true`; the supplied value is preserved through commit.
///
/// The returned builder can be configured with [`create_table_txn_builder_with_table_property`]
/// before building with [`create_table_txn_builder_build`]. The engine is only used for error
/// reporting at this stage.
///
/// # Safety
///
/// `path`, `schema`, `engine_info`, and `engine` must be valid. All inputs are borrowed for the
/// call. The caller retains ownership.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn new_create_table_txn_builder(
    path: KernelStringSlice,
    schema: &EngineSchema,
    engine_info: KernelStringSlice,
    data_change: bool,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let path = unsafe { TryFromStringSlice::try_from_slice(&path) };
        let info = unsafe { TryFromStringSlice::try_from_slice(&engine_info) };
        new_create_table_txn_builder_impl(path, schema, info, data_change)
    });
    unsafe { result.into_extern_result(&engine) }
}

fn new_create_table_txn_builder_impl(
    path: KernelResult<&str>,
    schema: &EngineSchema,
    engine_info: KernelResult<&str>,
    data_change: bool,
) -> KernelResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let schema = decode_engine_schema(schema)?;
    let builder = delta_kernel::transaction::create_table::create_table(
        path?,
        Arc::new(schema),
        engine_info?.to_string(),
        data_change,
    );
    Ok(Box::new(builder).into())
}

/// Add a single table property to a [`CreateTableTransactionBuilder`].
///
/// This consumes the builder handle and returns a new one. The caller MUST replace their handle
/// pointer with the returned handle. On error, the old builder handle is consumed and gone --
/// do not free or reuse it. There is no new handle to free either.
///
/// # Safety
///
/// `builder`, `key`, `value`, and `engine` must be valid. This call borrows `engine`, `key`, and
/// `value` and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_with_table_property(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    key: KernelStringSlice,
    value: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let key = unsafe { TryFromStringSlice::try_from_slice(&key) };
        let value = unsafe { TryFromStringSlice::try_from_slice(&value) };
        create_table_txn_builder_with_table_property_impl(builder, key, value)
    });
    unsafe { result.into_extern_result(&engine) }
}

fn create_table_txn_builder_with_table_property_impl(
    builder: CreateTableTransactionBuilder,
    key: KernelResult<String>,
    value: KernelResult<String>,
) -> KernelResult<Handle<ExclusiveCreateTableTransactionBuilder>> {
    let builder = builder.with_table_properties([(key?, value?)]);
    Ok(Box::new(builder).into())
}

/// Build a create-table transaction using the default [`FileSystemCommitter`]. Returns a
/// create-table transaction handle that can be used with [`create_table_txn_add_files`] and
/// [`create_table_txn_commit`] to optionally stage initial data before committing.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `builder`,
/// including on error. Do not use or free `builder` afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_build(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let committer = Box::new(FileSystemCommitter::new());
        create_table_txn_builder_build_impl(builder, committer, extern_engine)
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

/// Build a create-table transaction with a custom committer. Same as
/// [`create_table_txn_builder_build`] but uses the provided committer instead of the default.
///
/// # Safety
///
/// All handles must be valid. This call borrows `engine` and unconditionally consumes both
/// `builder` and `committer`, including on error. Do not use or free either consumed handle
/// afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn create_table_txn_builder_build_with_committer(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
    committer: Handle<MutableCommitter>,
) -> ExternResult<Handle<ExclusiveCreateTableTransaction>> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let committer = unsafe { committer.into_inner() };
        create_table_txn_builder_build_impl(builder, committer, extern_engine)
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

fn create_table_txn_builder_build_impl(
    builder: CreateTableTransactionBuilder,
    committer: Box<dyn Committer>,
    extern_engine: &dyn ExternEngine,
) -> delta_kernel::Result<Handle<ExclusiveCreateTableTransaction>> {
    let engine = extern_engine.engine();
    let create_txn = builder.build(engine.as_ref(), committer)?;
    Ok(Box::new(create_txn).into())
}

/// Free a [`CreateTableTransactionBuilder`] without building.
///
/// Use this on failure paths when the builder will not be built.
///
/// # Safety
///
/// `builder` must be a valid handle and is consumed. Do not use or free it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_create_table_txn_builder(
    builder: Handle<ExclusiveCreateTableTransactionBuilder>,
) {
    unsafe { builder.drop_handle() }
}
