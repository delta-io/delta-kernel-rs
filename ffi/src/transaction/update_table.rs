//! Existing-table transaction FFI lifecycle.

use delta_kernel::Result;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::schema::ColumnDefault;
use delta_kernel::transaction::WriteState;
#[cfg(feature = "declarative-plans")]
use delta_kernel::{KernelError, plans::RelationRef, transaction::Declarative};

use super::committed::commit_result_to_committed_handle;
use super::*;
use crate::delta_types::{FfiStringArray, FfiStringMap};
use crate::panic::catch_panic;
#[cfg(feature = "declarative-plans")]
use crate::plans::executor::FfiPlanExecutor;

/// An update transaction in the execution mode selected by its builder.
#[derive(derive_more::From)]
pub enum FfiUpdateTransaction {
    /// Stages batches of engine data.
    Imperative(FfiTransaction),
    /// Stages retained relations.
    #[cfg(feature = "declarative-plans")]
    Declarative(FfiTransaction<UpdateTable, Declarative>),
    /// Commit is blocked after a void staging call received incompatible input.
    #[cfg(feature = "declarative-plans")]
    #[from(skip)]
    RejectedInput,
}

// Type-check shared operations against both concrete transaction types.
macro_rules! dispatch_update {
    ($value:expr, |$txn:ident| $body:expr, rejected => $rejected:expr $(,)?) => {
        match $value {
            FfiUpdateTransaction::Imperative($txn) => $body,
            #[cfg(feature = "declarative-plans")]
            FfiUpdateTransaction::Declarative($txn) => $body,
            #[cfg(feature = "declarative-plans")]
            FfiUpdateTransaction::RejectedInput => $rejected,
        }
    };
    ($value:expr, try_map($update:expr)) => {
        dispatch_update!($value, |txn| txn.try_map($update).map(FfiUpdateTransaction::from))
    };
    ($value:expr, |$txn:ident| $body:expr $(,)?) => {
        dispatch_update!(
            $value, |$txn| $body, rejected => Err(FfiUpdateTransaction::rejected_input())
        )
    };
}

impl FfiUpdateTransaction {
    pub(crate) fn write_state(&self) -> Result<Arc<WriteState>> {
        dispatch_update!(
            self, |txn| txn.write_state(), rejected => Err(Self::rejected_input().into())
        )
    }

    pub(crate) fn top_level_column_defaults(
        &self,
    ) -> KernelResult<HashMap<String, ColumnDefault<'_>>> {
        dispatch_update!(self, |txn| txn.top_level_column_defaults())
    }

    pub(crate) fn ack_column_defaults(&mut self) {
        dispatch_update!(self, |txn| txn.ack_column_defaults(), rejected => ())
    }

    #[cfg(test)]
    pub(super) fn add_files_schema(&self) -> &'static SchemaRef {
        dispatch_update!(
            self,
            |txn| txn.add_files_schema(),
            rejected => panic!("invalid test transaction"),
        )
    }

    pub(crate) fn imperative_mut(&mut self) -> KernelResult<&mut FfiTransaction> {
        match self {
            Self::Imperative(txn) => Ok(txn),
            #[cfg(feature = "declarative-plans")]
            Self::Declarative(_) => Err(Self::wrong_input()),
            #[cfg(feature = "declarative-plans")]
            Self::RejectedInput => Err(Self::rejected_input()),
        }
    }

    fn stage_file_additions(&mut self, data: Box<dyn EngineData>) {
        match self {
            Self::Imperative(txn) => txn.stage_file_additions(data),
            #[cfg(feature = "declarative-plans")]
            _ => *self = Self::RejectedInput,
        }
    }

    fn into_imperative(self) -> KernelResult<FfiTransaction> {
        match self {
            Self::Imperative(txn) => Ok(txn),
            #[cfg(feature = "declarative-plans")]
            Self::Declarative(_) => Err(Self::wrong_input()),
            #[cfg(feature = "declarative-plans")]
            Self::RejectedInput => Err(Self::rejected_input()),
        }
    }

    #[cfg(feature = "declarative-plans")]
    fn wrong_input() -> KernelError {
        KernelError::unsupported("This operation requires an imperative transaction")
    }

    #[cfg(feature = "declarative-plans")]
    fn rejected_input() -> KernelError {
        KernelError::invalid_transaction_state(
            "Transaction invalidated because update_table_txn_add_files received engine data \
             for a declarative transaction",
        )
    }

    fn with_operation_metrics(
        self,
        metrics: HashMap<String, Option<String>>,
    ) -> KernelResult<Self> {
        dispatch_update!(self, |txn| Ok(txn.with_operation_metrics(metrics).into()))
    }

    fn with_domain_metadata(self, domain: String, configuration: String) -> KernelResult<Self> {
        dispatch_update!(self, |txn| {
            Ok(txn.with_domain_metadata(domain, configuration).into())
        })
    }

    fn into_handle(self) -> Handle<ExclusiveUpdateTableTransaction> {
        Box::new(self).into()
    }

    fn commit(self, engine: &dyn Engine) -> Result<Handle<ExclusiveCommittedTransaction>> {
        match self {
            Self::Imperative(txn) => commit_result_to_committed_handle(txn.commit(engine)),
            #[cfg(feature = "declarative-plans")]
            Self::Declarative(txn) => commit_result_to_committed_handle(
                txn.transaction
                    .commit_declarative(engine, txn.committer.as_ref()),
            ),
            #[cfg(feature = "declarative-plans")]
            Self::RejectedInput => Err(Self::rejected_input().into()),
        }
    }
}

/// An owned handle to an [`FfiUpdateTransaction`].
#[handle_descriptor(target=FfiUpdateTransaction, mutable=true, sized=true)]
pub struct ExclusiveUpdateTableTransaction;

/// A handle for configuring a transaction against an existing table.
///
/// Every `update_table_txn_builder_with_*` function consumes its input handle and returns a
/// replacement on success. On error, the builder is dropped. The caller must build or free the
/// final returned handle.
#[handle_descriptor(target=UpdateTableTransactionBuilder, mutable=true, sized=true)]
pub struct ExclusiveUpdateTableTransactionBuilder;

/// Creates a builder from a snapshot, known `operation`, connector `engine_info`, and
/// `data_change`.
///
/// Returns an owned builder, or an error if `engine_info` is not valid UTF-8. The operation and
/// engine info cannot be changed. `data_change` is also immutable and is preserved for empty
/// commits. Use `true` for inserting or deleting rows or updating their values, even if the row
/// count stays the same. Use `false` for metadata-only changes, such as adding a nullable column
/// with `ALTER TABLE`, or compaction that rewrites files without changing any records. Build
/// validation rejects `ALTER TABLE` with `true` and blind append with `false`.
///
/// # Safety
///
/// `snapshot`, `engine_info`, and `engine` must be valid and are borrowed for this call.
/// `operation` must contain a valid [`KernelUpdateTableOperation`] discriminant. Any
/// other tag is undefined behavior.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn new_update_table_txn_builder(
    snapshot: Handle<SharedSnapshot>,
    operation: KernelUpdateTableOperation,
    engine_info: KernelStringSlice,
    data_change: bool,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let engine_info: KernelResult<String> =
            unsafe { TryFromStringSlice::try_from_slice(&engine_info) };
        engine_info.map(|engine_info| {
            let snapshot = unsafe { snapshot.clone_as_arc() };
            Box::new(snapshot.update_table(operation.into(), engine_info, data_change)).into()
        })
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Creates a builder with a connector-defined `operation` name and connector `engine_info`.
///
/// Returns an owned builder on success, or an error if either string is not valid UTF-8. Name
/// restrictions and intent are validated when the builder is built. See
/// [`UpdateTableOperation::Custom`] for name restrictions and compatibility across Kernel versions.
/// `data_change` has the same contract as in [`new_update_table_txn_builder`].
///
/// # Safety
///
/// `snapshot`, `operation`, `engine_info`, and `engine` must be valid and are borrowed for this
/// call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn new_update_table_txn_builder_with_custom_operation(
    snapshot: Handle<SharedSnapshot>,
    operation: KernelStringSlice,
    engine_info: KernelStringSlice,
    data_change: bool,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let operation: KernelResult<String> =
            unsafe { TryFromStringSlice::try_from_slice(&operation) };
        let engine_info: KernelResult<String> =
            unsafe { TryFromStringSlice::try_from_slice(&engine_info) };
        operation.and_then(|operation| {
            let engine_info = engine_info?;
            let snapshot = unsafe { snapshot.clone_as_arc() };
            Ok(Box::new(snapshot.update_table(
                UpdateTableOperation::Custom(operation),
                engine_info,
                data_change,
            ))
            .into())
        })
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Builds an update-table transaction with the default filesystem committer.
///
/// Returns an error if the operation name or configured intent is invalid.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `builder`,
/// including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_build(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        update_table_txn_builder_build_with_committer_impl(
            builder,
            extern_engine,
            Box::new(FileSystemCommitter::new()),
        )
    });
    unsafe { result.into_extern_result(&extern_engine) }
}

/// Builds a declarative update-table transaction with the default filesystem committer.
///
/// Use [`get_plan_executor_with_retention`](crate::plans::get_plan_executor_with_retention)
/// and [`get_plan_based_engine`](crate::plans::get_plan_based_engine). Commit requires the
/// executor to retain intermediate queries, including the `commitInfo` row.
///
/// # Errors
///
/// Returns an error for an invalid operation or intent, a missing plan executor, or an FFI
/// executor without a retention callback. Other executors report retention failures at commit.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `builder`,
/// including on error.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_build_declarative(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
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
        Ok(FfiUpdateTransaction::Declarative(txn).into_handle())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Builds an update-table transaction with a custom committer.
///
/// Returns an error if the operation name or configured intent is invalid.
///
/// # Safety
///
/// `builder`, `engine`, and `committer` must be valid handles. This call borrows `engine` and
/// unconditionally consumes both `builder` and `committer`, including when building returns an
/// error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_build_with_committer(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    engine: Handle<SharedExternEngine>,
    committer: Handle<MutableCommitter>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let committer = unsafe { committer.into_inner() };
        update_table_txn_builder_build_with_committer_impl(builder, engine, committer)
    });
    unsafe { result.into_extern_result(&engine) }
}

fn update_table_txn_builder_build_with_committer_impl(
    builder: UpdateTableTransactionBuilder,
    extern_engine: &dyn ExternEngine,
    committer: Box<dyn Committer>,
) -> Result<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = extern_engine.engine();
    let txn = FfiTransaction::new(builder.build(engine.as_ref())?, committer);
    Ok(FfiUpdateTransaction::Imperative(txn).into_handle())
}

/// Frees an update-table builder without building it.
///
/// # Safety
///
/// `builder` must be a valid handle and is consumed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_update_table_txn_builder(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
) {
    unsafe { builder.drop_handle() }
}

/// Attaches a correlation identifier to update transaction metric events.
///
/// Repeated calls replace the previous value. An empty value clears it.
///
/// # Safety
///
/// All handles and `correlation_id` must be valid. This call borrows `engine` and `correlation_id`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_correlation_id(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    correlation_id: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let correlation_id: KernelResult<String> =
            unsafe { TryFromStringSlice::try_from_slice(&correlation_id) };
        correlation_id.map(|id| Box::new(builder.with_correlation_id(id)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces the operation parameters recorded in `commitInfo`.
///
/// Duplicate keys are rejected by the FFI map decoder. This map replaces, rather than merges with,
/// the prior map. Dedicated parameters override same-named nested fields in connector commit
/// information.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `parameters`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_operation_parameters(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    parameters: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_nullable_string_map(
                builder,
                parameters,
                UpdateTableTransactionBuilder::with_operation_parameters,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces the operation metrics recorded in `commitInfo` before writes begin.
///
/// Duplicate keys are rejected by the FFI map decoder. Metrics supplied later through
/// [`Transaction::with_operation_metrics`] replace these builder metrics. Dedicated metrics
/// override the nested `operationMetrics` field in connector commit information.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `metrics`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_operation_metrics(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    metrics: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_nullable_string_map(
                builder,
                metrics,
                UpdateTableTransactionBuilder::with_operation_metrics,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Supplies one connector-defined `commitInfo` row to the update builder.
///
/// Repeated calls replace the previous row. Kernel-owned fields and dedicated operation
/// parameters or metrics take precedence over same-named fields in this row.
///
/// # Safety
///
/// All handles and `schema` must be valid. This call borrows `engine` and `schema` and
/// unconditionally consumes both `builder` and `commit_info`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_commit_info(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    commit_info: Handle<ExclusiveEngineData>,
    schema: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let commit_info = unsafe { commit_info.into_inner() };
        unsafe {
            apply_commit_info(
                builder,
                commit_info,
                schema,
                UpdateTableTransactionBuilder::with_commit_info,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds user-controlled domain metadata to the update builder.
///
/// Duplicate domains and add/remove conflicts are rejected when the builder is built.
///
/// # Safety
///
/// All handles and strings must be valid. This call borrows `engine`, `domain`, and `configuration`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_domain_metadata(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe {
            apply_domain_metadata(
                builder,
                domain,
                configuration,
                UpdateTableTransactionBuilder::with_domain_metadata,
            )
        }
        .map(|builder| Box::new(builder).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds a nullable top-level field described by a single-field engine schema.
///
/// # Safety
///
/// All handles and `field` must be valid. This call borrows `engine` and `field` and
/// unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_add_column(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    field: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        decode_single_field(field).map(|field| Box::new(builder.add_column(field)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds a nullable field beneath a nested parent path.
///
/// # Safety
///
/// All handles and nested pointers must be valid. This call borrows `engine`, `parent`, and `field`
/// and unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_add_column_at(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    parent: &FfiColumnName,
    field: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let parent = unsafe { parent.try_to_column_name() };
        parent
            .and_then(|parent| decode_single_field(field).map(|field| (parent, field)))
            .map(|(parent, field)| Box::new(builder.add_column_at(parent, field)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Changes the field at a possibly nested path from non-nullable to nullable.
///
/// # Safety
///
/// All handles and nested pointers must be valid. This call borrows `engine` and `column` and
/// unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_set_nullable(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    column: &FfiColumnName,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe { column.try_to_column_name() }
            .map(|column| Box::new(builder.set_nullable(column)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds or updates requested table properties from a borrowed string map. Repeated calls merge.
///
/// Copies keys and values before returning a replacement builder. Returns decoding errors here;
/// property and final-state validation runs at build.
///
/// # Safety
///
/// All handles and nested string slices must be valid for this call. Borrows `properties` and
/// `engine`, and unconditionally consumes `builder`, including on errors.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_table_properties_added(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    properties: &FfiStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe { properties.try_to_hash_map() }
            .map(|properties| Box::new(builder.with_table_properties_added(properties)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds requested table-property removals from a borrowed string array. Repeated calls accumulate
/// keys.
///
/// Copies keys before returning a replacement builder, or a decoding error. Build rejects Delta
/// property removals and overlap with additions. An absent ordinary key is a successful no-op.
///
/// # Safety
///
/// All handles and nested string slices must be valid for this call. Borrows `keys` and `engine`
/// and unconditionally consumes `builder`, including on errors.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_table_properties_removed(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    keys: FfiStringArray,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        unsafe { keys.try_to_strings() }
            .map(|keys| Box::new(builder.with_table_properties_removed(keys)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

fn decode_single_field(schema: &EngineSchema) -> KernelResult<delta_kernel::schema::StructField> {
    let mut fields = decode_engine_schema(schema)?.into_fields();
    match (fields.next(), fields.next()) {
        (Some(field), None) => Ok(field),
        _ => Err(delta_kernel::KernelError::invalid_transaction_state(
            "add-column schema must contain exactly one field",
        )),
    }
}

// ============================================================================
// Existing-table transaction FFI functions
// ============================================================================

/// Adds a transaction identifier for application `app_id` at `version` before commit.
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
pub unsafe extern "C" fn update_table_txn_with_transaction_id(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    app_id: KernelStringSlice,
    version: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let app_id: String = unsafe { TryFromStringSlice::try_from_slice(&app_id) }?;
        dispatch_update!(txn, try_map(|t| Ok(t.with_transaction_id(app_id, version))))
            .map(FfiUpdateTransaction::into_handle)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces operation metrics after writing and before commit.
///
/// This is the late-binding counterpart to the builder setter. It replaces builder metrics and
/// the nested `operationMetrics` field in connector commit information.
///
/// # Safety
///
/// All handles and nested map pointers must be valid. This call borrows `engine` and `metrics`
/// and unconditionally consumes `txn`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_operation_metrics(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    metrics: &FfiNullableStringMap,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        unsafe {
            apply_nullable_string_map(txn, metrics, FfiUpdateTransaction::with_operation_metrics)
        }?
        .map(FfiUpdateTransaction::into_handle)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Replaces the connector-defined `commitInfo` row on an imperative transaction before commit.
///
/// Kernel-owned fields and dedicated parameter or metric maps take precedence over same-named
/// fields in this row.
///
/// # Safety
///
/// All handles and `schema` must be valid. This call borrows `engine` and `schema` and
/// unconditionally consumes both `txn` and `commit_info`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_commit_info(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    commit_info: Handle<ExclusiveEngineData>,
    schema: &EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let commit_info = unsafe { commit_info.into_inner() };
        let txn = txn.into_imperative()?;
        unsafe { apply_commit_info(txn, commit_info, schema, FfiTransaction::with_commit_info) }
            .map(|txn| FfiUpdateTransaction::Imperative(txn).into_handle())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Free an existing-table transaction handle without committing.
///
/// # Safety
///
/// `txn` must be a valid handle and is consumed. Do not use or free it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_update_table_txn(txn: Handle<ExclusiveUpdateTableTransaction>) {
    unsafe { txn.drop_handle() }
}

/// Operations with stable Delta history names.
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum KernelUpdateTableOperation {
    Write = 0,
    StreamingUpdate = 1,
    AlterTable = 2,
    Delete = 3,
    Update = 4,
    Merge = 5,
    Optimize = 6,
    Reorg = 7,
}

impl From<KernelUpdateTableOperation> for UpdateTableOperation {
    fn from(value: KernelUpdateTableOperation) -> Self {
        match value {
            KernelUpdateTableOperation::Write => Self::Write,
            KernelUpdateTableOperation::StreamingUpdate => Self::StreamingUpdate,
            KernelUpdateTableOperation::AlterTable => Self::AlterTable,
            KernelUpdateTableOperation::Delete => Self::Delete,
            KernelUpdateTableOperation::Update => Self::Update,
            KernelUpdateTableOperation::Merge => Self::Merge,
            KernelUpdateTableOperation::Optimize => Self::Optimize,
            KernelUpdateTableOperation::Reorg => Self::Reorg,
        }
    }
}

/// Add domain metadata to the transaction. The domain metadata will be written to the Delta log
/// as a `domainMetadata` action when the transaction is committed.
///
/// `domain` identifies the metadata domain (e.g. `"myApp"`). `configuration` is an arbitrary
/// string value associated with the domain (typically JSON).
///
/// Each domain can only appear once per transaction. Setting metadata for multiple distinct
/// domains is allowed. Duplicate domains or setting and removing the same domain in a single
/// transaction will cause the commit to fail.
///
/// # Safety
///
/// All handles and strings must be valid. This call borrows `engine`, `domain`, and `configuration`
/// and unconditionally consumes `txn`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_domain_metadata(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    domain: KernelStringSlice,
    configuration: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        unsafe {
            apply_domain_metadata(
                txn,
                domain,
                configuration,
                FfiUpdateTransaction::with_domain_metadata,
            )
        }?
        .map(FfiUpdateTransaction::into_handle)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Stages a domain-metadata tombstone that preserves the previous configuration.
///
/// # Safety
///
/// All handles and `domain` must be valid. This call borrows `engine` and `domain` and
/// unconditionally consumes `txn`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_domain_metadata_removed(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    domain: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        let domain: String = unsafe { TryFromStringSlice::try_from_slice(&domain) }?;
        dispatch_update!(txn, try_map(|t| Ok(t.with_domain_metadata_removed(domain))))
            .map(FfiUpdateTransaction::into_handle)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Adds a domain-metadata removal to the builder.
///
/// # Safety
///
/// All handles and `domain` must be valid. This call borrows `engine` and `domain` and
/// unconditionally consumes `builder`, including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_domain_metadata_removed(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
    domain: KernelStringSlice,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let builder = unsafe { *builder.into_inner() };
        let domain: KernelResult<String> = unsafe { TryFromStringSlice::try_from_slice(&domain) };
        domain.map(|domain| Box::new(builder.with_domain_metadata_removed(domain)).into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Set an explicit row-tracking high-water mark for this transaction.
///
/// Use this when coordinating row IDs with another system. In both modes, Kernel assigns
/// row-tracking fields to added files and rejects a mark below the value it calculates.
/// [`update_table_txn_with_domain_metadata`] cannot modify `delta.rowTracking` or other
/// system-controlled domains.
///
/// Returns the updated transaction handle, or an error if the transaction already has an explicit
/// high-water mark. Table-feature and current-table-state validation occurs during commit.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `txn`,
/// including on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_row_tracking_high_water_mark(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    high_water_mark: i64,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { *txn.into_inner() };
        dispatch_update!(
            txn,
            try_map(|t| t.with_row_tracking_high_water_mark(high_water_mark))
        )
        .map(FfiUpdateTransaction::into_handle)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Stages `file` as the root manifest for an imperative transaction.
///
/// # Safety
///
/// All handles, `file`, and its nested path slice must be valid. This call borrows `engine` and
/// `file` and unconditionally consumes `txn`, including on error.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_with_root_manifest_file(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    file: &FileMeta,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.into_inner() };
        with_root_manifest_file_impl(txn.into_imperative()?, file)
    });
    unsafe { result.into_extern_result(&engine) }
}

#[cfg(feature = "adaptive-metadata-in-dev")]
fn with_root_manifest_file_impl(
    txn: FfiTransaction,
    file: &FileMeta,
) -> KernelResult<Handle<ExclusiveUpdateTableTransaction>> {
    let path: &str = unsafe { TryFromStringSlice::try_from_slice(&file.path) }?;
    let location = Url::parse(path)?;
    let size = file
        .size
        .try_into()
        .map_err(|_| delta_kernel::KernelError::generic("manifest size does not fit a FileSize"))?;
    let delta_file = delta_kernel::FileMeta {
        location,
        last_modified: file.last_modified,
        size,
    };
    let txn = txn.try_map(|txn| txn.with_root_manifest_file(delta_file))?;
    Ok(FfiUpdateTransaction::Imperative(txn).into_handle())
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
/// `engine` must be a valid borrowed handle. A non-null `txn` must point to a valid transaction
/// handle, borrowed for this call; null returns an error. `collations` and its string payloads
/// must remain valid for this call and follow the [`crate::FfiSlice`] contract.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_stats_schema_with_collations(
    txn: *const Handle<ExclusiveUpdateTableTransaction>,
    collations: FfiStringArray,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<crate::SharedSchema>> {
    let engine = unsafe { engine.as_ref() };
    let result = crate::panic::catch_panic(|| -> KernelResult<_> {
        let txn = unsafe { txn.as_ref() }
            .ok_or_else(|| delta_kernel::KernelError::generic("transaction must not be null"))?;
        let collations = unsafe { collations.try_to_strings() }?;
        let txn = unsafe { txn.as_ref() };
        let schema = dispatch_update!(txn, |t| t.stats_schema_with_collations(&collations))?;
        Ok(schema.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Stages a write-metadata relation via [`Transaction::stage_file_additions_ref`].
///
/// The first four columns are `path STRING`, `partitionValues MAP<STRING, nullable STRING>`,
/// `size LONG`, and `modificationTime LONG`. All four must be non-null and in that order.
/// Next comes nullable `stats STRUCT`, which must include the table's statistics fields.
/// Use [`update_table_txn_stats_schema_with_collations`] to obtain the statistics type.
///
/// Optionally append nullable `tags MAP<STRING, nullable STRING>` and/or nullable
/// `clusteringProvider STRING`, in that order. Use null for files without a value. Only set
/// a provider for files clustered by this operation on a table with the clustering writer feature.
///
/// Supply the actual schema of the retained relation. All add relations in one transaction
/// must have identical schemas. Kernel checks the schema at staging and validates rows at commit.
/// Keep the relation available through commit. Use a nonempty ID distinct from the decimal IDs
/// generated for retained query results.
///
/// # Errors
///
/// Returns `MissingDataError` for a null schema, `UnsupportedError` for an
/// imperative transaction and `InvalidTransactionStateError` for a transaction invalidated by
/// [`update_table_txn_add_files`]. Invalid relation schemas fail at staging.
///
/// # Safety
///
/// Consumes a valid `txn` even on error. Commit or free the replacement handle on success.
/// Borrows a valid `engine` and `relation_id`. A non-null `schema` must point to a valid
/// descriptor for this call. Its visitor and context must remain valid for the call. The
/// visitor must not retain the visitor state or unwind across the C boundary.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_stage_file_additions_ref(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    relation_id: KernelStringSlice,
    schema: *const EngineSchema,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveUpdateTableTransaction>> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<_> {
        let mut txn = unsafe { txn.into_inner() };
        let inner = match txn.as_mut() {
            FfiUpdateTransaction::Declarative(inner) => inner,
            FfiUpdateTransaction::Imperative(_) => {
                return Err(KernelError::unsupported(
                    "Retained relations require declarative mode",
                ));
            }
            FfiUpdateTransaction::RejectedInput => {
                return Err(FfiUpdateTransaction::rejected_input());
            }
        };
        let id: String = unsafe { TryFromStringSlice::try_from_slice(&relation_id) }?;
        if id.is_empty() {
            return Err(KernelError::generic(
                "File additions require a non-empty relation id",
            ));
        }
        let schema = unsafe { schema.as_ref() }
            .ok_or_else(|| KernelError::missing_data("file additions schema"))?;
        let schema = Arc::new(decode_engine_schema(schema)?);
        inner.stage_file_additions_ref(RelationRef::new(id, schema))?;
        Ok(txn.into())
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Stages engine data on an imperative transaction.
///
/// On a declarative transaction, this void call discards all staged state and invalidates the
/// transaction. Subsequent fallible operations return `InvalidTransactionStateError`. Free the
/// invalidated handle with [`free_update_table_txn`] and rebuild the transaction.
///
/// # Safety
///
/// Both handles must be valid. This call mutably borrows `txn` and consumes `write_metadata`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_add_files(
    mut txn: Handle<ExclusiveUpdateTableTransaction>,
    write_metadata: Handle<ExclusiveEngineData>,
) {
    let txn = unsafe { txn.as_mut() };
    let write_metadata = unsafe { write_metadata.into_inner() };
    txn.stage_file_additions(write_metadata);
}

/// Stages selected files for removal on an imperative transaction. The files remain in storage.
///
/// `data` must use the scan-row schema and be derived from scan metadata. The removal selection
/// must select only rows active in the original scan selection vector.
///
/// A null or empty selection vector selects every row. Use it only when every row is active and
/// intended for removal. The engine-data handle is consumed even on error, while the transaction
/// and engine handles remain owned by the caller.
///
/// # Safety
///
/// All handles must be valid. This call mutably borrows `txn`, borrows `engine` and the selection
/// vector, and unconditionally consumes `data`, including on error. When `selection_vector` is
/// non-null and `selection_vector_len` is nonzero, it must address that many readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_remove_files(
    mut txn: Handle<ExclusiveUpdateTableTransaction>,
    data: Handle<ExclusiveEngineData>,
    selection_vector: *const u8,
    selection_vector_len: usize,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<bool> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| -> KernelResult<bool> {
        let data = unsafe { data.into_inner() };
        let txn = unsafe { txn.as_mut() };
        let selection_vector = if selection_vector.is_null() || selection_vector_len == 0 {
            vec![]
        } else {
            let raw = unsafe { std::slice::from_raw_parts(selection_vector, selection_vector_len) };
            raw.iter().map(|&value| value != 0).collect()
        };
        let filtered = FilteredEngineData::try_new(data, selection_vector)?;
        txn.imperative_mut()?.stage_file_removals(filtered);
        Ok(true)
    });
    unsafe { result.into_extern_result(&engine) }
}

/// Marks the update as a blind append assertion.
///
/// # Safety
///
/// `builder` must be valid and is consumed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_builder_with_blind_append(
    builder: Handle<ExclusiveUpdateTableTransactionBuilder>,
) -> Handle<ExclusiveUpdateTableTransactionBuilder> {
    let builder = unsafe { *builder.into_inner() };
    Box::new(builder.with_blind_append()).into()
}

/// Attempt to commit a transaction to the table. On success, returns a handle to the
/// [`CommittedTransaction`] from which the caller can read the version and the optional
/// post-commit snapshot. The returned handle must be freed with [`free_committed_transaction`].
///
/// Returns an error if the commit fails. The FFI surfaces conflicted and retryable
/// `CommitResult` variants as errors today (see TODO on `commit_result_to_committed_handle`).
/// If the call reports a panic, the commit outcome may be unknown. Reconcile the table state
/// before attempting another commit.
///
/// # Safety
///
/// Both handles must be valid. This call borrows `engine` and unconditionally consumes `txn`,
/// including on error. Do not use or free `txn` afterward.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_commit(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<Handle<ExclusiveCommittedTransaction>> {
    let extern_engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.into_inner() };
        let engine = extern_engine.engine();
        txn.commit(engine.as_ref())
    });
    unsafe { result.into_extern_result(&extern_engine) }
}
