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
mod tests;
