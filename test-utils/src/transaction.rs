//! Runs integration test transactions in a scoped execution mode.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::arrow::array::{ArrayRef, RecordBatch};
use delta_kernel::committer::{Committer, FileSystemCommitter};
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::Scalar;
use delta_kernel::object_store::DynObjectStore;
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::test_modes::TestTransactionType;
pub use delta_kernel::transaction::test_modes::TransactionTestHelper;
use delta_kernel::transaction::{
    CommitResult, Transaction, TransactionBuilder, UpdateTable, UpdateTableOperation,
    UpdateTableTransactionBuilder,
};
use delta_kernel::{Engine, EngineData, KernelResult, Result, Snapshot, SnapshotRef};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::TaskExecutor;
use url::Url;

use crate::read_actions_from_commit;
use crate::table_builder::{TestTable, TestTableBuilder};

/// Uses opaque EngineData batches and the engine's commit writer.
pub fn imperative() -> CommitMode<delta_kernel::transaction::Imperative> {
    CommitMode::local()
}

/// Stages retained relations and commits using a scoped plan executor.
#[cfg(feature = "declarative-plans")]
pub fn declarative() -> CommitMode<delta_kernel::transaction::Declarative> {
    CommitMode::local()
}

/// Keeps staged inputs available from the first batch through commit.
pub struct CommitMode<M: TransactionTestHelper> {
    helper: M,
    state: M::State,
}

impl<M: TransactionTestHelper> CommitMode<M> {
    /// Whether staging validates named relation schemas before commit.
    pub fn uses_relations(&self) -> bool {
        M::USES_RELATIONS
    }

    /// Builds a fixture whose create and data commits use this transaction mode.
    pub fn build_table(&self, builder: TestTableBuilder) -> Result<TestTable> {
        builder.build_in::<M>()
    }

    /// Creates a scope for local table URLs.
    pub fn local() -> Self {
        Self::with_store(None)
    }

    /// Creates a new scope that accesses the same object store as the test engine.
    pub fn for_store(&self, store: Arc<DynObjectStore>) -> Self {
        Self::with_store(Some(store))
    }

    pub(crate) fn with_store(store: Option<Arc<DynObjectStore>>) -> Self {
        let helper = M::default();
        let state = helper.new_state(store);
        Self { helper, state }
    }

    /// Writes column arrays to the table in a single commit.
    pub async fn insert_data<E: TaskExecutor>(
        &self,
        snapshot: Arc<Snapshot>,
        engine: &Arc<DefaultEngine<E>>,
        columns: Vec<ArrayRef>,
    ) -> Result<CommitResult<UpdateTable, M>> {
        self.insert_data_with(
            snapshot,
            engine,
            columns,
            Box::new(FileSystemCommitter::new()),
            "WRITE",
            /* data_change */ true,
            /* is_blind_append */ false,
        )
        .await
    }

    /// Inserts rows and reads the committed version when the writer omits the snapshot.
    pub async fn insert_data_and_load<E: TaskExecutor>(
        &self,
        snapshot: SnapshotRef,
        engine: &Arc<DefaultEngine<E>>,
        columns: Vec<ArrayRef>,
    ) -> Result<SnapshotRef> {
        let root = snapshot.table_root().clone();
        let committed = self
            .insert_data(snapshot, engine, columns)
            .await?
            .unwrap_committed();
        if !M::USES_RELATIONS {
            return Ok(committed
                .post_commit_snapshot()
                .expect("post-commit snapshot")
                .clone());
        }
        assert!(committed.post_commit_snapshot().is_none());
        Snapshot::builder_for(root)
            .at_version(committed.commit_version())
            .build(engine.as_ref())
    }

    /// Writes column arrays with the specified transaction and committer options.
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_data_with<E: TaskExecutor>(
        &self,
        snapshot: Arc<Snapshot>,
        engine: &Arc<DefaultEngine<E>>,
        columns: Vec<ArrayRef>,
        committer: Box<dyn Committer>,
        operation: &str,
        data_change: bool,
        is_blind_append: bool,
    ) -> Result<CommitResult<UpdateTable, M>> {
        let arrow_schema = TryFromKernel::try_from_kernel(snapshot.schema().as_ref())
            .map_err(delta_kernel::KernelError::from)?;
        let batch = RecordBatch::try_new(Arc::new(arrow_schema), columns)
            .map_err(|e| delta_kernel::KernelError::generic(e.to_string()))?;
        let operation = match operation {
            "WRITE" => UpdateTableOperation::Write,
            "STREAMING UPDATE" => UpdateTableOperation::StreamingUpdate,
            "ALTER TABLE" => UpdateTableOperation::AlterTable,
            "DELETE" => UpdateTableOperation::Delete,
            "UPDATE" => UpdateTableOperation::Update,
            "MERGE" => UpdateTableOperation::Merge,
            "OPTIMIZE" => UpdateTableOperation::Optimize,
            "REORG" => UpdateTableOperation::Reorg,
            operation => UpdateTableOperation::Custom(operation.to_string()),
        };
        let mut builder = snapshot.update_table(operation, "test-utils", data_change);
        if is_blind_append {
            builder = builder.with_blind_append();
        }
        let mut txn = builder.build_in(self, engine.as_ref(), committer)?;
        txn.ack_column_defaults();

        let write_state = txn.write_state()?;
        let write_context = write_state.write_context_builder().build()?;
        let add_files_metadata = engine
            .write_parquet(&ArrowEngineData::new(batch), &write_context)
            .await?;
        txn.add_files_in(self, add_files_metadata)?;

        txn.commit_in(self, engine.as_ref())
    }

    /// Writes a data batch and returns its post-commit snapshot.
    pub async fn write_batch_to_table(
        &self,
        snapshot: &Arc<Snapshot>,
        engine: &DefaultEngine<impl delta_kernel_default_engine::executor::TaskExecutor>,
        data: RecordBatch,
        partition_values: HashMap<String, Scalar>,
    ) -> Result<Arc<Snapshot>> {
        let mut txn = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "DefaultEngine", true)
            .build_in(self, engine, Box::new(FileSystemCommitter::new()))?;
        txn.ack_column_defaults();
        let write_state = txn.write_state()?;
        let write_context = if txn.logical_partition_columns().is_empty() {
            assert!(
                partition_values.is_empty(),
                "partition_values should be empty for unpartitioned tables"
            );
            write_state.write_context_builder().build()?
        } else {
            write_state
                .write_context_builder()
                .with_partition_values(partition_values)
                .build()?
        };
        let add_meta = engine
            .write_parquet(&ArrowEngineData::new(data), &write_context)
            .await?;
        txn.add_files_in(self, add_meta)?;
        txn.commit_and_load(self, engine)
    }

    /// Creates the configured table and loads its first snapshot.
    pub fn create_table_and_load_snapshot(
        &self,
        table_path: &str,
        schema: SchemaRef,
        engine: &dyn Engine,
        properties: &[(&str, &str)],
    ) -> delta_kernel::Result<Arc<Snapshot>> {
        let _ = create_table(table_path, schema, "Test/1.0", true)
            .with_table_properties(properties.to_vec())
            .build_in(self, engine, Box::new(FileSystemCommitter::new()))?
            .commit_in(self, engine)?;

        let table_url = delta_kernel::try_parse_uri(table_path)?;
        Snapshot::builder_for(table_url).build(engine)
    }

    /// Removes the files selected by a full scan and returns the committed removes.
    pub fn remove_all_and_get_remove_actions(
        &self,
        snapshot: &Arc<Snapshot>,
        table_url: &Url,
        engine: &impl Engine,
    ) -> Result<Vec<serde_json::Value>> {
        let scan = snapshot.clone().scan_builder().build()?;
        let all_scan_metadata: Vec<_> = scan.scan_metadata(engine)?.collect::<Result<Vec<_>>>()?;

        let mut txn = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "DefaultEngine", true)
            .build_in(self, engine, Box::new(FileSystemCommitter::new()))?;
        for sm in all_scan_metadata {
            txn.remove_files_in(self, sm.scan_files)?;
        }
        let committed = match txn.commit_in(self, engine)? {
            CommitResult::Committed(c) => c,
            _ => panic!("Transaction should be committed"),
        };
        Ok(read_actions_from_commit(
            table_url,
            committed.commit_version(),
            "remove",
        )?)
    }

    /// Builds the configured transaction using the selected execution mode.
    pub fn build<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, M>> {
        self.helper.build_txn(builder, engine, committer)
    }

    /// Opens a write transaction on the supplied snapshot.
    pub fn begin_transaction(
        &self,
        snapshot: SnapshotRef,
        engine: &dyn Engine,
    ) -> Result<Transaction<UpdateTable, M>> {
        self.begin_transaction_with(
            snapshot,
            engine,
            UpdateTableOperation::Write,
            "test-utils",
            true,
            |builder| builder,
        )
    }

    /// Configures a transaction before selecting its execution mode.
    pub fn begin_transaction_with(
        &self,
        snapshot: SnapshotRef,
        engine: &dyn Engine,
        operation: UpdateTableOperation,
        engine_info: impl Into<String>,
        data_change: bool,
        configure: impl FnOnce(UpdateTableTransactionBuilder) -> UpdateTableTransactionBuilder,
    ) -> Result<Transaction<UpdateTable, M>> {
        self.build(
            configure(snapshot.update_table(operation, engine_info, data_change)),
            engine,
            Box::new(FileSystemCommitter::new()),
        )
    }

    /// Loads the latest snapshot and starts a write transaction.
    pub fn load_and_begin_transaction(
        &self,
        root: impl AsRef<str>,
        engine: &dyn Engine,
    ) -> Result<Transaction<UpdateTable, M>> {
        self.begin_transaction(Snapshot::builder_for(root).build(engine)?, engine)
    }

    /// Loads the latest snapshot and applies the supplied transaction configuration.
    pub fn load_and_begin_transaction_with(
        &self,
        root: impl AsRef<str>,
        engine: &dyn Engine,
        operation: UpdateTableOperation,
        engine_info: impl Into<String>,
        data_change: bool,
        configure: impl FnOnce(UpdateTableTransactionBuilder) -> UpdateTableTransactionBuilder,
    ) -> Result<Transaction<UpdateTable, M>> {
        self.begin_transaction_with(
            Snapshot::builder_for(root).build(engine)?,
            engine,
            operation,
            engine_info,
            data_change,
            configure,
        )
    }
}
/// Imports the shared mode and operations used in transaction integration tests.
pub mod prelude {
    #[cfg(feature = "declarative-plans")]
    pub use super::declarative;
    pub use super::{
        CommitMode, TestTransaction, TestTransactionBuilder, TestUpdateTransaction,
        TransactionTestHelper, imperative,
    };
}

/// Builds a transaction while preserving the options set on the builder.
pub trait TestTransactionBuilder<T: TestTransactionType> {
    /// Selects the test's mode before building the transaction.
    fn build_in<M: TransactionTestHelper>(
        self,
        mode: &CommitMode<M>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, M>>;
}

impl<T: TestTransactionType> TestTransactionBuilder<T> for TransactionBuilder<T> {
    fn build_in<M: TransactionTestHelper>(
        self,
        mode: &CommitMode<M>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, M>> {
        mode.build(self, engine, committer)
    }
}

/// Stages and commits file actions in the mode selected by the test.
pub trait TestTransaction<S, M: TransactionTestHelper> {
    /// Builds synthetic file metadata with the transaction's physical stats schema.
    fn add_file_metadata(
        &self,
        files: Vec<(&str, i64, i64, Option<i64>)>,
    ) -> KernelResult<Box<dyn EngineData>>;

    /// Stages the metadata produced by the test's data writer.
    fn add_files_in(&mut self, mode: &CommitMode<M>, data: Box<dyn EngineData>)
    -> KernelResult<()>;
    /// Commits the transaction and returns a snapshot of the committed version.
    fn commit_and_load(self, mode: &CommitMode<M>, engine: &dyn Engine) -> Result<SnapshotRef>
    where
        S: std::fmt::Debug;

    /// Commits against the scope that retains this transaction's inputs.
    fn commit_in(self, mode: &CommitMode<M>, engine: &dyn Engine) -> Result<CommitResult<S, M>>;
}
impl<S: 'static, M: TransactionTestHelper> TestTransaction<S, M> for Transaction<S, M> {
    fn add_file_metadata(
        &self,
        files: Vec<(&str, i64, i64, Option<i64>)>,
    ) -> KernelResult<Box<dyn EngineData>> {
        let schema = schema_ref! {
            ..(self.add_files_schema().fields().filter(|field| field.name() != "stats")),
            nullable "stats": (self.stats_schema()?),
        };
        crate::create_add_files_metadata(&schema, files)
    }

    fn add_files_in(
        &mut self,
        mode: &CommitMode<M>,
        data: Box<dyn EngineData>,
    ) -> KernelResult<()> {
        mode.helper.add_files(self, data, &mode.state)
    }
    fn commit_and_load(self, mode: &CommitMode<M>, engine: &dyn Engine) -> Result<SnapshotRef>
    where
        S: std::fmt::Debug,
    {
        mode.helper.commit_and_reload(self, engine, &mode.state)
    }

    fn commit_in(self, mode: &CommitMode<M>, engine: &dyn Engine) -> Result<CommitResult<S, M>> {
        mode.helper.commit(self, engine, &mode.state)
    }
}
/// Stages changes to existing files in either execution mode.
pub trait TestUpdateTransaction<M: TransactionTestHelper> {
    /// Stages the selected scan-file rows for removal.
    fn remove_files_in(
        &mut self,
        mode: &CommitMode<M>,
        files: FilteredEngineData,
    ) -> KernelResult<()>;
    /// Stages a descriptor map and its matching scan rows.
    fn update_deletion_vectors_in(
        &mut self,
        mode: &CommitMode<M>,
        descriptors: std::collections::HashMap<
            String,
            delta_kernel::actions::deletion_vector::DeletionVectorDescriptor,
        >,
        files: impl delta_kernel::ResultIterator<FilteredEngineData>,
    ) -> Result<()>;
}
impl<M: TransactionTestHelper> TestUpdateTransaction<M> for Transaction<UpdateTable, M> {
    fn remove_files_in(
        &mut self,
        mode: &CommitMode<M>,
        files: FilteredEngineData,
    ) -> KernelResult<()> {
        mode.helper.remove_files(self, files, &mode.state)
    }
    fn update_deletion_vectors_in(
        &mut self,
        mode: &CommitMode<M>,
        descriptors: std::collections::HashMap<
            String,
            delta_kernel::actions::deletion_vector::DeletionVectorDescriptor,
        >,
        files: impl delta_kernel::ResultIterator<FilteredEngineData>,
    ) -> Result<()> {
        mode.helper
            .update_deletion_vectors(self, descriptors, files, &mode.state)
    }
}
#[cfg(feature = "declarative-plans")]
#[rstest_reuse::template]
#[export]
#[rstest]
pub fn commit_modes(
    #[values(imperative(), declarative())] txn_mode: CommitMode<impl TransactionTestHelper>,
) {
}

#[cfg(not(feature = "declarative-plans"))]
#[rstest_reuse::template]
#[export]
#[rstest]
pub fn commit_modes(#[values(imperative())] txn_mode: CommitMode<impl TransactionTestHelper>) {}
