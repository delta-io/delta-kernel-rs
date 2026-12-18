//! Execution-mode adapters and committers for shared transaction unit tests.
//!
//! Apply `test_all_txn_modes` to a test with a `helper: impl TransactionTestHelper` argument. Keep
//! its state alive from staging through commit so declarative inputs remain available.

use std::backtrace::Backtrace;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest_reuse::template;

use crate::arrow::array::{RecordBatch, new_null_array};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
#[cfg(feature = "declarative-plans")]
use crate::engine::DelegatingEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_conversion::TryFromArrow;
use crate::engine::arrow_conversion::TryIntoArrow;
use crate::engine::arrow_data::ArrowEngineData;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_data::EngineDataArrowExt;
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::SyncEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine_data::FilteredEngineData;
use crate::object_store::DynObjectStore;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
#[cfg(feature = "declarative-plans")]
use crate::schema::StructType;
use crate::schema::schema_ref;
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
use crate::transaction::{
    CommitResult, CreateTable, ExecutionMode, Imperative, Transaction, TransactionBuilder,
    TransactionType, UpdateTable,
};
use crate::unit_test_utils::create_valid_add_file_batch;
use crate::{
    Engine, EngineData, KernelError, KernelResult, KernelResultIterator, Result, Snapshot,
    SnapshotRef,
};

/// Runs transaction scenarios against either opaque batches or retained relations.
pub(super) trait TransactionTestHelper: ExecutionMode {
    /// State that keeps staged inputs available through commit.
    type State;

    /// Creates staging state; use `None` for local files and `Some(store)` for other storage.
    fn new_state(&self, store: Option<Arc<DynObjectStore>>) -> Self::State;

    /// Builds the configured transaction in this execution mode.
    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
    ) -> Result<Transaction<T, Self>>;

    /// Stages an add-file metadata batch in the selected execution mode.
    fn stage_file_additions<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        state: &Self::State,
    ) -> KernelResult<()>;

    /// Stages only the selected scan-metadata rows for removal.
    fn stage_file_removals(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        state: &Self::State,
    ) -> KernelResult<()>;

    /// Reloads the committed version for assertions shared by both execution modes.
    fn commit_and_reload<S: std::fmt::Debug + 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        state: &Self::State,
    ) -> Result<SnapshotRef> {
        let root = txn.effective_table_config.table_root().clone();
        let committed = self
            .commit(txn, engine, committer, state)?
            .unwrap_committed();
        Snapshot::builder_for(root)
            .at_version(committed.commit_version())
            .build(engine)
    }

    /// Commits in the selected mode, preserving recoverable outcomes for the caller.
    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        state: &Self::State,
    ) -> Result<CommitResult<S, Self>>;
}

impl TransactionTestHelper for Imperative {
    type State = ();

    fn new_state(&self, _store: Option<Arc<DynObjectStore>>) {}

    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
    ) -> Result<Transaction<T, Self>> {
        T::build(builder, engine)
    }

    fn stage_file_additions<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        _state: &Self::State,
    ) -> KernelResult<()> {
        txn.stage_file_additions(metadata);
        Ok(())
    }

    fn stage_file_removals(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        _state: &Self::State,
    ) -> KernelResult<()> {
        txn.stage_file_removals(metadata);
        Ok(())
    }

    fn commit_and_reload<S: std::fmt::Debug + 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        state: &Self::State,
    ) -> Result<SnapshotRef> {
        let root = txn.effective_table_config.table_root().clone();
        let committed = self
            .commit(txn, engine, committer, state)?
            .unwrap_committed();
        let snapshot = committed
            .post_commit_snapshot()
            .expect("imperative commits must return a post-commit snapshot")
            .clone();
        let reloaded = Snapshot::builder_for(root)
            .at_version(committed.commit_version())
            .build(engine)?;
        assert_eq!(snapshot.version(), reloaded.version());
        assert_eq!(snapshot.schema(), reloaded.schema());
        Ok(snapshot)
    }

    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        _state: &Self::State,
    ) -> Result<CommitResult<S, Self>> {
        txn.commit(engine, committer)
    }
}

#[cfg(feature = "declarative-plans")]
impl TransactionTestHelper for Declarative {
    type State = SyncPlanExecutor;

    fn new_state(&self, store: Option<Arc<DynObjectStore>>) -> Self::State {
        SyncPlanExecutor::new(store)
    }

    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
    ) -> Result<Transaction<T, Self>> {
        T::build(builder.with_execution_mode::<Self>(), engine)
    }

    fn stage_file_additions<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        state: &Self::State,
    ) -> KernelResult<()> {
        txn.stage_file_additions_ref(retain_metadata(state, "adds", metadata)?)?;
        Ok(())
    }

    fn stage_file_removals(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        state: &Self::State,
    ) -> KernelResult<()> {
        txn.stage_file_removals_ref(retain_metadata(
            state,
            "removes",
            metadata.apply_selection_vector()?,
        )?)?;
        Ok(())
    }

    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        state: &Self::State,
    ) -> Result<CommitResult<S, Self>> {
        let commit_engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
            .with_evaluation_handler(engine.evaluation_handler())
            .with_storage_handler(engine.storage_handler())
            .with_json_handler(engine.json_handler())
            .with_parquet_handler(engine.parquet_handler())
            .with_plan_executor(Arc::new(state.clone()));
        txn.commit_declarative(&commit_engine, committer)
    }
}

/// Dispatches generic test construction to each transaction type's specialized builder.
pub(super) trait TestTransactionType: TransactionType + Sized {
    /// Builds the transaction using the selected execution mode.
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
    ) -> Result<Transaction<Self, M>>;
}

impl TestTransactionType for CreateTable {
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
    ) -> Result<Transaction<Self, M>> {
        builder.build(engine)
    }
}

impl TestTransactionType for UpdateTable {
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
    ) -> Result<Transaction<Self, M>> {
        builder.build(engine)
    }
}

#[cfg(feature = "declarative-plans")]
#[template]
#[rstest]
fn test_all_txn_modes(
    #[values(
        crate::transaction::Imperative::default(),
        crate::transaction::Declarative::default()
    )]
    helper: impl TransactionTestHelper,
) {
}

#[cfg(not(feature = "declarative-plans"))]
#[template]
#[rstest]
fn test_all_txn_modes(
    #[values(crate::transaction::Imperative::default())] helper: impl TransactionTestHelper,
) {
}

#[cfg(feature = "declarative-plans")]
fn retain_metadata(
    state: &SyncPlanExecutor,
    name: &str,
    metadata: Box<dyn EngineData>,
) -> KernelResult<RelationRef> {
    let batch = metadata.try_into_record_batch()?;
    let schema = Arc::new(StructType::try_from_arrow(batch.schema())?);
    state.create_ref(name, schema, batch)
}

/// Stages a valid add whose null statistics use the transaction's complete statistics schema.
pub(super) fn add_dummy_file<S: 'static, M: TransactionTestHelper>(
    helper: &M,
    txn: &mut Transaction<S, M>,
    state: &M::State,
) -> KernelResult<()> {
    helper.stage_file_additions(
        txn,
        Box::new(ArrowEngineData::new(dummy_add_file(txn)?)),
        state,
    )
}

/// Builds one valid add using the transaction's statistics schema.
pub(super) fn dummy_add_file<S, M: ExecutionMode>(
    txn: &Transaction<S, M>,
) -> KernelResult<RecordBatch> {
    let batch = create_valid_add_file_batch(false);
    let schema = schema_ref! {
        ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
        nullable "stats": (txn.stats_schema()?),
    };
    let arrow_schema: Arc<crate::arrow::datatypes::Schema> =
        Arc::new(schema.as_ref().try_into_arrow()?);
    let columns = arrow_schema
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "stats" {
                new_null_array(field.data_type(), batch.num_rows())
            } else {
                batch.column_by_name(field.name()).unwrap().clone()
            }
        })
        .collect();
    RecordBatch::try_new(arrow_schema, columns).map_err(KernelError::from)
}

/// Fails submissions with a chosen error and can allow an explicit retry to succeed.
pub(super) struct FailingCommitter {
    pub(super) calls: Arc<AtomicUsize>,
    with_backtrace: bool,
    retryable: bool,
    fail_once: bool,
}

impl FailingCommitter {
    /// Returns an I/O error on submission, optionally wrapped in a backtrace.
    pub(super) fn io(with_backtrace: bool) -> Self {
        Self {
            calls: Arc::default(),
            with_backtrace,
            retryable: true,
            fail_once: false,
        }
    }

    /// Returns a terminal error on submission.
    pub(super) fn terminal() -> Self {
        Self {
            retryable: false,
            ..Self::io(false)
        }
    }

    /// Allows submissions after the first failure to use the filesystem committer.
    pub(super) fn succeed_on_retry(mut self) -> Self {
        self.fail_once = true;
        self
    }

    fn submit(
        &self,
        commit: impl FnOnce() -> KernelResult<CommitResponse>,
    ) -> KernelResult<CommitResponse> {
        let attempt = self.calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_once && attempt > 0 {
            return commit();
        }
        let error = if self.retryable {
            KernelError::IOError(std::io::Error::other("simulated IO error"))
        } else {
            KernelError::generic("simulated commit error")
        };
        Err(if self.with_backtrace {
            KernelError::Backtraced {
                source: Box::new(error),
                backtrace: Box::new(Backtrace::force_capture()),
            }
        } else {
            error
        })
    }
}

impl Committer for FailingCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.submit(|| FileSystemCommitter::new().commit(engine, actions, metadata))
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.submit(|| FileSystemCommitter::new().commit_declarative(engine, actions, metadata))
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        panic!("publish must not be called")
    }
}
