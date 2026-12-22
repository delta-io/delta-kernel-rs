//! Execution-mode adapters for unit and integration tests.
//!
//! Keep a mode's staging state alive from the first staged input through the commit or retry.

#[cfg(test)]
use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(test)]
pub(super) use test_utils::test_all_txn_modes;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
#[cfg(test)]
use crate::arrow::array::{RecordBatch, new_null_array};
use crate::committer::Committer;
#[cfg(test)]
use crate::committer::{CommitMetadata, CommitResponse, FileSystemCommitter, PublishMetadata};
#[cfg(feature = "declarative-plans")]
use crate::engine::DelegatingEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_conversion::TryFromArrow;
#[cfg(test)]
use crate::engine::arrow_conversion::TryIntoArrow;
#[cfg(test)]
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
use crate::plans::{PlanBuilder, PlanExecutor, RelationRef};
#[cfg(feature = "declarative-plans")]
use crate::scan::log_replay::scan_row_schema_with_parsed_columns;
#[cfg(any(test, feature = "declarative-plans"))]
use crate::schema::schema_ref;
#[cfg(feature = "declarative-plans")]
use crate::schema::{StructType, ToSchema};
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
use crate::transaction::{
    CommitResult, CreateTable, ExecutionMode, Imperative, Transaction, TransactionBuilder,
    TransactionType, UpdateTable,
};
#[cfg(test)]
use crate::unit_test_utils::create_valid_add_file_batch;
use crate::{Engine, EngineData, KernelResult, Result, ResultIterator};
#[cfg(test)]
use crate::{KernelError, KernelResultIterator, Snapshot, SnapshotRef};

/// Runs transaction scenarios against either opaque batches or retained relations.
pub trait TransactionTestHelper: ExecutionMode + Sync {
    /// Whether file additions and removals are staged as schema-checked relations.
    fn uses_relations(&self) -> bool;

    /// State that keeps staged inputs available through commit.
    type State;

    /// Creates staging state using `None` for local files or `Some(store)` for other storage.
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

    /// Stages new deletion vectors against the selected scan-file rows.
    fn update_deletion_vectors(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        descriptors: HashMap<String, DeletionVectorDescriptor>,
        files: impl ResultIterator<FilteredEngineData>,
        state: &Self::State,
    ) -> Result<()>;

    /// Checks the post-commit snapshot against a reload and returns it for further assertions.
    #[cfg(test)]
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
            .expect("commits must return a post-commit snapshot")
            .clone();
        let reloaded = Snapshot::builder_for(root)
            .at_version(committed.commit_version())
            .build(engine)?;
        assert_eq!(
            snapshot.table_configuration(),
            reloaded.table_configuration()
        );
        Ok(snapshot)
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

    fn uses_relations(&self) -> bool {
        false
    }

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

    fn update_deletion_vectors(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        descriptors: HashMap<String, DeletionVectorDescriptor>,
        files: impl ResultIterator<FilteredEngineData>,
        _state: &Self::State,
    ) -> Result<()> {
        txn.stage_deletion_vector_updates(descriptors, files)
    }

    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        committer: &dyn Committer,
        _state: &Self::State,
    ) -> Result<CommitResult<S, Self>> {
        txn.commit(engine, committer).inspect(check_commit_version)
    }
}

#[cfg(feature = "declarative-plans")]
impl TransactionTestHelper for Declarative {
    type State = SyncPlanExecutor;

    fn uses_relations(&self) -> bool {
        true
    }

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
        txn.stage_file_additions_ref(retain_metadata(state, "adds", metadata)?)
    }

    fn stage_file_removals(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        state: &Self::State,
    ) -> KernelResult<()> {
        let selected = metadata.apply_selection_vector()?;
        txn.stage_file_removals_ref(retain_metadata(state, "removes", selected)?)
    }

    fn update_deletion_vectors(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        descriptors: HashMap<String, DeletionVectorDescriptor>,
        files: impl ResultIterator<FilteredEngineData>,
        state: &Self::State,
    ) -> Result<()> {
        let descriptor_schema = schema_ref! {
            not_null "path": STRING,
            not_null "deletionVector": (DeletionVectorDescriptor::to_schema()),
        };
        let rows = descriptors
            .into_iter()
            .map(|(path, dv)| vec![path.into(), dv.into()])
            .collect();
        let descriptors = PlanBuilder::values(descriptor_schema, rows)?;
        let descriptors = state.execute_and_retain("descriptors", descriptors.build()?)?;
        let mut scan_batches = Vec::new();
        for batch in files {
            let retained = retain_metadata(state, "dv_files", batch?.apply_selection_vector()?)?;
            scan_batches.push(PlanBuilder::relation_source(retained));
        }
        let files = if scan_batches.is_empty() {
            let schema = scan_row_schema_with_parsed_columns(
                true, /* include_json_stats */
                Some(txn.stats_schema()?),
                /* partition_schema */ None,
            )?;
            PlanBuilder::values(schema, vec![])?
        } else {
            PlanBuilder::union_all(scan_batches)?
        };
        let files = state.execute_and_retain("dv_files", files.build()?)?;
        txn.stage_deletion_vector_updates_ref(descriptors, files)?;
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
            .inspect(check_commit_version)
    }
}

fn check_commit_version<S, M: ExecutionMode>(result: &CommitResult<S, M>) {
    if let CommitResult::Committed(committed) = result {
        assert_eq!(
            committed
                .post_commit_snapshot()
                .map(|snapshot| snapshot.version()),
            Some(committed.commit_version()),
        );
    }
}

/// Dispatches generic test construction to each transaction type's specialized builder.
pub trait TestTransactionType: TransactionType + Sized {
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
#[cfg(test)]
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
#[cfg(test)]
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
#[cfg(test)]
pub(super) struct FailingCommitter {
    pub(super) calls: Arc<AtomicUsize>,
    with_backtrace: bool,
    retryable: bool,
    fail_once: bool,
}

#[cfg(test)]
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

#[cfg(test)]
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
