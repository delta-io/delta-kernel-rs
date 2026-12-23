//! Execution-mode adapters for unit and integration tests.
//!
//! These helpers support Kernel tests and may change without notice.
//! Keep a mode's staging state alive from the first staged input through the commit or retry.

use std::collections::HashMap;
use std::sync::Arc;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::committer::Committer;
#[cfg(feature = "declarative-plans")]
use crate::engine::DelegatingEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_conversion::TryFromArrow;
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
use crate::schema::{StructType, ToSchema, schema_ref};
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
use crate::transaction::{
    CommitResult, CreateTable, ExecutionMode, Imperative, Transaction, TransactionBuilder,
    TransactionType, UpdateTable,
};
use crate::{Engine, EngineData, KernelResult, Result, ResultIterator};

/// Runs the same test with each enabled transaction mode.
/// Use a `helper: impl TransactionTestHelper` parameter and reuse the state returned by
/// `helper.new_state(...)` for staging, commit and retry.
#[cfg(feature = "declarative-plans")]
#[rstest_reuse::template]
#[export]
#[rstest]
pub fn test_all_txn_modes(
    #[values(
        delta_kernel::transaction::Imperative::default(),
        delta_kernel::transaction::Declarative::default()
    )]
    helper: impl TransactionTestHelper,
) {
}

/// Runs only the imperative case. Document the reason above each use of this attribute.
#[rstest_reuse::template]
#[export]
#[rstest]
pub fn skip_declarative(
    #[values(delta_kernel::transaction::Imperative::default())] helper: impl TransactionTestHelper,
) {
}

#[cfg(not(feature = "declarative-plans"))]
pub use skip_declarative as test_all_txn_modes;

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
    ///
    /// Supply JSON statistics for imperative staging and structured `stats_parsed` with a
    /// consistent schema for declarative staging (see [`crate::scan::StatsOptions::all_struct`]).
    /// Each descriptor should match a selected file. Imperative staging rejects unmatched
    /// descriptors. Declarative commit only updates matching paths and ignores the rest.
    /// With no scan batches, declarative staging checks table support and stages nothing.
    fn update_deletion_vectors(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        descriptors: HashMap<String, DeletionVectorDescriptor>,
        files: impl ResultIterator<FilteredEngineData>,
        state: &Self::State,
    ) -> Result<()>;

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
        let mut scan_batches = Vec::new();
        for batch in files {
            let retained = retain_metadata(state, "dv_files", batch?.apply_selection_vector()?)?;
            scan_batches.push(PlanBuilder::relation_source(retained));
        }
        // An empty iterator has no scan schema. The transaction's add schema can differ.
        if scan_batches.is_empty() {
            txn.ensure_deletion_vectors_enabled()?;
            return Ok(());
        }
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
        let files = PlanBuilder::union_all(scan_batches)?;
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

fn check_commit_version<S, M: ExecutionMode>(result: &CommitResult<S, M>) {
    if let CommitResult::Committed(committed) = result
        && let Some(snapshot) = committed.post_commit_snapshot()
    {
        assert_eq!(
            snapshot.version(),
            committed.commit_version(),
            "post-commit snapshot version mismatch"
        );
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
