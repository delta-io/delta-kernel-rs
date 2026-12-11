//! Execution-mode adapters for transaction tests.
//!
//! Keep a mode's staging state alive from the first staged input through the commit or retry.

use std::collections::HashMap;
use std::sync::Arc;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::committer::Committer;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_conversion::TryFromArrow;
#[cfg(feature = "declarative-plans")]
use crate::engine::arrow_data::EngineDataArrowExt;
#[cfg(feature = "declarative-plans")]
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine_data::FilteredEngineData;
use crate::object_store::DynObjectStore;
#[cfg(feature = "declarative-plans")]
use crate::plans::{PlanBuilder, PlanExecutor, RelationRef};
#[cfg(feature = "declarative-plans")]
use crate::scan::log_replay::scan_row_schema_with_parsed_columns;
#[cfg(feature = "declarative-plans")]
use crate::schema::StructType;
#[cfg(feature = "declarative-plans")]
use crate::schema::{ToSchema, schema_ref};
#[cfg(feature = "declarative-plans")]
use crate::transaction::Declarative;
use crate::transaction::{
    CommitResult, CreateTable, ExecutionMode, Imperative, Transaction, TransactionBuilder,
    TransactionType, UpdateTable,
};
use crate::{Engine, EngineData, KernelResult, Result, ResultIterator, Snapshot, SnapshotRef};

/// Runs transaction scenarios against either opaque batches or retained relations.
pub trait TransactionTestHelper: ExecutionMode {
    /// Whether this mode stages schema-checked relation handles.
    const USES_RELATIONS: bool;

    /// State that keeps staged inputs available through commit.
    type State;

    /// Creates staging state; use `None` for local files and `Some(store)` for other storage.
    fn new_state(&self, store: Option<Arc<DynObjectStore>>) -> Self::State;

    /// Builds the configured transaction in this execution mode.
    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, Self>>;

    /// Stages an add-file metadata batch in the selected execution mode.
    fn add_files<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        state: &Self::State,
    ) -> KernelResult<()>;

    /// Stages only the selected scan-metadata rows for removal.
    fn remove_files(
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

    /// Returns the committed snapshot, reloading the version when the writer omits it.
    fn commit_and_reload<S: std::fmt::Debug + 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        state: &Self::State,
    ) -> Result<SnapshotRef> {
        let root = txn.effective_table_config.table_root().clone();
        let catalog_managed = txn.effective_table_config.is_catalog_managed();
        let result = self.commit(txn, engine, state)?;
        if !Self::USES_RELATIONS {
            let snapshot = result.unwrap_post_commit_snapshot();
            #[cfg(test)]
            {
                let reloaded = Snapshot::builder_for(&root)
                    .at_version(snapshot.version())
                    .build(engine)?;
                assert_eq!(snapshot.version(), reloaded.version());
                assert_eq!(snapshot.schema(), reloaded.schema());
            }
            return Ok(snapshot);
        }
        let committed = result.unwrap_committed();
        assert!(committed.post_commit_snapshot().is_none());
        let version = committed.commit_version();
        let mut builder = Snapshot::builder_for(root).at_version(version);
        if catalog_managed {
            builder = builder.with_max_catalog_version(version);
        }
        builder.build(engine)
    }

    /// Commits in the selected mode, preserving recoverable outcomes for the caller.
    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        state: &Self::State,
    ) -> Result<CommitResult<S, Self>>;
}

impl TransactionTestHelper for Imperative {
    const USES_RELATIONS: bool = false;
    type State = ();

    fn new_state(&self, _store: Option<Arc<DynObjectStore>>) {}

    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, Self>> {
        T::build(builder, engine, committer)
    }

    fn add_files<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        _state: &Self::State,
    ) -> KernelResult<()> {
        txn.add_files(metadata);
        Ok(())
    }

    fn remove_files(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        _state: &Self::State,
    ) -> KernelResult<()> {
        txn.remove_files(metadata);
        Ok(())
    }

    fn update_deletion_vectors(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        descriptors: HashMap<String, DeletionVectorDescriptor>,
        files: impl ResultIterator<FilteredEngineData>,
        _state: &Self::State,
    ) -> Result<()> {
        txn.update_deletion_vectors(descriptors, files)
    }

    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        _state: &Self::State,
    ) -> Result<CommitResult<S, Self>> {
        txn.commit(engine)
    }
}

#[cfg(feature = "declarative-plans")]
impl TransactionTestHelper for Declarative {
    const USES_RELATIONS: bool = true;
    type State = SyncPlanExecutor;

    fn new_state(&self, store: Option<Arc<DynObjectStore>>) -> Self::State {
        SyncPlanExecutor::new(store)
    }

    fn build_txn<T: TestTransactionType>(
        &self,
        builder: TransactionBuilder<T>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<T, Self>> {
        T::build(builder.with_execution_mode::<Self>(), engine, committer)
    }

    fn add_files<S: 'static>(
        &self,
        txn: &mut Transaction<S, Self>,
        metadata: Box<dyn EngineData>,
        state: &Self::State,
    ) -> KernelResult<()> {
        txn.add_files_ref(retain_metadata(state, "adds", metadata)?)?;
        Ok(())
    }

    fn remove_files(
        &self,
        txn: &mut Transaction<UpdateTable, Self>,
        metadata: FilteredEngineData,
        state: &Self::State,
    ) -> KernelResult<()> {
        txn.remove_files_ref(retain_metadata(
            state,
            "removes",
            metadata.apply_selection_vector()?,
        )?)?;
        Ok(())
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
            let schema = scan_row_schema_with_parsed_columns(Some(txn.stats_schema()?), None)?;
            PlanBuilder::values(schema, vec![])?
        } else {
            PlanBuilder::union_all(scan_batches)?
        };
        let files = state.execute_and_retain("dv_files", files.build()?)?;
        txn.update_deletion_vectors_ref(descriptors, files)?;
        Ok(())
    }

    fn commit<S: 'static>(
        &self,
        txn: Transaction<S, Self>,
        engine: &dyn Engine,
        state: &Self::State,
    ) -> Result<CommitResult<S, Self>> {
        txn.commit_declarative(engine, state)
    }
}

/// Dispatches generic test construction to each transaction type's specialized builder.
pub trait TestTransactionType: TransactionType + Sized {
    /// Builds the transaction using the selected execution mode.
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<Self, M>>;
}

impl TestTransactionType for CreateTable {
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<Self, M>> {
        builder.build(engine, committer)
    }
}

impl TestTransactionType for UpdateTable {
    fn build<M: ExecutionMode>(
        builder: TransactionBuilder<Self, M>,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<Self, M>> {
        builder.build(engine, committer)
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
