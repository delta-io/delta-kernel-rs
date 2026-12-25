//! Fixtures for transaction unit tests.

use std::backtrace::Backtrace;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::arrow::array::{RecordBatch, new_null_array};
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::engine::arrow_conversion::TryIntoArrow;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine_data::FilteredEngineData;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
use crate::schema::schema_ref;
use crate::transaction::test_utils::TransactionTestHelper;
use crate::transaction::{ExecutionMode, Transaction};
use crate::unit_test_utils::create_valid_add_file_batch;
use crate::{
    Engine, KernelError, KernelResult, KernelResultIterator, Result, Snapshot, SnapshotRef,
};

/// Checks the post-commit snapshot against a reload and returns it for further assertions.
pub(super) fn commit_and_reload<M: TransactionTestHelper, S: std::fmt::Debug + 'static>(
    helper: &M,
    txn: Transaction<S, M>,
    engine: &dyn Engine,
    state: &M::State,
) -> Result<SnapshotRef> {
    let root = txn.effective_table_config.table_root().clone();
    let committed = helper
        .commit(txn, engine, &FileSystemCommitter, state)?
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
