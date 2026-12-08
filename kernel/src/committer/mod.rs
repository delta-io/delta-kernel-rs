//! The `committer` module provides a [`Committer`] trait which allows different implementations to
//! define how to commit transactions to a catalog or filesystem. For catalog-managed tables, a
//! [`Committer`] specific to the managing catalog should be provided. For non-catalog-managed
//! tables, the [`FileSystemCommitter`] should be used to commit directly to the object store (via
//! put-if-absent call to storage to atomically write new commit files).
//!
//! By implementing the [`Committer`] trait, different catalogs can define what happens when the
//! kernel needs to commit a transaction to a table. The goal terminal state of every
//! [`Transaction`] is to be committed to the table. This means writing the changes (we call these
//! actions) in the transaction as a new version of the table. The [`Committer`] trait exposes
//! [`commit`] for engine data actions and, with declarative plans, `commit_declarative` for ordered
//! relation references. Both take [`CommitMetadata`] (which includes critical commit metadata like
//! the version to commit) to allow different catalogs to define what it means to 'commit' the
//! actions to a table.
//! For some, this may mean writing staged commits to object storage and retaining an in-memory list
//! (server side) of commits. For others, this may mean writing new (version, actions) tuples to a
//! database.
//!
//! Implementations must ensure that actions are committed atomically to the
//! table at the given version and either (1) persisted directly to object storage as published
//! deltas as in non-catalog-managed tables or (2) persisted within the catalog and made available
//! to readers during snapshot construction via the [`log_tail`] API.
//!
//! [`Transaction`]: crate::transaction::Transaction
//! [`commit`]: crate::committer::Committer::commit
//! [`log_tail`]: crate::snapshot::SnapshotBuilder::with_log_tail
//! [`EngineData`]: crate::EngineData

mod commit_types;
#[cfg(feature = "declarative-plans")]
mod declarative;
mod filesystem;
mod publish_types;
mod util;

pub use commit_types::{CommitMetadata, CommitProtocolMetadata, CommitResponse, CommitType};
#[cfg(feature = "declarative-plans")]
pub use declarative::write_commit_json_declarative;
pub use filesystem::FileSystemCommitter;
pub use publish_types::{CatalogCommit, PublishMetadata};
use url::Url;
pub use util::list_published_commits_and_merge_ratified_tail;

#[cfg(feature = "declarative-plans")]
use crate::plans::{RelationRef, ScopedPlanExecutor};
use crate::{
    Engine, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, Version,
    WinningCommits,
};

/// A Committer is the system by which transactions are committed to a table. Transactions are
/// effectively a collection of actions performed on the table at a specific version. The kernel
/// exposes this trait so different catalogs can build their own commit implementations. For
/// example, different catalogs may: commit directly to a database, commit to an object store, or
/// use another system entirely.
///
/// Critically, a Committer must implement [`commit`] which takes an engine and an iterator of
/// actions (as [`EngineData`] batches) to commit to the table at the given version
/// ([`CommitMetadata::version`]).
///
/// [`commit`]: Committer::commit
/// [`EngineData`]: crate::EngineData
//
// Note: While we could omit the Send bound, we keep it here for simplicity - so usage can be
// Arc<dyn Committer> (instead of Arc<dyn Committer + Send>). If there is a strong case for a !Send
// Committer then we can remove this bound and possibly just do an alias like CommitterRef =
// Arc<dyn Committer + Send>.
pub trait Committer: Send {
    /// Commits actions to the table at the version specified in [`CommitMetadata`].
    ///
    /// Implementations must ensure that actions are committed atomically and either:
    /// 1. Persisted directly to object storage as published deltas (for filesystem-based tables),
    ///    or
    /// 2. Persisted as per the managing catalog's semantics (for catalog-managed tables)
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse>;

    /// Commits `actions`, at the version in `commit_metadata`, using a declarative plan `executor`.
    ///
    /// `actions` provides an *ordered* collection of RelationRefs that should be committed.
    /// Each relation must have the same schema and remain valid within the provided `executor`
    /// until this method returns.
    /// Implementations must also provide the same atomicity and conflict behavior as `commit`.
    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        _executor: &dyn ScopedPlanExecutor,
        _actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        _commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Err(KernelError::unsupported(
            "This committer does not support declarative commits",
        ))
    }

    /// Fetches accepted commits starting at a confirmed conflict's rejected version.
    ///
    /// Return nonempty, ascending, contiguous individual commits through an observed latest
    /// version. For a catalog-managed table, the connector's committer fetches the latest ratified
    /// version and ratified commit paths from the same catalog response or view, then combines
    /// those paths with published individual commit files. Catalog paths take precedence over
    /// published files for the same version. The returned range ends at the catalog's latest
    /// version, even when the catalog tail is empty or a subsequent listing finds newer files.
    /// The committer can pass `Some(latest)` to
    /// [`list_published_commits_and_merge_ratified_tail`]; callers of this method need not supply
    /// that bound. Filesystem-only discovery may use an unbounded listing.
    ///
    /// Exclude unratified proposals. Missing history is an error, including history covered only
    /// by a checkpoint. This call does not submit or retry a commit.
    ///
    /// The default implementation returns [`KernelError::Unsupported`].
    fn get_winning_commits(
        &self,
        _engine: &dyn Engine,
        _table_root: &Url,
        _conflict_version: Version,
    ) -> crate::Result<WinningCommits> {
        Err(
            KernelError::unsupported("This committer does not support winning commit discovery")
                .into(),
        )
    }

    /// Returns `true` if this committer is for a catalog-managed table, else `false`.
    fn is_catalog_committer(&self) -> bool;

    /// Publishes catalog commits to the Delta log. Applicable only to catalog-managed tables.
    ///
    /// Publishing is the act of copying ratified catalog commits to the Delta log as published
    /// Delta files (e.g., `_delta_log/00000000000000000001.json`).
    ///
    /// # When to call
    ///
    /// This method should only be called on catalog committers (i.e., when [`is_catalog_committer`]
    /// returns `true`). Filesystem committers will error if called with catalog commits to publish.
    ///
    /// # Benefits
    ///
    /// - Reduces the number of commits the catalog needs to store internally and serve to readers
    /// - Enables table maintenance operations that must operate on published versions only, such as
    ///   checkpointing and log compaction
    ///
    /// # Requirements
    ///
    /// - This method must ensure that all catalog commits are published to the Delta log up to and
    ///   including the snapshot version specified in [`PublishMetadata`]
    /// - Commits must be published in order: version V-1 must be published before version V
    /// - Publishing the same commits again must be safe, including after a successful call.
    /// - On success, published files must be visible to the supplied engine's
    ///   [`StorageHandler::head`](crate::StorageHandler::head).
    ///
    /// # Catalog-specific semantics
    ///
    /// Each catalog implementation may specify its own rules and semantics for publishing,
    /// including whether it expects to be notified immediately upon publishing success, whether
    /// published commits must appear with PUT-if-absent semantics in the Delta log, and whether
    /// publishing happens in the client-side or server-side catalog component.
    ///
    /// # Errors
    ///
    /// Returns an error if the publish operation fails.
    ///
    /// [`is_catalog_committer`]: Committer::is_catalog_committer
    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()>;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::engine::CountingEngine;
    use crate::engine::sync::SyncEngine;

    struct CommitterWithoutHistory;

    impl Committer for CommitterWithoutHistory {
        fn commit(
            &self,
            _engine: &dyn Engine,
            _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
            _commit_metadata: CommitMetadata,
        ) -> KernelResult<CommitResponse> {
            Err(KernelError::unsupported("Commits unavailable"))
        }

        fn is_catalog_committer(&self) -> bool {
            false
        }

        fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
            Err(KernelError::unsupported("Publishing unavailable"))
        }
    }

    #[test]
    fn committer_without_history_support_returns_unsupported() {
        let table_root = Url::parse("memory:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        let result = CommitterWithoutHistory.get_winning_commits(&engine, &table_root, 1);
        assert!(matches!(
            result,
            Err(crate::Error::Kernel(error))
                if matches!(error.without_backtrace(), KernelError::Unsupported(_))
        ));
    }
}
