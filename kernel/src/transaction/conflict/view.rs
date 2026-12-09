use std::fmt;

use super::WinnerFacts;
#[cfg(feature = "declarative-plans")]
use super::file_changes;
use super::winner_facts::read_winner_facts;
use crate::committer::{Committer, WinningCommits};
#[cfg(feature = "declarative-plans")]
use crate::expressions::MapToStructOptions;
#[cfg(feature = "declarative-plans")]
use crate::plans::PlanBuilder;
#[cfg(feature = "declarative-plans")]
use crate::schema::StructType;
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::transaction::UpdateTable;
use crate::utils::PhantomType;
use crate::{Engine, KernelError, KernelResult, Result, Version};

/// A commit that lost a version conflict, with the winning commits at that version.
///
/// Kernel checks only for its own landed attempt. Read the winners with [`Self::winners`] and
/// decide whether to start a next attempt.
pub struct ConflictView<STATE = UpdateTable> {
    conflict_version: Version,
    winners: Option<WinningCommits>,
    // The snapshot that the conflicted transaction read. Absent for a create-table transaction.
    read_snapshot: Option<SnapshotRef>,
    committer: Box<dyn Committer>,
    // The physical partition fields of `read_snapshot`. Absent for a create-table transaction.
    #[cfg(feature = "declarative-plans")]
    partition_schema: Option<StructType>,
    _state: PhantomType<STATE>,
}

impl<STATE> ConflictView<STATE> {
    pub(crate) fn new(
        conflict_version: Version,
        winners: Option<WinningCommits>,
        read_snapshot: Option<SnapshotRef>,
        committer: Box<dyn Committer>,
    ) -> KernelResult<Self> {
        #[cfg(feature = "declarative-plans")]
        let partition_schema = read_snapshot
            .as_deref()
            .map(|snapshot| file_changes::partition_schema(snapshot.table_configuration()))
            .transpose()?
            .flatten();
        Ok(Self {
            conflict_version,
            winners,
            read_snapshot,
            committer,
            #[cfg(feature = "declarative-plans")]
            partition_schema,
            _state: PhantomType::default(),
        })
    }

    /// The version that the transaction tried to commit and that another writer took.
    pub fn conflict_version(&self) -> Version {
        self.conflict_version
    }

    /// The winning commits, from [`Self::conflict_version`] through the latest version that the
    /// committer observed when the commit conflicted. Returns `None` when the committer cannot
    /// list winning commits.
    pub fn winners(&self) -> Option<&WinningCommits> {
        self.winners.as_ref()
    }
}

impl ConflictView<UpdateTable> {
    /// Returns one [`WinnerFacts`] for each winning commit, in version order. Each entry compares
    /// its winner with the state before that winner.
    ///
    /// Reads the winning commit files on each call. Returns [`KernelError::Unsupported`] when the
    /// committer cannot list winning commits.
    pub fn winner_facts(&self, engine: &dyn Engine) -> KernelResult<Vec<WinnerFacts>> {
        let winners = self.winners_or_unsupported(
            "The committer cannot list the winning commits, so their facts are unavailable.",
        )?;
        read_winner_facts(engine, self.read_snapshot_or_internal_error()?, winners)
    }

    /// Returns the physical partition fields of the read snapshot, with their logical types.
    /// Returns `None` for an unpartitioned table.
    ///
    /// The fields name the partition columns in [`Self::winner_file_changes`].
    #[cfg(feature = "declarative-plans")]
    pub fn partition_schema(&self) -> Option<&StructType> {
        self.partition_schema.as_ref()
    }

    /// Returns one row for each `add` and `remove` action of each winning commit.
    ///
    /// Columns:
    /// - `version`: `LONG`, the winner version. Declared non-nullable. Treat a NULL as an error.
    /// - `kind`: `STRING`, `add` or `remove`. Not NULL. Treat any other value as a conflict or an
    ///   error.
    /// - `path`: `STRING`, the raw `path` string. Nullable. Treat a NULL path as a conflict or an
    ///   error.
    /// - `data_change`: `BOOLEAN`, the `dataChange` flag. Nullable.
    /// - `partition`: `STRUCT`, the partition values, with the physical field names of
    ///   [`Self::partition_schema`] and their logical types. Present only on a partitioned table.
    ///
    /// The partition of a file is NULL when its value is unknown. Treat a NULL partition as a
    /// match. It is NULL when the `add` or `remove` has no `partitionValues`. It is also NULL for
    /// every row of the winners when any winner has a `protocol` action, or a `metaData` action
    /// that is not identity-only. A winner is identity-only when its `commitInfo.tags` set
    /// `delta.identity.schemaUpdate` to exactly `"true"`.
    ///
    /// `options` parse the partition values, such as timestamps with a time zone. Pass the
    /// options of the scan that read the table, or [`MapToStructOptions::default`].
    ///
    /// Returns [`KernelError::Unsupported`] when the committer cannot list winning commits.
    #[cfg(feature = "declarative-plans")]
    pub fn winner_file_changes(&self, options: &MapToStructOptions) -> KernelResult<PlanBuilder> {
        let winners = self.winners_or_unsupported(
            "The committer cannot list the winning commits, so their file changes are \
             unavailable.",
        )?;
        file_changes::winner_file_changes(winners, self.partition_schema.as_ref(), options)
    }

    /// Returns the snapshot at the last winning commit, and the committer of the conflicted
    /// transaction.
    ///
    /// Build the next transaction from them: `snapshot.update_table(..).build(engine,
    /// committer)`. Then stage the changes again and commit. The snapshot is at the last winning
    /// commit, so the next commit targets the version after it.
    ///
    /// The call consumes the view. Any error drops the committer, and the connector then starts
    /// over with a new committer. Check [`Self::winners`] before the call.
    ///
    /// Returns [`KernelError::Unsupported`] when the committer cannot list winning commits. The
    /// connector must then start from a fresh snapshot.
    pub fn into_next_attempt(
        self,
        engine: &dyn Engine,
    ) -> Result<(SnapshotRef, Box<dyn Committer>)> {
        let winners = self.winners_or_unsupported(
            "The committer cannot list the winning commits, so the next attempt cannot start \
             after them. Start from a fresh snapshot.",
        )?;
        let snapshot =
            build_latest_snapshot(engine, self.read_snapshot_or_internal_error()?, winners)?;
        Ok((snapshot, self.committer))
    }

    /// Returns the winners, or an unsupported error with `message` when the committer cannot
    /// list them.
    fn winners_or_unsupported(&self, message: &str) -> KernelResult<&WinningCommits> {
        self.winners
            .as_ref()
            .ok_or_else(|| KernelError::unsupported(message))
    }

    /// Returns the read snapshot. An update-table conflict always has one, so its absence is an
    /// internal error.
    fn read_snapshot_or_internal_error(&self) -> KernelResult<&SnapshotRef> {
        self.read_snapshot.as_ref().ok_or_else(|| {
            KernelError::internal_error(
                "A conflicted update-table transaction has no read snapshot",
            )
        })
    }
}

impl<STATE> fmt::Debug for ConflictView<STATE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let winner_versions = self.winners.as_ref().map(|winners| {
            winners
                .commits()
                .iter()
                .map(|c| c.version)
                .collect::<Vec<_>>()
        });
        f.debug_struct("ConflictView")
            .field("conflict_version", &self.conflict_version)
            .field("winner_versions", &winner_versions)
            .finish_non_exhaustive()
    }
}

/// Builds the snapshot at the last winner from `read_snapshot` and the winners' commit files.
fn build_latest_snapshot(
    engine: &dyn Engine,
    read_snapshot: &SnapshotRef,
    winners: &WinningCommits,
) -> Result<SnapshotRef> {
    let log_tail = winners
        .commits()
        .iter()
        .map(|winner| winner.log_path.clone())
        .collect();
    let mut builder = Snapshot::builder_from(read_snapshot.clone())
        .at_version(winners.end_version())
        .with_log_tail(log_tail);
    // The log tail of a catalog-managed table can hold staged commits, so its bound is the last
    // winner. The build rejects a target past it.
    if read_snapshot.table_configuration().is_catalog_managed() {
        builder = builder.with_max_catalog_version(winners.end_version());
    }
    builder.build(engine)
}
