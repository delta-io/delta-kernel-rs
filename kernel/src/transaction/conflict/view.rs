use std::fmt;

#[cfg(feature = "declarative-plans")]
use super::file_changes;
#[cfg(feature = "declarative-plans")]
use super::winner_actions::{winner_domains_plan, winner_txns_plan};
#[cfg(feature = "declarative-plans")]
use super::winner_facts::winner_facts_plan;
#[cfg(feature = "declarative-plans")]
use crate::KernelError;
#[cfg(feature = "declarative-plans")]
use crate::Result;
use crate::SnapshotRef;
#[cfg(feature = "declarative-plans")]
use crate::expressions::MapToStructOptions;
#[cfg(feature = "declarative-plans")]
use crate::plans::PlanBuilder;
#[cfg(feature = "declarative-plans")]
use crate::schema::StructType;
use crate::transaction::UpdateTable;
use crate::utils::PhantomType;
use crate::winning_commits::WinningCommits;

/// A commit that lost a version conflict, with the winning commits from that version on.
/// `STATE` is the state type of the transaction that conflicted.
///
/// Read the winners with [`Self::winners`] and decide whether to start a next attempt.
/// Kernel checks only the table and the start version of the winners. The connector must check
/// their contents.
///
/// The `winner_*` plans read the winner files when they execute. A staged winner file can be gone
/// once the catalog publishes it. The plan then gives an I/O error, and the connector starts again
/// from a fresh snapshot. These plans need a `PlanExecutor` with
/// [`PlanExecutorCapabilities::Full`](crate::plans::PlanExecutorCapabilities::Full).
///
/// The first winner can be this transaction's own write. This happens when the committer, or the
/// storage client under it, resends a request whose first attempt landed. The shipped committers
/// can't tell a resent request apart. A row of the `winner_txns` plan with the transaction's app
/// ID is not proof that the transaction landed, because the row has no transaction version. Use
/// the recipe below.
///
/// To find out whether the transaction landed:
/// 1. Set `with_transaction_id(app_id, txn_version)` on the transaction before the first commit.
/// 2. After the conflict, read `snapshot.reader().get_app_id_version(app_id, engine)` on a fresh
///    snapshot. For a catalog-managed table, load that snapshot through the catalog (for example,
///    `snapshot_builder_from_load_table` in `delta-kernel-unity-catalog`), so that it holds the
///    ratified commits.
/// 3. If it returns `Some(txn_version)`, the transaction landed.
///
/// Check the result before you act on it (rebase or fail). The check holds only while no later
/// commit uses the same app ID. A `None` result can also mean that the transaction retention
/// expired.
///
/// NULL in a column means only what that column's doc says. Treat any other NULL or unexpected
/// value as a conflict or an error.
///
/// NULL rules, by column:
/// - `winner_facts.operation`: NULL when the winner has no `commitInfo` or no `operation`.
/// - `winner_facts.protocol` and `metadata`: NULL when the winner has no such action.
/// - `winner_facts.identity_only`: NULL when `metadata` is NULL.
/// - `winner_txns.app_id`: NULL when the `txn` action has no `appId`.
/// - `winner_domains.domain`: NULL when the action has no `domain`.
/// - `winner_domains.removed`: NULL when the action has no `removed` flag.
/// - `winner_file_changes.path`: NULL when the action has no `path`.
/// - `winner_file_changes.data_change`: NULL when the action has no `dataChange`. Treat NULL as
///   `true`.
/// - `winner_file_changes.partition`: see [`Self::winner_file_changes`].
///
/// A manifest commit carries its actions inside its `checkpoint` action. The relations
/// `winner_txns`, `winner_domains` and `winner_file_changes` read only top-level actions. If any
/// `winner_facts` row has `is_manifest_commit`, treat those relations as incomplete.
pub struct ConflictView<STATE = UpdateTable> {
    winners: WinningCommits,
    // The snapshot that the transaction read. `None` when the transaction creates the table.
    read_snapshot: Option<SnapshotRef>,
    _state: PhantomType<STATE>,
}

impl<STATE> ConflictView<STATE> {
    /// The winning commits, from the version that the transaction tried to commit through the
    /// latest version that the committer observed when the commit conflicted. The start version
    /// is the conflict version.
    pub fn winners(&self) -> &WinningCommits {
        &self.winners
    }

    /// Returns a plan with one [`WinnerFacts`](super::WinnerFacts) row for each winning commit.
    ///
    /// Execute the plan with a `PlanExecutor` that has the capability that [`ConflictView`]
    /// describes, for example `execute_plan_into::<Vec<WinnerFacts>>`. The rows describe each
    /// winner alone, in no defined order. They do not compare a winner with the state before it.
    ///
    /// Check `malformed` first. Do not trust the other fields of a malformed row. An executor may
    /// reject an action that does not match its schema, or return NULL in a required field.
    /// Decoding into `WinnerFacts` checks both, and it also rejects a protocol that Kernel rejects.
    /// A reader of the raw rows must validate them.
    #[cfg(feature = "declarative-plans")]
    pub fn winner_facts(&self) -> Result<PlanBuilder> {
        Ok(winner_facts_plan(&self.winners)?)
    }

    /// Returns a plan with one [`WinnerTxn`](super::WinnerTxn) row for each `txn` action of each
    /// winning commit.
    ///
    /// The rows come in no defined order. The `version` and `lastUpdated` fields of the `txn`
    /// action are not included. Execute the plan with the capability that [`ConflictView`]
    /// describes. See the manifest note on [`ConflictView`].
    #[cfg(feature = "declarative-plans")]
    pub fn winner_txns(&self) -> Result<PlanBuilder> {
        Ok(winner_txns_plan(&self.winners)?)
    }

    /// Returns a plan with one [`WinnerDomain`](super::WinnerDomain) row for each
    /// `domainMetadata` action of each winning commit. The configuration of a domain is not
    /// included.
    ///
    /// The rows come in no defined order. Execute the plan with the capability that
    /// [`ConflictView`] describes. See the manifest note on [`ConflictView`].
    #[cfg(feature = "declarative-plans")]
    pub fn winner_domains(&self) -> Result<PlanBuilder> {
        Ok(winner_domains_plan(&self.winners)?)
    }
}

impl ConflictView<UpdateTable> {
    /// Returns the physical partition fields of the read snapshot, with their logical types.
    /// Returns `None` for an unpartitioned table.
    ///
    /// The fields name the partition columns in [`Self::winner_file_changes`]. They follow the
    /// `partitionColumns` order of the table metadata, not the schema order.
    #[cfg(feature = "declarative-plans")]
    pub fn partition_schema(&self) -> Result<Option<StructType>> {
        Ok(file_changes::partition_schema(
            self.read_snapshot()?.table_configuration(),
        )?)
    }

    /// Returns one row for each `add` and `remove` action of each winning commit.
    ///
    /// Columns:
    /// - `version`: `LONG`, the winner version. Not NULL.
    /// - `kind`: `STRING`, `add` or `remove`. Not NULL.
    /// - `path`: `STRING`, the raw `path` string. Nullable.
    /// - `data_change`: `BOOLEAN`, the `dataChange` flag. Nullable.
    /// - `partition`: `STRUCT`, the partition values, with the physical field names of
    ///   [`Self::partition_schema`] and their logical types. Present only on a partitioned table.
    ///
    /// Execute the plan with the capability that [`ConflictView`] describes.
    ///
    /// The partition is NULL when the `add` or `remove` has no `partitionValues` or its value is
    /// unknown. A partition key that `partitionValues` omits reads as a NULL value. Treat a NULL
    /// partition as a match.
    ///
    /// The `partition` of every row is NULL when any winner has one of these:
    /// - a `protocol` action,
    /// - a manifest commit,
    /// - a malformed commit,
    /// - a `metaData` action that is not identity-only.
    ///
    /// A winner is identity-only when its `commitInfo.tags` set `delta.identity.schemaUpdate` to
    /// exactly `"true"`. An identity-only `metaData` does not NULL the partitions. They are parsed
    /// with the columns of the read snapshot. The rows assume that the consumer checks the
    /// metadata of that winner, because the plan does not compare its `partitionColumns`.
    ///
    /// `options` parse the partition values. Pass the time zone that the scan uses to
    /// [`MapToStructOptions::with_timestamp_timezone`]. The scan sets it with
    /// [`crate::scan::PartitionValuesOptions::with_timestamp_timezone`] in
    /// [`crate::scan::ScanBuilder::with_partition_values`].
    /// Use [`MapToStructOptions::default`] when the scan has no time zone.
    ///
    /// See the manifest note on [`ConflictView`].
    #[cfg(feature = "declarative-plans")]
    pub fn winner_file_changes(&self, options: &MapToStructOptions) -> Result<PlanBuilder> {
        let partition = self.partition_schema()?;
        Ok(file_changes::winner_file_changes(
            &self.winners,
            partition.as_ref(),
            options,
        )?)
    }

    /// The snapshot that the transaction read. Only an update-table conflict has one.
    #[cfg(feature = "declarative-plans")]
    fn read_snapshot(&self) -> Result<&SnapshotRef> {
        self.read_snapshot.as_ref().ok_or_else(|| {
            KernelError::internal_error(
                "A conflicted update-table transaction has no read snapshot",
            )
            .into()
        })
    }
}

impl<STATE> fmt::Debug for ConflictView<STATE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let winner_versions: Vec<_> = self
            .winners
            .commits()
            .iter()
            .map(|commit| commit.version())
            .collect();
        let read_version = self
            .read_snapshot
            .as_ref()
            .map(|snapshot| snapshot.version());
        f.debug_struct("ConflictView")
            .field("winner_versions", &winner_versions)
            .field("read_version", &read_version)
            .finish_non_exhaustive()
    }
}

impl<STATE> ConflictView<STATE> {
    pub(crate) fn new(winners: WinningCommits, read_snapshot: Option<SnapshotRef>) -> Self {
        Self {
            winners,
            read_snapshot,
            _state: PhantomType::default(),
        }
    }
}
