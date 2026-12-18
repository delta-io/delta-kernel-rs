//! Default optimistic concurrency control: checks a transaction against the winning commits of a
//! conflict.
//!
//! This module needs the `occ` feature, which enables `delta_kernel/declarative-plans`. The plan
//! executor must have
//! [`PlanExecutorCapabilities::Full`](delta_kernel::plans::PlanExecutorCapabilities::Full) and run
//! these plan nodes: `ScanJson`, `Values`, `Project`, `Filter`, `SemiJoin` (with `inverted: true`
//! for an anti join), `Aggregate` and `UnionAll`.
//!
//! The flow of a commit with a conflict:
//! 1. While T stages its changes, build a [`TxnInputs`] from them, and declare its reads with
//!    [`Reads`]. Build it before the commit, because the commit consumes the staged batches.
//! 2. Commit the transaction T with
//!    [`Transaction::commit`](delta_kernel::transaction::Transaction::commit). A conflict returns
//!    [`CommitResult::Conflicted`](delta_kernel::transaction::CommitResult::Conflicted) with a
//!    [`ConflictView`]. When the committer cannot list the winners, the commit returns
//!    [`KernelError::ConflictWinnersUnavailable`] in place of a view, and T fails.
//! 3. Call [`detect_conflicts`] with the view. It returns [`ConflictDetection::NoConflict`] or
//!    [`ConflictDetection::Conflict`]. An error means that T can't be checked, and T fails.
//! 4. After [`ConflictDetection::NoConflict`], build the next transaction from
//!    [`ConflictView::into_snapshot`]. Stage the same changes and transaction ID. Rebind the checked
//!    reads with [`Reads::for_next_attempt`] and rebuild [`TxnInputs`] before committing with the
//!    same committer. If you rescan, rebuild both the changes and the reads.
//!
//! The first winner can be T's own write, when the committer resends a request whose first attempt
//! landed. Detection checks that write like any other winner. Before you act on a conflict or an
//! error, check the app ID version of T as [`ConflictView`] describes. Run the same check when the
//! commit returns [`KernelError::ConflictWinnersUnavailable`] or
//! [`KernelError::CommitOutcomeUnknown`].
//!
//! [`detect_conflicts`] returns the first conflict that its checks find, or an error. Before
//! reporting a conflict, [`detect_conflicts`] reads the facts of all winners and rejects file rows
//! with NULL versions, NULL paths, or unknown kinds.
//!
//! Differences from Delta Spark:
//! - A winner with more than one `commitInfo`, `protocol` or `metaData` action fails detection.
//!   Delta Spark uses the first `commitInfo`.
//! - A winner with a `protocol` action always conflicts with T.
//! - `metaData` conflicts, unless the winner is identity-only, keeps the partition columns, and T
//!   changes no metadata.
//! - Detection returns an error, not a conflict, for a T or a winner that it can't check.
//! - A row-tracking backfill or unbackfill winner conflicts with a T that rewrites a file, or with
//!   a T that adds a file that the winner also adds.
//!
//! The reported winner can differ from Delta Spark's, because of the order of the checks.

mod checks;
mod occ_plan;
mod reads;
mod relations;
#[cfg(test)]
mod test_support;
mod txn_inputs;
mod winner_facts;
mod winner_rules;

#[cfg(test)]
mod tests;

use delta_kernel::expressions::{Predicate, col};
use delta_kernel::plans::{PlanBuilder, PlanExecutor};
use delta_kernel::transaction::ConflictView;
use delta_kernel::transaction::winner_file_columns::column::{PATH, VERSION};
use delta_kernel::transaction::winner_file_columns::kind;
use delta_kernel::{KernelError, KernelResult, Version};

use self::checks::{
    ensure_no_manifest_commit, ensure_no_row_tracking_removal, ensure_supported_txn,
};
pub use self::occ_plan::FileCheck;
use self::occ_plan::file_check_violation;
pub use self::reads::{ReadFiles, ReadScope, Reads};
use self::relations::{has_rows, kind_not_in, run_versions, versions_of};
pub use self::txn_inputs::TxnInputs;
use self::txn_inputs::check_reads;
use self::winner_facts::{WinnerFacts, read_winner_facts};
pub use self::winner_rules::WinnerRule;
use self::winner_rules::{add_overlap_versions, first_winner_rule};

/// The result of [`detect_conflicts`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictDetection {
    /// No winner conflicts with T.
    NoConflict(NoConflict),
    /// A winner conflicts with T. It is the first conflict in the check order of the module.
    Conflict(Conflict),
}

/// The result of a detection with no conflict.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoConflict {
    /// The version of the last winner, which is the end version of the winning commits.
    pub version: Version,
}

/// A winner that conflicts with T.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    /// The version of the winning commit.
    pub version: Version,
    /// The winner's `commitInfo.operation`. `None` when the winner has no `commitInfo` action, or
    /// no operation.
    pub operation: Option<String>,
    /// The check that the winner fails.
    pub kind: ConflictKind,
}

/// The check that a winning commit fails.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictKind {
    /// The winner breaks a winner rule.
    Winner(WinnerRule),
    /// The file actions of the winner break a file check.
    File(FileCheck),
}

/// Checks T against the winning commits of `view`, and returns the first conflict in the check
/// order of the module, or the version of the last winner when none conflicts.
///
/// The executor runs the plans of the winner facts, the winner file rows and the file checks.
/// Kernel's only `PlanExecutor` is `SyncPlanExecutor`, which needs the `test-utils` feature, so an
/// engine must provide its own. An error means that detection can't check T or a winner, so the
/// caller must fail T.
pub fn detect_conflicts(
    executor: &dyn PlanExecutor,
    view: &ConflictView,
    txn: &TxnInputs,
) -> KernelResult<ConflictDetection> {
    ensure_supported_txn(txn)?;
    check_reads(view, txn)?;
    let facts = read_winner_facts(executor, view, txn.read_partition_columns())?;
    let winner_files = view
        .winner_file_changes(&txn.partition_parse_options())
        .map_err(view_error)?;
    ensure_well_formed_files(executor, winner_files.clone())?;
    let add_overlaps = add_overlap_versions(executor, winner_files.clone(), &facts, txn)?;
    if let Some((winner, rule)) = first_winner_rule(&facts, txn, &add_overlaps) {
        return Ok(ConflictDetection::Conflict(Conflict {
            version: winner.version,
            operation: winner.operation.clone(),
            kind: ConflictKind::Winner(rule),
        }));
    }
    ensure_no_manifest_commit(&facts)?;
    let partitioned = view.partition_schema().map_err(view_error)?.is_some();
    if let Some((version, check)) =
        file_check_violation(executor, winner_files, &facts, txn, partitioned)?
    {
        let conflict = conflict_at(&facts, version, ConflictKind::File(check));
        return Ok(ConflictDetection::Conflict(conflict));
    }
    ensure_no_row_tracking_removal(&facts)?;
    Ok(ConflictDetection::NoConflict(NoConflict {
        version: view.winners().end_version(),
    }))
}

/// Fails detection when a winner file row has a NULL `version` or `path`, or a `kind` other than
/// `add` or `remove`. The file checks can't decide such a row.
///
/// A NULL `path` on a row with a `version` fails with that version. Any other malformed row fails
/// with an internal error.
fn ensure_well_formed_files(
    executor: &dyn PlanExecutor,
    winner_files: PlanBuilder,
) -> KernelResult<()> {
    let malformed = Predicate::or_from([
        col!(VERSION).is_null(),
        col!(PATH).is_null(),
        kind_not_in(&[kind::ADD, kind::REMOVE]),
    ]);
    if !has_rows(executor, winner_files.clone().filter(malformed)?)? {
        return Ok(());
    }
    let null_paths = winner_files.filter(Predicate::and(
        col!(VERSION).is_not_null(),
        col!(PATH).is_null(),
    ))?;
    match run_versions(executor, versions_of(null_paths)?)?.first() {
        Some(version) => Err(KernelError::InvalidLogSegment(format!(
            "The winning commit at version {version} is malformed: a file action has a NULL path"
        ))),
        None => Err(KernelError::internal_error(
            "A winning commit has a file action with a NULL version or an unknown kind",
        )),
    }
}

/// Returns the conflict with the winner at `version`, with that winner's operation.
fn conflict_at(facts: &[WinnerFacts], version: Version, kind: ConflictKind) -> Conflict {
    let operation = facts
        .iter()
        .find(|winner| winner.version == version)
        .and_then(|winner| winner.operation.clone());
    Conflict {
        version,
        operation,
        kind,
    }
}

/// Converts an error of a [`ConflictView`] call into the [`KernelError`] that this module returns.
/// A Delta error becomes a generic error with its message.
fn view_error(error: delta_kernel::Error) -> KernelError {
    match error {
        delta_kernel::Error::Kernel(error) => error,
        error => KernelError::generic(error.to_string()),
    }
}
