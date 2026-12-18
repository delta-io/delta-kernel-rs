//! The file-level checks of the default OCC, over the file rows of the winners.
//!
//! The read-delete check fails T when a winner removes a file that T read. The delete-delete check
//! fails T when a winner removes a file that T also removes, updates the deletion vector of, or
//! adds.
//!
//! The read-append check considers eligible winner adds. An eligible added file conflicts with
//! `WholeTable`. For `Files`, it conflicts when there is no partition predicate, its partition is
//! NULL, or its partition values satisfy the predicate.
//!
//! ```text
//! winner adds -> SemiJoin(checked versions) -> Filter(predicate OR partition IS NULL) -> version
//! ```
//!
//! The predicate filters a partitioned table with a `Files` scope. The check considers adds
//! regardless of their `dataChange` flag.
//!
//! Each check returns its smallest matching version. The smallest version wins, with the check
//! order breaking ties. Each check reads the winner file rows.

#[cfg(test)]
mod tests;

use delta_kernel::expressions::{Predicate, PredicateRef, col, column_name};
use delta_kernel::plans::{PlanBuilder, PlanExecutor};
use delta_kernel::scan::PrefixColumns;
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::WinnerFacts;
use delta_kernel::transaction::winner_file_columns::column::{PARTITION, VERSION};
use delta_kernel::transaction::winner_file_columns::kind;
use delta_kernel::transforms::ExpressionTransform as _;
use delta_kernel::{KernelResult, Version};

use super::relations::{
    kind_is, min_version_of, path_matches, path_values, removes_of, run_min_version,
    version_values, versions_of,
};
use super::winner_rules::{ROW_TRACKING_DOMAIN, is_backfill};
use super::{ReadScope, TxnInputs};

/// A file-level check that a winner fails.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileCheck {
    /// The winner adds a file that T should have read.
    ReadAppend,
    /// The winner removes a file that T read.
    ReadDelete,
    /// The winner removes a file that T also removes, updates the deletion vector of, or adds.
    DeleteDelete,
}

/// Returns the first file-check violation of the winners, as `(version, check)`. The version is
/// the smallest one. Among the checks of that version, the first check in the order of
/// [`FileCheck`] is returned.
///
/// `winner_files` holds the file rows of the winners, with the `partition` column when the table
/// is partitioned. The partition predicate runs only when `partitioned` is true.
#[allow(dead_code)]
pub(super) fn file_check_violation(
    executor: &dyn PlanExecutor,
    winner_files: PlanBuilder,
    winners: &[WinnerFacts],
    txn: &TxnInputs,
    partitioned: bool,
) -> KernelResult<Option<(Version, FileCheck)>> {
    let branches = [
        (
            FileCheck::ReadAppend,
            read_append_versions(winner_files.clone(), winners, txn, partitioned)?,
        ),
        (
            FileCheck::ReadDelete,
            read_delete_versions(winner_files.clone(), txn)?,
        ),
        (
            FileCheck::DeleteDelete,
            Some(delete_delete_versions(winner_files, txn)?),
        ),
    ];
    let mut first: Option<(Version, FileCheck)> = None;
    for (check, versions) in branches {
        if let Some(versions) = versions
            && let Some(version) = run_min_version(executor, min_version_of(versions)?)?
            && first.is_none_or(|(first_version, _)| version < first_version)
        {
            first = Some((version, check));
        }
    }
    Ok(first)
}

/// Returns the `version` of each winner whose added file T should have read, or `None` when T
/// checks no winner.
///
/// `winner_files` holds the file rows of the winners, with the `partition` column when the table
/// is partitioned. The partition predicate runs only when `partitioned` is true.
fn read_append_versions(
    winner_files: PlanBuilder,
    winners: &[WinnerFacts],
    txn: &TxnInputs,
    partitioned: bool,
) -> KernelResult<Option<PlanBuilder>> {
    let checked = select_read_append_versions(txn, winners);
    if checked.is_empty() {
        return Ok(None);
    }
    let adds = winner_files.filter(kind_is(kind::ADD))?.semi_join(
        version_values(&checked)?,
        [column_name!(VERSION)],
        [column_name!(VERSION)],
    )?;
    let matched = match partition_predicate(txn.reads().scope()) {
        Some(predicate) if partitioned => {
            let mut prefixer = PrefixColumns::new(column_name!(PARTITION));
            let predicate = prefixer.transform_pred(predicate).into_owned();
            adds.filter(Predicate::or_from([predicate, col!(PARTITION).is_null()]))?
        }
        _ => adds,
    };
    Ok(Some(versions_of(matched)?))
}

/// Returns the `version` of each winner that removes a file that T read, or `None` when T checks
/// no remove.
///
/// A `WholeTable` read checks every winner remove. A `Files` read checks the removes of the files
/// in its list. A `Nothing` read checks no remove.
fn read_delete_versions(
    winner_files: PlanBuilder,
    txn: &TxnInputs,
) -> KernelResult<Option<PlanBuilder>> {
    let removes = removes_of(winner_files)?;
    let matched = match txn.reads().scope() {
        ReadScope::WholeTable => versions_of(removes)?,
        ReadScope::Files(files) => path_matches(
            removes,
            path_values(files.read_files().iter().map(String::as_str))?,
        )?,
        ReadScope::Nothing => return Ok(None),
    };
    Ok(Some(matched))
}

/// Returns the `version` of each winner that removes a file that T also removes, updates the
/// deletion vector of, or adds.
fn delete_delete_versions(winner_files: PlanBuilder, txn: &TxnInputs) -> KernelResult<PlanBuilder> {
    path_matches(removes_of(winner_files)?, path_values(txn.staged_paths())?)
}

/// Returns the winner versions that the read-append check selects.
///
/// T reads nothing, or the effective isolation level is SnapshotIsolation, so none are selected.
/// Under WriteSerializable, a blind-append winner is skipped unless T changes metadata. A
/// row-tracking backfill or unbackfill winner is always skipped.
fn select_read_append_versions(txn: &TxnInputs, winners: &[WinnerFacts]) -> Vec<Version> {
    let isolation_level = effective_isolation_level(txn);
    if *txn.reads().scope() == ReadScope::Nothing
        || isolation_level == IsolationLevel::SnapshotIsolation
    {
        return Vec::new();
    }
    winners
        .iter()
        .filter(|winner| {
            let skipped_as_blind_append = isolation_level == IsolationLevel::WriteSerializable
                && !txn.changes_metadata()
                && winner.is_blind_append;
            !is_backfill(winner) && !skipped_as_blind_append
        })
        .map(|winner| winner.version)
        .collect()
}

/// Returns the isolation level that the read-append check uses.
///
/// T drops to SnapshotIsolation when no file action has `dataChange` set, and T writes no txn
/// action, no protocol action, no metadata action and no domain other than `delta.rowTracking`.
/// Under WriteSerializable, T's operation must also change no data.
fn effective_isolation_level(txn: &TxnInputs) -> IsolationLevel {
    let blocks_downgrade = !txn.written_app_ids().is_empty()
        || txn.changes_protocol()
        || txn.changes_metadata()
        || txn
            .written_domains()
            .iter()
            .any(|domain| domain != ROW_TRACKING_DOMAIN);
    let can_downgrade = !txn.data_change()
        && !blocks_downgrade
        && match txn.isolation_level() {
            IsolationLevel::Serializable => true,
            IsolationLevel::WriteSerializable => !txn.operation_changes_data(),
            IsolationLevel::SnapshotIsolation => false,
        };
    if can_downgrade {
        IsolationLevel::SnapshotIsolation
    } else {
        txn.isolation_level()
    }
}

/// The partition predicate of a `Files` scope, keyed by physical names.
fn partition_predicate(scope: &ReadScope) -> Option<&PredicateRef> {
    match scope {
        ReadScope::Files(files) => files.partition_predicate(),
        ReadScope::WholeTable | ReadScope::Nothing => None,
    }
}
