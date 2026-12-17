//! The file-level checks of the default OCC, over the file rows of the winners.
//!
//! The read-append check fails T when a winner adds a file that T should have read. T read a file
//! when its scope is `WholeTable`, or when its `Files` scope has a partition predicate that the
//! file's partition values satisfy. A file with a NULL `partition` matches.
//!
//! ```text
//! winner adds -> SemiJoin(checked versions) -> Filter(predicate OR partition IS NULL) -> version
//! ```
//!
//! The predicate filters only a partitioned table with a `Files` scope that has a partition
//! predicate. The check reads no `dataChange` flag from the winner rows.

#[cfg(test)]
mod tests;

use delta_kernel::expressions::{
    BinaryExpressionOp, Expression, Predicate, PredicateRef, col, column_name, lit,
};
use delta_kernel::plans::{PlanBuilder, PlanExecutor};
use delta_kernel::scan::PrefixColumns;
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::WinnerFacts;
use delta_kernel::transaction::winner_file_columns::column::{PARTITION, VERSION};
use delta_kernel::transaction::winner_file_columns::kind;
use delta_kernel::transforms::ExpressionTransform as _;
use delta_kernel::{KernelError, KernelResult, Version};

use super::relations::{keys_of, kind_is, min_key_of, run_min_key, version_values, versions_of};
use super::winner_rules::{ROW_TRACKING_DOMAIN, is_backfill};
use super::{ReadScope, TxnInputs};

/// A file-level check that a winner fails.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileCheck {
    /// The winner adds a file that T should have read.
    ReadAppend,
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
    let branches = [(
        FileCheck::ReadAppend,
        read_append_versions(winner_files, winners, txn, partitioned)?,
    )];
    let keys = branches
        .into_iter()
        .flat_map(|(check, versions)| versions.map(|versions| check_keys_of(versions, check)))
        .collect::<KernelResult<Vec<_>>>()?;
    if keys.is_empty() {
        return Ok(None);
    }
    let minimum = run_min_key(executor, min_key_of(PlanBuilder::union_all(keys)?)?)?;
    minimum.map(decode_key).transpose()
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

/// The number of file checks. A key is `version * CHECK_COUNT + check`, so the smallest key holds
/// the smallest version, then the first check of that version.
const CHECK_COUNT: i64 = 3;

/// Keeps the key of each `version` of `versions` for `check`.
fn check_keys_of(versions: PlanBuilder, check: FileCheck) -> KernelResult<PlanBuilder> {
    let key = Expression::binary(
        BinaryExpressionOp::Plus,
        Expression::binary(
            BinaryExpressionOp::Multiply,
            col!(VERSION),
            lit(CHECK_COUNT),
        ),
        lit(check_value(check)),
    );
    keys_of(versions, key)
}

/// Returns the version and file check of a key.
fn decode_key(key: i64) -> KernelResult<(Version, FileCheck)> {
    let version = Version::try_from(key.div_euclid(CHECK_COUNT)).map_err(|_| {
        KernelError::internal_error(format!("Negative winner version in file check key {key}"))
    })?;
    Ok((version, check_of_value(key.rem_euclid(CHECK_COUNT))?))
}

/// The literal `check` value of `check`. The values order the checks as one version reports them.
fn check_value(check: FileCheck) -> i64 {
    match check {
        FileCheck::ReadAppend => 0,
    }
}

/// The file check of a `check` value.
fn check_of_value(value: i64) -> KernelResult<FileCheck> {
    match value {
        0 => Ok(FileCheck::ReadAppend),
        _ => Err(KernelError::internal_error(format!(
            "Unknown file check value {value}"
        ))),
    }
}

/// The partition predicate of a `Files` scope, keyed by physical names.
fn partition_predicate(scope: &ReadScope) -> Option<&PredicateRef> {
    match scope {
        ReadScope::Files(files) => files.partition_predicate(),
        ReadScope::WholeTable | ReadScope::Nothing => None,
    }
}
