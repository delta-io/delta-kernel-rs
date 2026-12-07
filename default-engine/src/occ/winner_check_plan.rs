//! The summary plan reads one row for each winner from `winner_commits`.

use std::sync::LazyLock;

use delta_kernel::committer::WinningCommit;
use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData as _};
use delta_kernel::expressions::ColumnName;
use delta_kernel::plans::PlanResult;
use delta_kernel::schema::{ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use delta_kernel::{KernelError, KernelResult, Version};

use super::{
    ACTION_COUNT, COMMIT_INFO_COUNT, IS_BLIND_APPEND, IS_MANIFEST_COMMIT, OPERATION, VERSION,
    to_version, visit_batches,
};

/// The summary of each winner, from `winner_commits`.
pub(super) static COMMIT_SUMMARY_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    not_null (IS_BLIND_APPEND): BOOLEAN,
    not_null (COMMIT_INFO_COUNT): LONG,
    not_null (ACTION_COUNT): LONG,
    not_null (IS_MANIFEST_COMMIT): BOOLEAN,
};

/// The summary of one winner: one row of `winner_commits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WinnerSummary {
    pub(super) version: Version,
    pub(super) operation: Option<String>,
    /// False when the winner has no `commitInfo.isBlindAppend`.
    pub(super) is_blind_append: bool,
    /// The winner has a top-level `checkpoint` action.
    pub(super) is_manifest_commit: bool,
}

/// Reads the `winner_commits` output into one summary for each winner, in ascending version
/// order. `winners` must be in ascending version order.
///
/// Returns an error for a winner that detection can't check: one whose commit file has no action,
/// such as an empty file, or one with more than one `commitInfo` action.
pub(super) fn read_winner_summaries(
    result: PlanResult,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerSummary>> {
    let SummaryVisitor {
        mut summaries,
        missing_action_versions,
        mut multi_commit_info_versions,
    } = visit_batches(result)?;
    // The engine can return the rows in any order.
    summaries.sort_by_key(|summary| summary.version);
    let returned = Vec::from_iter(summaries.iter().map(|summary| summary.version));
    let expected = Vec::from_iter(winners.iter().map(|winner| winner.version));
    if returned != expected {
        return Err(KernelError::internal_error(format!(
            "The winner summaries are at versions {returned:?}, but the winning commits are at \
             versions {expected:?}"
        )));
    }
    if let Some(missing) = missing_action_versions.iter().min() {
        return Err(KernelError::unsupported(format!(
            "Conflict detection read no action from the commit file of version {missing}"
        )));
    }
    // Each `first_non_null` aggregate picks its field on its own, so several `commitInfo` actions
    // could give a mixed summary.
    if !multi_commit_info_versions.is_empty() {
        multi_commit_info_versions.sort_unstable();
        return Err(KernelError::unsupported(format!(
            "Conflict detection can't check the winning commits at versions \
             {multi_commit_info_versions:?}, because each has more than one `commitInfo` action"
        )));
    }
    Ok(summaries)
}

/// Summaries of the winners, read in the column order of `COMMIT_SUMMARY_SCHEMA`.
#[derive(Default)]
struct SummaryVisitor {
    summaries: Vec<WinnerSummary>,
    missing_action_versions: Vec<Version>,
    multi_commit_info_versions: Vec<Version>,
}

impl RowVisitor for SummaryVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| COMMIT_SUMMARY_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [
            version,
            operation,
            is_blind_append,
            commit_info_count,
            action_count,
            is_manifest_commit,
        ] = getters
        else {
            return Err(KernelError::internal_error(format!(
                "Unexpected winner summary getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let version = to_version(version.get(row, VERSION)?)?;
            let commit_info_count: i64 = commit_info_count.get(row, COMMIT_INFO_COUNT)?;
            let action_count: i64 = action_count.get(row, ACTION_COUNT)?;
            if action_count == 0 {
                self.missing_action_versions.push(version);
            }
            if commit_info_count > 1 {
                self.multi_commit_info_versions.push(version);
            }
            self.summaries.push(WinnerSummary {
                version,
                operation: operation.get_opt(row, OPERATION)?,
                is_blind_append: is_blind_append.get(row, IS_BLIND_APPEND)?,
                is_manifest_commit: is_manifest_commit.get(row, IS_MANIFEST_COMMIT)?,
            });
        }
        Ok(())
    }
}
