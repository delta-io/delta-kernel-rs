//! Plan helpers shared by the relations of the winning commits.

use crate::expressions::{Expression, Predicate, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::ScanFile;
use crate::schema::{DataType, SchemaRef};
use crate::winning_commits::WinningCommits;
use crate::{KernelResult, version_as_i64};

/// The `commitInfo.tags` key that marks a commit as identity-only.
pub(super) const IDENTITY_TAG: &str = "delta.identity.schemaUpdate";
/// The only value of [`IDENTITY_TAG`] that marks a commit as identity-only.
pub(super) const IDENTITY_TAG_VALUE: &str = "true";

/// The file constant that holds each winner's version in a `ScanJson` of the winners. The scan
/// schemas name the same column `version`.
const FILE_VERSION: &str = "version";

/// A `ScanJson` over the commit files of `winners`. Each file's version is the file constant
/// `FILE_VERSION`, and each row of the scan is one line of a commit file. The plan reads the
/// winner files when it runs.
pub(super) fn scan_winner_files(
    winners: &WinningCommits,
    schema: SchemaRef,
) -> KernelResult<PlanBuilder> {
    let files = winners
        .commits()
        .iter()
        .map(|winner| {
            Ok(ScanFile {
                meta: winner.file_meta().clone(),
                file_constants: vec![version_as_i64(winner.version())?.into()],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::scan_json(files, &[FILE_VERSION], schema)
}

/// 1 when `predicate` holds, NULL otherwise, so `count` over the column counts the matches.
pub(super) fn marker(predicate: Predicate) -> Expression {
    Expression::case_when([(predicate, lit(1i64))], null_lit(DataType::LONG))
}

/// Holds when a counted column is above zero.
pub(super) fn has_any(count: &str) -> Predicate {
    Expression::column([count]).gt(lit(0i64))
}

/// Holds when a counted column is above one.
pub(super) fn more_than_one(count: &str) -> Predicate {
    Expression::column([count]).gt(lit(1i64))
}

/// Holds for a boolean `value` that is TRUE. NULL gives FALSE.
pub(super) fn is_true(value: Expression) -> Predicate {
    Predicate::not(value.distinct(lit(true)))
}
