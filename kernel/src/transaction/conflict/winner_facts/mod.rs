//! The facts of the winning commits of a conflict, as a plan.
//!
//! Each winner's commit file is read with `ScanJson`. The plan returns one [`WinnerFacts`] row for
//! each winner. The row holds the winner's own protocol and metadata values. The rows are not diffs
//! against the state before the winner, and they come in no defined order. See
//! [`winner_facts_plan`].

#[cfg(test)]
mod tests;

use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};
use winner_facts_columns::column::{IS_BLIND_APPEND, OPERATION, VERSION};

use super::winner_plan::{
    IDENTITY_TAG, IDENTITY_TAG_VALUE, has_any, is_true, marker, more_than_one, scan_winner_files,
};
use crate::actions::{
    CHECKPOINT_ACTION_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, METADATA_FIELD,
    METADATA_NAME, Metadata, PROTOCOL_FIELD, PROTOCOL_NAME, Protocol,
};
use crate::expressions::{Expression, Predicate, Scalar, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::schema::{DataType, SchemaRef, ToSchema as _, lazy_schema_ref};
use crate::winning_commits::WinningCommits;
use crate::{KernelResult, version_as_i64};

/// The column names of the `winner_facts` relation.
pub mod winner_facts_columns {
    /// The column names of the relation, in the order of [`super::WinnerFacts`]'s fields.
    pub mod column {
        /// The version of the winner.
        pub const VERSION: &str = "version";
        /// The `operation` of the winner's `commitInfo` action.
        pub const OPERATION: &str = "operation";
        /// The `isBlindAppend` flag of the winner's `commitInfo` action.
        pub const IS_BLIND_APPEND: &str = "is_blind_append";
        /// The winner's `protocol` action.
        pub const PROTOCOL: &str = "protocol";
        /// The winner's `metaData` action.
        pub const METADATA: &str = "metadata";
        /// Whether the commit is marked identity-only.
        pub const IDENTITY_ONLY: &str = "identity_only";
        /// Whether the winner is a manifest commit.
        pub const IS_MANIFEST_COMMIT: &str = "is_manifest_commit";
        /// Whether the commit file has no line, or has more than one `commitInfo`, `protocol` or
        /// `metaData` action.
        pub const MALFORMED: &str = "malformed";
    }
}

/// The facts of one winning commit.
///
/// The plan from [`ConflictView::winner_facts`](super::ConflictView::winner_facts) returns one row
/// for each winner.
#[derive(Debug, Clone, PartialEq, Eq, ToSchema, TryFromStructData)]
#[schema_snake_case]
#[non_exhaustive]
pub struct WinnerFacts {
    /// The version of the winning commit.
    pub version: i64,
    /// The `operation` of the commit's `commitInfo` action. `None` when the commit has no
    /// `commitInfo` action, or when that action has no operation.
    pub operation: Option<String>,
    /// The `isBlindAppend` flag of the commit's `commitInfo` action. `false` when the action or
    /// the flag is absent.
    pub is_blind_append: bool,
    /// The commit's top-level `protocol` action. `None` when the commit has none. A manifest
    /// commit carries its protocol inside `checkpoint`, so check `is_manifest_commit` first.
    pub protocol: Option<Protocol>,
    /// The commit's top-level `metaData` action. `None` when the commit has none. A manifest
    /// commit carries its metadata inside `checkpoint`, so check `is_manifest_commit` first.
    pub metadata: Option<Metadata>,
    /// `true` when the commit sets `commitInfo.tags."delta.identity.schemaUpdate"` to exactly
    /// `"true"`. Kernel does not check the metadata. `None` without a `metaData` action.
    pub identity_only: Option<bool>,
    /// `true` when the commit has a top-level `checkpoint` action, which marks a manifest commit.
    pub is_manifest_commit: bool,
    /// `true` when the commit file has no line, or has more than one `commitInfo`, `protocol` or
    /// `metaData` action. Do not trust the other fields of such a row.
    pub malformed: bool,
}

/// Returns the plan of the [`WinnerFacts`] of each winner.
///
/// Every winner has a row, including a winner whose commit file is empty.
pub(crate) fn winner_facts_plan(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let lines = scan_winners(winners)?;
    let rows = winner_rows(winners)?;
    PlanBuilder::union_all([lines, rows])?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.first_non_null(column_name!(OPERATION))
                .first_non_null(column_name!(IS_BLIND_APPEND))
                .first_non_null(column_name!(IDENTITY_TAG_COLUMN))
                .first_non_null(column_name!(PROTOCOL_NAME))
                .first_non_null(column_name!(METADATA_NAME))
                .count(column_name!(COMMIT_INFO_MARKER))
                .count(column_name!(PROTOCOL_MARKER))
                .count(column_name!(METADATA_MARKER))
                .count(column_name!(CHECKPOINT_MARKER))
                .count(column_name!(LINE_MARKER))
        })?
        .project(fact_expr(), WinnerFacts::schema_ref().clone())
}

// === Plan internals ===

/// The fields of each winner's commit file that the plan reads. Each action is a nullable
/// struct, set when the action is present. `VERSION` is the file constant of the winner.
static SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "tags": {
            nullable (IDENTITY_TAG): STRING,
        },
    },
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    nullable (CHECKPOINT_ACTION_NAME): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

/// One row for each line of a commit file, or one row for a winner with no line. A marker is 1
/// when its line or action is present and NULL otherwise. The `count` over a marker counts the
/// lines or the actions.
static LINE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    nullable (IS_BLIND_APPEND): BOOLEAN,
    nullable (IDENTITY_TAG_COLUMN): STRING,
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    nullable (COMMIT_INFO_MARKER): LONG,
    nullable (PROTOCOL_MARKER): LONG,
    nullable (METADATA_MARKER): LONG,
    nullable (CHECKPOINT_MARKER): LONG,
    nullable (LINE_MARKER): LONG,
};

const IDENTITY_TAG_COLUMN: &str = "identity_tag";
const COMMIT_INFO_MARKER: &str = "commit_info_marker";
const PROTOCOL_MARKER: &str = "protocol_marker";
const METADATA_MARKER: &str = "metadata_marker";
const CHECKPOINT_MARKER: &str = "checkpoint_marker";
const LINE_MARKER: &str = "line_marker";

/// A `ScanJson` of the winners' commit files, projected to the layout of `LINE_SCHEMA`.
fn scan_winners(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    scan_winner_files(winners, SCAN_SCHEMA.clone())?.project(line_expr(), LINE_SCHEMA.clone())
}

/// One `Values` row for each winner, with NULL in every field except the version. Each winner
/// gets a row even when its commit file has no line.
fn winner_rows(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let rows = winners
        .commits()
        .iter()
        .map(|winner| {
            let version: Scalar = version_as_i64(winner.version())?.into();
            let nulls = LINE_SCHEMA
                .fields()
                .filter(|field| field.name() != VERSION)
                .map(|field| Scalar::null(field.data_type().clone()));
            Ok(std::iter::once(version).chain(nulls).collect())
        })
        .collect::<KernelResult<Vec<Vec<Scalar>>>>()?;
    PlanBuilder::values(LINE_SCHEMA.clone(), rows)
}

/// One row for each line of a commit file, with the markers of its action.
fn line_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        col!(COMMIT_INFO_NAME, "operation"),
        col!(COMMIT_INFO_NAME, "isBlindAppend"),
        Expression::column([COMMIT_INFO_NAME, "tags", IDENTITY_TAG]),
        col!(PROTOCOL_NAME),
        col!(METADATA_NAME),
        marker(col!(COMMIT_INFO_NAME).is_not_null()),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
        marker(col!(CHECKPOINT_ACTION_NAME).is_not_null()),
        marker(Predicate::TRUE),
    ])
}

/// The [`WinnerFacts`] row of each winner, from its aggregated values and counts.
fn fact_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        col!(OPERATION),
        Expression::from_pred(is_true(col!(IS_BLIND_APPEND))),
        col!(PROTOCOL_NAME),
        col!(METADATA_NAME),
        Expression::case_when(
            [(col!(METADATA_NAME).is_null(), null_lit(DataType::BOOLEAN))],
            // A NULL tag gives FALSE.
            Expression::from_pred(Predicate::not(
                col!(IDENTITY_TAG_COLUMN).distinct(lit(IDENTITY_TAG_VALUE)),
            )),
        ),
        Expression::from_pred(has_any(CHECKPOINT_MARKER)),
        Expression::from_pred(Predicate::or_from([
            Predicate::not(has_any(LINE_MARKER)),
            more_than_one(COMMIT_INFO_MARKER),
            more_than_one(PROTOCOL_MARKER),
            more_than_one(METADATA_MARKER),
        ])),
    ])
}
