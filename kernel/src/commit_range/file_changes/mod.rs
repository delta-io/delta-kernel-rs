//! [`FileChange`]: the files that each commit of a [`CommitRange`] added and removed, listed by a
//! declarative plan whose rows belong to the connector. The `File changes` section of the
//! [`commit_range`](super) module docs describes how the plan and the commit summaries work
//! together.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CommitRange, file_data_change};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_NAME, REMOVE_NAME};
use crate::expressions::{Expression, Predicate, col, column_name};
use crate::log_segment::version_tagged_scan_files;
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::Agg;
use crate::plans::{Plan, PlanBuilder};
use crate::scan::log_replay::{DATA_CHANGE_NAME, PATH_NAME};
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema};
use crate::struct_patch::project_struct_preserving_nulls;
use crate::utils::require;
use crate::{KernelError, KernelResult, Result, Version};

#[cfg(test)]
mod tests;

impl CommitRange {
    /// Returns a plan that lists the files the commits of `versions` in this range added and
    /// removed, or `None` if `versions` is empty.
    ///
    /// The plan has one row per commit and file path with an `add` or `remove` action that changes
    /// data, with the schema of [`FileChange`]. Kernel does not execute the plan: the connector
    /// runs it and owns its rows (see
    /// [Consuming terminal results](crate::plans#consuming-terminal-results)). The order of the
    /// rows is unspecified. `versions` may be in any order.
    ///
    /// The plan pairs the `add` and `remove` actions of a commit by path, comparing the paths as
    /// the actions record them, without decoding them. It leaves out actions whose `dataChange` is
    /// false or null, such as those of a compaction, and actions without `path`, and it ignores
    /// `cdc` actions.
    ///
    /// The plan validates nothing, so it relies on two preconditions:
    ///
    /// - Summarize the range with [`CommitRange::commit_summaries`] first. It rejects a commit that
    ///   Kernel cannot read, that holds an `add` or `remove` action without `path` or `dataChange`,
    ///   or that mixes `dataChange` values.
    /// - Pass the versions of every commit whose [`CommitSummary::has_data_change`] is not
    ///   `Some(false)`: Kernel cannot check that a commit left out changes no data.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::CommitRange`] if the range was built with commit range validation
    /// disabled, even if `versions` is empty, or if `versions` holds a version that is not a commit
    /// of the range or holds a version more than once.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use delta_kernel::commit_range::CommitRange;
    /// # use delta_kernel::{Engine, Snapshot};
    /// # fn list(engine: &dyn Engine) -> delta_kernel::Result<()> {
    /// let snapshot = Snapshot::builder_for("file:///data/T").at_version(10).build(engine)?;
    /// let range = CommitRange::builder_for("file:///data/T", 11)
    ///     .with_end_version(20)
    ///     .build(engine)?;
    /// let summaries = range.commit_summaries(engine, Some(&snapshot.table_state()))?;
    /// let versions: Vec<_> = summaries
    ///     .iter()
    ///     .filter(|summary| summary.has_data_change() != Some(false))
    ///     .map(|summary| summary.version())
    ///     .collect();
    /// if let Some(plan) = range.file_changes_plan(&versions)? {
    ///     // Run `plan` in the connector's query engine and reject any row whose
    ///     // `numAddActions` or `numRemoveActions` is above one.
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`CommitSummary::has_data_change`]: super::CommitSummary::has_data_change
    pub fn file_changes_plan(&self, versions: &[Version]) -> Result<Option<Plan>> {
        self.require_commit_actions_supported("Listing file changes")?;
        let commits = self.commits_of(versions)?;
        let files = version_tagged_scan_files(commits, ParsedLogPath::version_as_i64)?;
        // Leaving out the actions without a path makes the grouping key, and so the declared
        // non-nullable `path` of the output, never null.
        let keep = Predicate::and(
            Predicate::from_expr(file_data_change()),
            col!(PATH_NAME).is_not_null(),
        );
        let side_schema = FileChangeSide::to_schema();
        let output = Expression::struct_from([
            col!(VERSION),
            col!(PATH_NAME),
            project_struct_preserving_nulls([ADD_NAME], &side_schema),
            project_struct_preserving_nulls([REMOVE_NAME], &side_schema),
            col!(NUM_ADD_ACTIONS),
            col!(NUM_REMOVE_ACTIONS),
        ]);
        let plan = PlanBuilder::scan_json(files, &[VERSION], scan_schema()?)?
            .project_patch(|patch| {
                patch.append(
                    StructField::nullable(PATH_NAME, DataType::STRING),
                    Expression::coalesce([
                        Expression::column([ADD_NAME, PATH_NAME]),
                        Expression::column([REMOVE_NAME, PATH_NAME]),
                    ]),
                )
            })?
            .filter(keep)?
            .aggregate_by(
                [column_name!(VERSION), column_name!(PATH_NAME)],
                |aggregate| {
                    aggregate
                        .first_non_null(column_name!(ADD_NAME))
                        .first_non_null(column_name!(REMOVE_NAME))
                        .aggregate_as(Agg::count(column_name!(ADD_NAME)), NUM_ADD_ACTIONS)
                        .aggregate_as(Agg::count(column_name!(REMOVE_NAME)), NUM_REMOVE_ACTIONS)
                },
            )?
            .project(output, FileChange::schema_ref().clone())?
            .build_opt()?;
        Ok(plan)
    }

    /// The commit files of `versions`. Returns an error if a version is not a commit of this range
    /// or is listed more than once.
    fn commits_of(&self, versions: &[Version]) -> KernelResult<Vec<&ParsedLogPath>> {
        let commits: HashMap<_, _> = self
            .commit_files
            .iter()
            .map(|commit| (commit.version, commit))
            .collect();
        let mut seen = HashSet::with_capacity(versions.len());
        let mut selected = Vec::with_capacity(versions.len());
        for &version in versions {
            require!(
                seen.insert(version),
                KernelError::CommitRange(format!("Version {version} is listed more than once"))
            );
            let commit = commits.get(&version).ok_or_else(|| {
                KernelError::CommitRange(format!(
                    "Version {version} is not a commit of the range from version {} to {}",
                    self.start_version, self.end_version
                ))
            })?;
            selected.push(*commit);
        }
        Ok(selected)
    }
}

/// One row of a [`CommitRange::file_changes_plan`]: the `add` and `remove` actions that change
/// data for one file path in one commit. Its [`ToSchema`] schema is the output schema of the plan.
///
/// A connector that consumes the rows with Kernel's types can collect them into this type (see
/// [`crate::plans`]); one that runs the plan in its own query engine reads the same columns.
///
/// A row with both sides whose deletion vectors differ is one file that the commit replaced in
/// place: the remove side is the file before the commit, and the add side the file after it. For a
/// pair with the same deletion vector, or none on both sides, the protocol does not define which
/// of the two actions applies last. Each side holds only what its action records. A `remove` action
/// need not record the size, partition values or row tracking fields of its file, so these may be
/// null on the remove side while the add side has them.
///
/// A side is present exactly when its count is positive. A row whose
/// [`num_add_actions`](Self::num_add_actions) or [`num_remove_actions`](Self::num_remove_actions)
/// is above one belongs to an invalid commit, and the connector must reject it: its side of that
/// kind is then an arbitrary one of those actions. [`CommitRange::commit_summaries`] does not
/// reject such a commit.
#[derive(Debug, Clone, PartialEq, ToSchema, TryFromStructData)]
#[non_exhaustive]
pub struct FileChange {
    /// The version of the commit.
    pub version: i64,
    /// The path of the file as the commit's actions record it: a URL-encoded path relative to
    /// the table root, or an absolute URI.
    pub path: String,
    /// The file as the commit added it, or `None` if no `add` action of the commit for the path
    /// changes data.
    pub add: Option<FileChangeSide>,
    /// The file as the commit removed it, or `None` if no `remove` action of the commit for the
    /// path changes data.
    pub remove: Option<FileChangeSide>,
    /// How many `add` actions that change data the commit holds for the path.
    pub num_add_actions: i64,
    /// How many `remove` actions that change data the commit holds for the path.
    pub num_remove_actions: i64,
}

/// The fields of one `add` or `remove` action of a [`FileChange`], as the commit records them.
///
/// Every field is `None` if the action does not record it. The Delta protocol requires some of
/// them on an `add` action, but the plan does not check that. It does not check the fields of
/// `deletionVector` either, so decoding the row into this type, or an executor that enforces
/// nullability, may fail on a malformed deletion vector.
#[derive(Debug, Clone, PartialEq, ToSchema, TryFromStructData)]
#[non_exhaustive]
pub struct FileChangeSide {
    /// The size of the file in bytes.
    pub size: Option<i64>,
    /// The file's partition values, unparsed, by partition column. Under column mapping the keys
    /// are the physical names of the columns. A value is `None` for a null partition value.
    pub partition_values: Option<HashMap<String, Option<String>>>,
    /// The deletion vector of the file.
    pub deletion_vector: Option<DeletionVectorDescriptor>,
    /// The row ID of the file's first row, under row tracking.
    pub base_row_id: Option<i64>,
    /// The first version of the table that holds an `add` action for the file, under row
    /// tracking.
    pub default_row_commit_version: Option<i64>,
}

const NUM_ADD_ACTIONS: &str = "numAddActions";
const NUM_REMOVE_ACTIONS: &str = "numRemoveActions";

/// What the plan reads from each commit file, tagged with the file's version.
fn scan_schema() -> KernelResult<SchemaRef> {
    let fields = [
        scan_action_field(ADD_NAME)?,
        scan_action_field(REMOVE_NAME)?,
        StructField::not_null(VERSION, DataType::LONG),
    ];
    Ok(Arc::new(StructType::try_new(fields)?))
}

/// The field of the `add` or `remove` action `name` that the plan reads: the `path` and
/// `dataChange` that it pairs and filters the actions by, followed by the fields of
/// [`FileChangeSide`].
fn scan_action_field(name: &str) -> KernelResult<StructField> {
    let pairing_fields = [
        StructField::nullable(PATH_NAME, DataType::STRING),
        StructField::nullable(DATA_CHANGE_NAME, DataType::BOOLEAN),
    ];
    let side_fields = FileChangeSide::schema_ref().fields().cloned();
    let fields = StructType::try_new(pairing_fields.into_iter().chain(side_fields))?;
    Ok(StructField::nullable(name, fields))
}
