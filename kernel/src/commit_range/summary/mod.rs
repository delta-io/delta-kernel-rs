//! [`CommitSummaryPlan`] and [`CommitSummary`]: what each commit of a [`CommitRange`] did, read
//! through a declarative plan. The `Commit summaries` section of the [`commit_range`](super)
//! module docs describes the flow and which checks are Kernel's.
//!
//! The rows of the plan belong to Kernel. Their schema is an implementation detail: pass them to
//! [`CommitSummaryPlan::validate_and_get_commit_summaries`] unchanged instead of reading them.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use itertools::Itertools as _;

use super::actions::{ensure_commit_readable, resolve_commit_timestamp};
use super::schema_changes::{SchemaChange, diff_schemas};
use super::{CommitOrdering, CommitRange, add_version_context, with_version_context};
use crate::actions::visitors::{
    METADATA_LEAVES, PROTOCOL_LEAVES, visit_metadata_at, visit_protocol_at,
};
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, METADATA_FIELD, METADATA_NAME, Metadata, PROTOCOL_FIELD,
    PROTOCOL_NAME, Protocol, REMOVE_NAME,
};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{
    ColumnName, Expression, Predicate, Scalar, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, ScanFile};
use crate::plans::{Plan, PlanBuilder};
use crate::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, lazy_schema_ref, schema,
};
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::utils::require;
use crate::{EngineData, KernelError, KernelResult, Result, Snapshot, Version};

#[cfg(test)]
mod tests;

impl CommitRange {
    /// Returns the plan that summarizes the commits of this range, together with the state that
    /// validates the plan's result. See [`CommitSummaryPlan`] for how to use it.
    ///
    /// Kernel reads no commit to build the plan. `base` tells Kernel the state of the table that
    /// the commits of the range apply to; see [`RangeBase`] for which one to pass. Every commit
    /// is validated against the table's full protocol and metadata, and every summary reports
    /// the table's schema and partition columns.
    ///
    /// The versions that `base` requires are relative to this range's start version, its lowest
    /// version, whatever the range's [`CommitOrdering`].
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::CommitRange`] if the range was built with commit range validation
    /// disabled, or if the state of `base` belongs to a different table or to a version other
    /// than the one its [`RangeBase`] variant requires. Returns an error if Kernel cannot read
    /// the table in that state.
    pub fn get_commit_summary_plan(&self, base: RangeBase) -> Result<CommitSummaryPlan> {
        self.require_commit_actions_supported("A commit summary plan")?;
        let (state, anchor_version, anchor_name) = match &base {
            RangeBase::BeforeStart(state) => {
                let before_start = self.start_version.checked_sub(1).ok_or_else(|| {
                    KernelError::CommitRange(
                        "a commit range that starts at version 0 has no version before it; \
                         summarize it with RangeBase::AtFirstVersion"
                            .to_string(),
                    )
                })?;
                (state, before_start, "the version before start_version")
            }
            RangeBase::AtFirstVersion(state) => (state, self.start_version, "start_version"),
        };
        self.ensure_table_at(
            &state.table_config,
            "table state",
            anchor_version,
            anchor_name,
        )?;

        let (files, commits): (Vec<_>, Vec<_>) = self
            .commit_files
            .iter()
            .sorted_by_key(|commit| commit.version)
            .map(|commit| {
                let file = ScanFile {
                    meta: commit.location.clone(),
                    file_constants: vec![Scalar::Long(commit.version_as_i64()?)],
                };
                Ok::<_, KernelError>((file, (commit.version, commit.location.last_modified)))
            })
            .process_results(|pairs| pairs.unzip())?;
        Ok(CommitSummaryPlan {
            plan: summary_plan(files)?,
            commits,
            commit_ordering: self.commit_ordering,
            base,
        })
    }
}

/// The state of a table as of one version, as far as Kernel needs it to interpret the commits
/// that follow: an opaque value that a connector obtains from Kernel and passes back to it.
///
/// A connector gets one from a snapshot with [`TableState::from_snapshot`] and passes it to
/// [`CommitRange::get_commit_summary_plan`] in a [`RangeBase`].
#[derive(Debug, Clone)]
pub struct TableState {
    /// The table's protocol and metadata.
    table_config: Arc<TableConfiguration>,
}

impl TableState {
    /// The state of the table of `snapshot` as of the snapshot's version.
    pub fn from_snapshot(snapshot: &Snapshot) -> Self {
        Self {
            table_config: Arc::new(snapshot.table_configuration().clone()),
        }
    }
}

/// The state of the table that the commits of a [`CommitRange`] apply to, for
/// [`CommitRange::get_commit_summary_plan`].
///
/// Pass [`RangeBase::BeforeStart`] whenever the version before the range can be loaded. Only
/// with it does Kernel know what the first commit of the range changed.
#[derive(Debug, Clone)]
pub enum RangeBase {
    /// The state of the table at the version before the range's start version. Every commit of
    /// the range reports what it changed.
    BeforeStart(TableState),
    /// The state of the table at the range's start version, for a range that starts at the first
    /// version of the table that can be loaded: version 0, or a version whose predecessor is no
    /// longer available, for example after the table's log was cleaned up.
    ///
    /// The first commit of the range is then the start of the table's available history and
    /// reports no schema changes. Every later commit reports what it changed.
    ///
    /// For version 0 this is exact: no data precedes the table's first commit. For a later
    /// version it is an assumption, and Kernel cannot check it. It is wrong only if all of the
    /// following hold:
    ///
    /// - The version before the range's start version cannot be loaded, which means that the table
    ///   has a checkpoint at the start version.
    /// - The commit at the start version changes the table's schema or partition columns in a way
    ///   that data written with the schema before it cannot be read with the schema after it, for
    ///   example by replacing the table.
    /// - The same commit removes data files, which were written with the schema before it.
    ///
    /// A connector that then reads the removed files with the table's later schema, for example
    /// to produce the rows that the commit deleted, reads them with a schema that does not
    /// match them.
    AtFirstVersion(TableState),
}

/// A plan that summarizes the commits of a [`CommitRange`], and the state Kernel needs to turn
/// the plan's result into [`CommitSummary`] values.
///
/// Summarizing takes two steps: execute [`plan`](Self::plan) with a query engine, then pass
/// every batch it produces to
/// [`validate_and_get_commit_summaries`](Self::validate_and_get_commit_summaries), which
/// consumes this value:
///
/// ```no_run
/// # use std::sync::Arc;
/// # use delta_kernel::commit_range::{CommitRange, RangeBase, TableState};
/// # use delta_kernel::{Engine, Operation, Snapshot};
/// # fn summarize(engine: Arc<dyn Engine>) -> delta_kernel::Result<()> {
/// let before_start = Snapshot::builder_for("file:///data/T")
///     .at_version(2)
///     .build(engine.as_ref())?;
/// let range = CommitRange::builder_for("file:///data/T", 3)
///     .with_end_version(7)
///     .build(engine.as_ref())?;
///
/// let base = RangeBase::BeforeStart(TableState::from_snapshot(&before_start));
/// let summary_plan = range.get_commit_summary_plan(base)?;
/// // Any query engine can run the plan. Here the engine's own plan executor does.
/// let rows = engine
///     .require_plan_executor()?
///     .execute_op(Operation::QueryPlan(summary_plan.plan().clone()))?
///     .into_data()?;
/// let summaries = summary_plan.validate_and_get_commit_summaries(rows)?;
/// for commit in &summaries {
///     println!("v={} changed data: {:?}", commit.version(), commit.has_data_change());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct CommitSummaryPlan {
    plan: Plan,
    /// The version and file modification time of every commit, in ascending version order.
    commits: Vec<(Version, i64)>,
    commit_ordering: CommitOrdering,
    /// The state of the table that the commits apply to.
    base: RangeBase,
}

impl CommitSummaryPlan {
    /// The plan to execute. It produces one row per commit, in no particular order.
    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Validates the rows that [`plan`](Self::plan) produced and returns one summary per commit
    /// of the range, in the range's [`CommitOrdering`].
    ///
    /// `plan_result` must hold every row of the plan, in any order and batching.
    ///
    /// Commits are validated in ascending version order whatever the range's ordering, each
    /// against the protocol and metadata in effect at that commit. Validation and timestamps
    /// follow [`CommitRange::commits`] over an ascending range, with these differences:
    ///
    /// - A commit with more than one `protocol`, `metaData`, or `commitInfo` action is rejected,
    ///   because the plan cannot tell which one comes first.
    /// - Where in-commit timestamps apply, the timestamp is taken from the commit's `commitInfo`
    ///   without checking that it is the commit's first action.
    /// - Of the fields that the Delta protocol requires of an `add` or `remove` action, only `path`
    ///   and `dataChange` are checked, because the plan reads no other.
    ///
    /// # Errors
    ///
    /// Returns an error if a commit of the range is invalid according to the Delta protocol as
    /// far as the plan reads the commit, if Kernel does not support reading the table as of a
    /// commit, or if `plan_result` does not hold exactly one row for every commit of the range.
    pub fn validate_and_get_commit_summaries(
        self,
        plan_result: impl IntoIterator<Item = KernelResult<Box<dyn EngineData>>>,
    ) -> Result<Vec<CommitSummary>> {
        let rows = self.read_rows(plan_result)?;
        // The state before the first commit of the table's available history is unknown, so
        // that commit reports no changes to the schema and the partition columns.
        let (state, first_commit_reports_changes) = match self.base {
            RangeBase::BeforeStart(state) => (state, true),
            RangeBase::AtFirstVersion(state) => (state, false),
        };
        let mut table_config = state.table_config;
        let mut summaries = Vec::with_capacity(self.commits.len());
        for (index, (&(version, last_modified), row)) in self.commits.iter().zip(rows).enumerate() {
            let reports_changes = index > 0 || first_commit_reports_changes;
            let summary = summarize_commit(
                &mut table_config,
                version,
                last_modified,
                row,
                reports_changes,
            )
            .map_err(|error| add_version_context(version, error))?;
            summaries.push(summary);
        }
        if self.commit_ordering == CommitOrdering::DescendingOrder {
            summaries.reverse();
        }
        Ok(summaries)
    }

    /// Reads the plan's rows and returns the row of every commit of the range, in ascending
    /// version order.
    fn read_rows(
        &self,
        plan_result: impl IntoIterator<Item = KernelResult<Box<dyn EngineData>>>,
    ) -> KernelResult<Vec<SummaryRow>> {
        let mut visitor = SummaryRowVisitor::default();
        for batch in plan_result {
            visitor.visit_rows_of(batch?.as_ref())?;
        }
        let mut rows = visitor.rows;
        let commit_rows = self
            .commits
            .iter()
            .map(|&(version, _)| {
                // Every action of a commit contributes to its row, so only a commit file without
                // any action has none. Such a file is not a valid commit.
                rows.remove(&version).ok_or_else(|| {
                    KernelError::CommitRange(format!(
                        "Commit summary result has no row for version {version}"
                    ))
                })
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if let Some(version) = rows.keys().min() {
            return Err(KernelError::CommitRange(format!(
                "Commit summary result has a row for version {version}, which is not a commit \
                 of the range"
            )));
        }
        Ok(commit_rows)
    }
}

/// What one commit of a [`CommitRange`] did to its table, independent of how the table's log
/// records it.
///
/// A value that the commit does not record, or that Kernel cannot derive, is `None`. `None` never
/// means zero or false: a connector that needs a value it did not get must assume the least
/// convenient one.
///
/// Two facts have no `None`. The first commit of a range that was summarized with
/// [`RangeBase::AtFirstVersion`] reports no [`schema_changes`](Self::schema_changes) and no
/// [change of the partition columns](Self::partition_columns_changed), although Kernel does
/// not know the table before it.
#[derive(Debug, Clone)]
pub struct CommitSummary {
    version: Version,
    timestamp: i64,
    /// The table configuration as of this commit, shared with the other commits that it applies
    /// to. It carries the version of the commit that set it last, not `version`.
    table_config: Arc<TableConfiguration>,
    schema_changes: Vec<SchemaChange>,
    partition_columns_changed: bool,
    has_data_change: Option<bool>,
    num_added_files: Option<i64>,
    num_removed_files: Option<i64>,
    operation: Option<String>,
    operation_metrics: Option<HashMap<String, String>>,
}

impl CommitSummary {
    /// The version of the commit.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The timestamp of the commit in milliseconds since the Unix epoch, as resolved by
    /// [`CommitAction::timestamp`](super::CommitAction::timestamp).
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// The logical schema of the table as of this commit.
    pub fn schema(&self) -> &SchemaRef {
        self.table_config.logical_schema_ref()
    }

    /// The logical names of the table's partition columns as of this commit.
    pub fn partition_columns(&self) -> &[String] {
        self.table_config.metadata().partition_columns()
    }

    /// Whether this commit changed the table's partition columns: their names or their order.
    /// Data files written before such a commit are laid out by other columns than
    /// [`partition_columns`](Self::partition_columns) names.
    ///
    /// The first commit of a range that was summarized with [`RangeBase::AtFirstVersion`]
    /// reports no change, like its [`schema_changes`](Self::schema_changes).
    pub fn partition_columns_changed(&self) -> bool {
        self.partition_columns_changed
    }

    /// Whether row tracking is enabled on the table as of this commit.
    pub fn is_row_tracking_enabled(&self) -> bool {
        self.table_config
            .is_feature_enabled(&TableFeature::RowTracking)
    }

    /// The changes this commit made to the table's schema, which is empty if the commit left
    /// the schema unchanged. See [`SchemaChange`] for how columns are matched and for the
    /// commits that report every column as dropped and added.
    ///
    /// The first commit of a range that was summarized with [`RangeBase::AtFirstVersion`]
    /// reports no changes; see there for when that is an assumption.
    pub fn schema_changes(&self) -> &[SchemaChange] {
        &self.schema_changes
    }

    /// Whether the commit changed the table's data: it added or removed a file that does.
    /// Commits that only rearrange existing data, such as compaction, do not.
    ///
    /// On a table with adaptive metadata, the commit itself records whether it changes data,
    /// and that takes precedence over its files. This is `None` if such a commit does not
    /// record it.
    pub fn has_data_change(&self) -> Option<bool> {
        self.has_data_change
    }

    /// The number of files the commit added, whether or not they change the table's data. This
    /// is `None` if the commit records its file changes only in the table's adaptive metadata
    /// tree, which the summary plan does not read.
    pub fn num_added_files(&self) -> Option<i64> {
        self.num_added_files
    }

    /// The number of files the commit removed, whether or not they change the table's data, or
    /// `None` under the same condition as [`num_added_files`](Self::num_added_files).
    pub fn num_removed_files(&self) -> Option<i64> {
        self.num_removed_files
    }

    /// The name of the operation that wrote the commit, exactly as its writer recorded it, or
    /// `None` if the writer recorded none. The Delta protocol does not define operation names: a
    /// connector that interprets them must know the conventions of the table's writers.
    pub fn operation(&self) -> Option<&str> {
        self.operation.as_deref()
    }

    /// The metrics that the writer of the commit recorded for its operation, by name and
    /// unparsed, or `None` if the writer recorded none. A metric recorded as null is omitted. Like
    /// [`operation`](Self::operation), the names and meanings are conventions of the writer.
    ///
    /// The plan reads every metric as a string. A metric recorded as a JSON number or boolean
    /// is reported as text. One recorded as a JSON array or object is not a string:
    /// what the plan's scan makes of it is up to the engine that executes the plan, and Kernel's
    /// own JSON readers fail.
    pub fn operation_metrics(&self) -> Option<&HashMap<String, String>> {
        self.operation_metrics.as_ref()
    }
}

/// Applies the commit that `row` describes to `table_config`, the configuration of the table
/// before the commit, and returns the summary of the commit. A commit that does not report
/// changes reports that it left the schema and the partition columns as they were.
fn summarize_commit(
    table_config: &mut Arc<TableConfiguration>,
    version: Version,
    last_modified: i64,
    row: SummaryRow,
    reports_changes: bool,
) -> Result<CommitSummary> {
    for (action, count, is_read) in [
        (
            PROTOCOL_NAME,
            row.num_protocol_actions,
            row.protocol.is_some(),
        ),
        (
            METADATA_NAME,
            row.num_metadata_actions,
            row.metadata.is_some(),
        ),
        // A commit with more than one commitInfo has no single timestamp and operation. No
        // field of a commitInfo is required to read it.
        (COMMIT_INFO_NAME, row.num_commit_info_actions, true),
    ] {
        require!(
            count <= 1,
            KernelError::InvalidProtocol(format!(
                "found {count} {action} actions, but a commit may hold at most one"
            ))
            .into()
        );
        // An action that lacks the field by which Kernel recognizes it would be ignored.
        require!(
            count == 0 || is_read,
            KernelError::InvalidProtocol(format!(
                "found a {action} action without a field that the Delta protocol requires"
            ))
            .into()
        );
    }
    // The file counts and the data change of the commit follow from the paths and the
    // `dataChange` of its add and remove actions.
    require!(
        row.num_add_paths == row.num_add_actions && row.num_remove_paths == row.num_remove_actions,
        KernelError::InvalidProtocol("found an add or remove action without a path".to_string())
            .into()
    );
    require!(
        row.num_data_change_flags == row.num_add_actions + row.num_remove_actions,
        KernelError::InvalidProtocol(
            "found an add or remove action without dataChange".to_string()
        )
        .into()
    );

    let mut schema_changes = Vec::new();
    let mut partition_columns_changed = false;
    if row.protocol.is_some() || row.metadata.is_some() {
        let after =
            TableConfiguration::try_new_from(table_config, row.metadata, row.protocol, version)?;
        ensure_commit_readable(Some(&after), None)?;
        if reports_changes {
            schema_changes = diff_schemas(
                table_config.logical_schema_ref(),
                table_config.column_mapping_mode(),
                after.logical_schema_ref(),
                after.column_mapping_mode(),
            )?;
            partition_columns_changed =
                after.metadata().partition_columns() != table_config.metadata().partition_columns();
        }
        *table_config = Arc::new(after);
    }

    let timestamp = resolve_commit_timestamp(
        version,
        last_modified,
        Some(table_config.as_ref()),
        row.in_commit_timestamp,
    )?;
    // A manifest commit whose content root is at its own version records its file changes
    // only in the adaptive metadata tree. TODO(#2866): count them from the tree.
    let files_in_commit = row
        .content_root_version
        .is_none_or(|root| Version::try_from(root) != Ok(version));
    // On a table with adaptive metadata, the commit records whether it changes data, and
    // that takes precedence over its files. The protocol alone tells whether the table has
    // adaptive metadata.
    let has_adaptive_metadata = table_config
        .protocol()
        .has_table_feature(&TableFeature::AdaptiveMetadataPreview);
    let has_data_change = if has_adaptive_metadata {
        row.data_change
    } else {
        files_in_commit.then_some(row.num_data_change_files > 0)
    };
    Ok(CommitSummary {
        version,
        timestamp,
        table_config: Arc::clone(table_config),
        schema_changes,
        partition_columns_changed,
        has_data_change,
        num_added_files: files_in_commit.then_some(row.num_add_actions),
        num_removed_files: files_in_commit.then_some(row.num_remove_actions),
        operation: row.operation,
        operation_metrics: row.operation_metrics,
    })
}

/// One row of the summary plan: what the commit file of one version contains.
#[derive(Debug, Default)]
struct SummaryRow {
    protocol: Option<Protocol>,
    metadata: Option<Metadata>,
    in_commit_timestamp: Option<i64>,
    operation: Option<String>,
    operation_metrics: Option<HashMap<String, String>>,
    /// Whether the commit changes data according to its `commitInfo`.
    data_change: Option<bool>,
    /// The content root version of the manifest commit that the `commitInfo` points at.
    content_root_version: Option<i64>,
    num_protocol_actions: i64,
    num_metadata_actions: i64,
    num_commit_info_actions: i64,
    num_add_actions: i64,
    num_remove_actions: i64,
    /// The `add` actions that hold a `path`.
    num_add_paths: i64,
    /// The `remove` actions that hold a `path`.
    num_remove_paths: i64,
    /// The `add` and `remove` actions that hold `dataChange`.
    num_data_change_flags: i64,
    /// The `add` and `remove` actions whose `dataChange` is true.
    num_data_change_files: i64,
}

/// Reads the rows of the summary plan by their commit versions.
#[derive(Default)]
struct SummaryRowVisitor {
    rows: HashMap<Version, SummaryRow>,
}

impl RowVisitor for SummaryRowVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| SUMMARY_SCHEMA.leaves(None));
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        // The getters follow the leaves of `SUMMARY_SCHEMA`: the version, the leaves of the
        // protocol and of the metadata, then the leaves that the last pattern below names.
        let wrong_getters = || {
            KernelError::internal_error(format!(
                "Wrong number of commit summary getters: {}",
                getters.len()
            ))
        };
        let [versions, rest @ ..] = getters else {
            return Err(wrong_getters());
        };
        let (protocol, rest) = rest
            .split_at_checked(PROTOCOL_LEAVES.as_ref().0.len())
            .ok_or_else(wrong_getters)?;
        let (metadata, rest) = rest
            .split_at_checked(METADATA_LEAVES.as_ref().0.len())
            .ok_or_else(wrong_getters)?;
        let [
            in_commit_timestamp,
            operation,
            operation_metrics,
            data_change,
            content_root_version,
            num_protocol_actions,
            num_metadata_actions,
            num_commit_info_actions,
            num_add_actions,
            num_remove_actions,
            num_add_paths,
            num_remove_paths,
            num_data_change_flags,
            num_data_change_files,
        ] = rest
        else {
            return Err(wrong_getters());
        };

        self.rows.reserve(row_count);
        for row in 0..row_count {
            let raw_version: i64 = versions.get(row, VERSION)?;
            let version = Version::try_from(raw_version).map_err(|_| {
                KernelError::CommitRange(format!(
                    "Commit summary result has a row for the invalid version {raw_version}"
                ))
            })?;
            let in_commit = |error| with_version_context(version, error);
            let summary_row = SummaryRow {
                protocol: visit_protocol_at(row, protocol).map_err(in_commit)?,
                metadata: visit_metadata_at(row, metadata).map_err(in_commit)?,
                in_commit_timestamp: in_commit_timestamp.get_opt(row, IN_COMMIT_TIMESTAMP)?,
                operation: operation.get_opt(row, OPERATION)?,
                operation_metrics: operation_metrics.get_opt(row, OPERATION_METRICS)?,
                data_change: data_change.get_opt(row, DATA_CHANGE)?,
                content_root_version: content_root_version.get_opt(row, CONTENT_ROOT_VERSION)?,
                num_protocol_actions: num_protocol_actions.get(row, NUM_PROTOCOL_ACTIONS)?,
                num_metadata_actions: num_metadata_actions.get(row, NUM_METADATA_ACTIONS)?,
                num_commit_info_actions: num_commit_info_actions
                    .get(row, NUM_COMMIT_INFO_ACTIONS)?,
                num_add_actions: num_add_actions.get(row, NUM_ADD_ACTIONS)?,
                num_remove_actions: num_remove_actions.get(row, NUM_REMOVE_ACTIONS)?,
                num_add_paths: num_add_paths.get(row, NUM_ADD_PATHS)?,
                num_remove_paths: num_remove_paths.get(row, NUM_REMOVE_PATHS)?,
                num_data_change_flags: num_data_change_flags.get(row, NUM_DATA_CHANGE_FLAGS)?,
                num_data_change_files: num_data_change_files.get(row, NUM_DATA_CHANGE_FILES)?,
            };
            require!(
                self.rows.insert(version, summary_row).is_none(),
                KernelError::CommitRange(format!(
                    "Commit summary result has more than one row for version {version}"
                ))
            );
        }
        Ok(())
    }
}

const VERSION: &str = "version";
const IN_COMMIT_TIMESTAMP: &str = "inCommitTimestamp";
const OPERATION: &str = "operation";
const OPERATION_METRICS: &str = "operationMetrics";
const LAST_MANIFEST_COMMIT: &str = "lastManifestCommit";
const CONTENT_ROOT_VERSION: &str = "contentRootVersion";
const NUM_PROTOCOL_ACTIONS: &str = "numProtocolActions";
const NUM_METADATA_ACTIONS: &str = "numMetadataActions";
const NUM_COMMIT_INFO_ACTIONS: &str = "numCommitInfoActions";
const NUM_ADD_ACTIONS: &str = "numAddActions";
const NUM_REMOVE_ACTIONS: &str = "numRemoveActions";
const NUM_ADD_PATHS: &str = "numAddPaths";
const NUM_REMOVE_PATHS: &str = "numRemovePaths";
const NUM_DATA_CHANGE_FLAGS: &str = "numDataChangeFlags";
const NUM_DATA_CHANGE_FILES: &str = "numDataChangeFiles";
const ADD_PATH: &str = "addPath";
const REMOVE_PATH: &str = "removePath";
const DATA_CHANGE: &str = "dataChange";
const FILE_DATA_CHANGE: &str = "fileDataChange";
const CHANGES_DATA_MARKER: &str = "changesDataMarker";

/// The actions and fields the summary plan reads from each commit file, tagged with the file's
/// version.
static SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (summary_commit_info_field()),
    nullable ADD_NAME: {
        nullable "path": STRING,
        nullable "dataChange": BOOLEAN,
    },
    nullable REMOVE_NAME: {
        nullable "path": STRING,
        nullable "dataChange": BOOLEAN,
    },
    not_null VERSION: LONG,
};

/// The scanned actions with the file-level facts in columns of their own, which the aggregate
/// counts.
static ACTION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null VERSION: LONG,
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (summary_commit_info_field()),
    nullable ADD_NAME: {
        nullable "path": STRING,
        nullable "dataChange": BOOLEAN,
    },
    nullable REMOVE_NAME: {
        nullable "path": STRING,
        nullable "dataChange": BOOLEAN,
    },
    nullable ADD_PATH: STRING,
    nullable REMOVE_PATH: STRING,
    // The `dataChange` of the row's add or remove action.
    nullable FILE_DATA_CHANGE: BOOLEAN,
    // True for a file action that changes data and null for every other row, never false, so
    // that counting the column counts the files that change data.
    nullable CHANGES_DATA_MARKER: BOOLEAN,
};

/// The output of the summary plan: one row per commit.
static SUMMARY_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null VERSION: LONG,
    (&PROTOCOL_FIELD),
    (&METADATA_FIELD),
    (summary_commit_info_field()),
    not_null NUM_PROTOCOL_ACTIONS: LONG,
    not_null NUM_METADATA_ACTIONS: LONG,
    not_null NUM_COMMIT_INFO_ACTIONS: LONG,
    not_null NUM_ADD_ACTIONS: LONG,
    not_null NUM_REMOVE_ACTIONS: LONG,
    not_null NUM_ADD_PATHS: LONG,
    not_null NUM_REMOVE_PATHS: LONG,
    not_null NUM_DATA_CHANGE_FLAGS: LONG,
    not_null NUM_DATA_CHANGE_FILES: LONG,
};

/// The `commitInfo` fields that a summary needs, which are fewer than those of
/// [`COMMIT_INFO_FIELD`](crate::actions::COMMIT_INFO_FIELD).
fn summary_commit_info_field() -> StructField {
    StructField::nullable(
        COMMIT_INFO_NAME,
        schema! {
            nullable IN_COMMIT_TIMESTAMP: LONG,
            nullable OPERATION: STRING,
            nullable OPERATION_METRICS: { STRING => nullable STRING },
            nullable DATA_CHANGE: BOOLEAN,
            nullable LAST_MANIFEST_COMMIT: {
                nullable CONTENT_ROOT_VERSION: LONG,
            },
        },
    )
}

/// Builds the plan that reads `files`, each tagged with its commit version, and aggregates their
/// actions to one row per version with schema [`SUMMARY_SCHEMA`].
fn summary_plan(files: Vec<ScanFile>) -> KernelResult<Plan> {
    // An action row holds either an add or a remove, so the present one decides.
    let file_data_change =
        Expression::coalesce([col!("add.dataChange"), col!("remove.dataChange")]);
    let changes_data = Predicate::from_expr(file_data_change.clone());
    let actions = Expression::struct_from([
        col!(VERSION),
        col!(PROTOCOL_NAME),
        col!(METADATA_NAME),
        col!(COMMIT_INFO_NAME),
        col!(ADD_NAME),
        col!(REMOVE_NAME),
        col!("add.path"),
        col!("remove.path"),
        file_data_change,
        Expression::case_when([(changes_data, lit(true))], null_lit(DataType::BOOLEAN)),
    ]);
    PlanBuilder::scan_json(files, &[VERSION], SCAN_SCHEMA.clone())?
        .project(actions, ACTION_SCHEMA.clone())?
        .aggregate_by([column_name!(VERSION)], |aggregate| {
            aggregate
                .first_non_null(column_name!(PROTOCOL_NAME))
                .first_non_null(column_name!(METADATA_NAME))
                .first_non_null(column_name!(COMMIT_INFO_NAME))
                .aggregate_as(
                    Agg::count(column_name!(PROTOCOL_NAME)),
                    NUM_PROTOCOL_ACTIONS,
                )
                .aggregate_as(
                    Agg::count(column_name!(METADATA_NAME)),
                    NUM_METADATA_ACTIONS,
                )
                .aggregate_as(
                    Agg::count(column_name!(COMMIT_INFO_NAME)),
                    NUM_COMMIT_INFO_ACTIONS,
                )
                .aggregate_as(Agg::count(column_name!(ADD_NAME)), NUM_ADD_ACTIONS)
                .aggregate_as(Agg::count(column_name!(REMOVE_NAME)), NUM_REMOVE_ACTIONS)
                // The actions that lack a path or `dataChange` are those that these do not count.
                .aggregate_as(Agg::count(column_name!(ADD_PATH)), NUM_ADD_PATHS)
                .aggregate_as(Agg::count(column_name!(REMOVE_PATH)), NUM_REMOVE_PATHS)
                .aggregate_as(
                    Agg::count(column_name!(FILE_DATA_CHANGE)),
                    NUM_DATA_CHANGE_FLAGS,
                )
                // The marker is never false, so this counts only the files that change data.
                .aggregate_as(
                    Agg::count(column_name!(CHANGES_DATA_MARKER)),
                    NUM_DATA_CHANGE_FILES,
                )
        })?
        .build()
}
