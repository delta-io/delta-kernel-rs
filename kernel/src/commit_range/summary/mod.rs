//! [`CommitSummary`]: what each commit of a [`CommitRange`] did, read through a declarative plan.
//! The `Commit summaries` section of the [`commit_range`](super) module docs describes the flow
//! and which checks are Kernel's.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use delta_kernel_derive::{ToSchema, TryFromStructData};
use itertools::Itertools as _;
use url::Url;

use super::actions::{ensure_commit_readable, resolve_commit_timestamp};
use super::schema_changes::{SchemaChange, diff_schemas};
use super::{CommitOrdering, CommitRange, add_version_context, with_version_context};
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, METADATA_NAME, Metadata, MetadataRaw, PROTOCOL_FIELD,
    PROTOCOL_NAME, Protocol, REMOVE_NAME,
};
use crate::expressions::{
    Expression, Predicate, Scalar, StructData, TryFromStructRows, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, ScanFile};
use crate::plans::{Plan, PlanBuilder, PlanExecutorExt as _};
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema as _, lazy_schema_ref};
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, Result, Snapshot, Version};

#[cfg(test)]
mod tests;

impl CommitRange {
    /// Returns one summary per commit of this range, in the range's [`CommitOrdering`].
    ///
    /// Kernel reads the commits through a declarative plan, which the plan executor of `engine`
    /// runs, and reads no commit itself. `before_start` is the state of the table at the version
    /// before this range's start version, which is the range's lowest version whatever its
    /// ordering. The commits of the range apply to that state. Pass `None` for a range that
    /// starts at version 0: the table's first commit has no version before it.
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
    /// Returns [`KernelError::CommitRange`] if the range was built with commit range validation
    /// disabled, if `before_start` is missing for a range that starts above version 0 or given
    /// for one that starts at version 0, or if it belongs to a different table or to another
    /// version than the one before the start version. Returns an error if `engine` provides no
    /// plan executor, if a commit of the range is invalid according to the Delta protocol as
    /// far as the plan reads the commit, if Kernel does not support reading the table before the
    /// range or as of a commit, or if the plan's result does not hold exactly one row for every
    /// commit of the range.
    pub fn commit_summaries(
        &self,
        engine: &dyn Engine,
        before_start: Option<&TableState>,
    ) -> Result<Vec<CommitSummary>> {
        self.require_commit_actions_supported("Summarizing commits")?;
        self.ensure_state_before_start(before_start)?;
        let rows = engine
            .require_plan_executor()?
            .execute_plan_into(self.summary_plan()?)?;
        self.summarize_rows(rows, before_start)
    }

    /// Builds the plan that reads the commit files of this range, each tagged with its version,
    /// and aggregates their actions to one row per version with the schema of
    /// [`SummaryPlanRow`].
    fn summary_plan(&self) -> KernelResult<Plan> {
        let files: Vec<_> = self
            .commit_files
            .iter()
            .map(|commit| {
                Ok(ScanFile {
                    meta: commit.location.clone(),
                    file_constants: vec![Scalar::Long(commit.version_as_i64()?)],
                })
            })
            .collect::<KernelResult<_>>()?;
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
                    // The actions that lack a path or `dataChange` are those that these do not
                    // count.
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

    /// Returns the summaries of this range's commits, in the range's ordering, from the `rows`
    /// of its [`summary_plan`](Self::summary_plan). The commits apply to `before_start`.
    fn summarize_rows(
        &self,
        SummaryRows(mut rows): SummaryRows,
        before_start: Option<&TableState>,
    ) -> Result<Vec<CommitSummary>> {
        let mut state = before_start.cloned();
        let mut summaries = Vec::with_capacity(self.commit_files.len());
        for commit in self.commit_files.iter().sorted_by_key(|c| c.version) {
            let version = commit.version;
            // Every action of a commit contributes to its row, so only a commit file without
            // any action has none. Such a file is not a valid commit.
            let row = rows.remove(&version).ok_or_else(|| {
                KernelError::CommitRange(format!(
                    "Commit summary result has no row for version {version}"
                ))
            })?;
            let last_modified = commit.location.last_modified;
            let summary = summarize_commit(
                state.as_ref(),
                &self.table_root,
                version,
                last_modified,
                row,
            )
            .map_err(|error| add_version_context(version, error))?;
            state = Some(summary.table_state.clone());
            summaries.push(summary);
        }
        if let Some(version) = rows.keys().min() {
            return Err(KernelError::CommitRange(format!(
                "Commit summary result has a row for version {version}, which is not a commit \
                 of the range"
            ))
            .into());
        }
        if self.commit_ordering == CommitOrdering::DescendingOrder {
            summaries.reverse();
        }
        Ok(summaries)
    }

    /// Checks that `before_start` is the state of this range's table at the version before the
    /// range's start version, or `None` for a range that starts at version 0.
    fn ensure_state_before_start(&self, before_start: Option<&TableState>) -> Result<()> {
        match (before_start, self.start_version.checked_sub(1)) {
            (Some(state), Some(version_before_start)) => self.ensure_table_at(
                &state.table_config,
                state.version,
                "table state",
                version_before_start,
                "the version before start_version",
            ),
            (None, None) => Ok(()), // Version 0 has no version before it.
            (Some(_), None) => Err(KernelError::CommitRange(
                "a commit range that starts at version 0 has no version before it; summarize \
                 it without a table state"
                    .to_string(),
            )
            .into()),
            (None, Some(version_before_start)) => Err(KernelError::CommitRange(format!(
                "a commit range that starts at version {} needs the table state at version \
                 {version_before_start}",
                self.start_version
            ))
            .into()),
        }
    }
}

impl Snapshot {
    /// The state of this snapshot's table as of the snapshot's version, which
    /// [`CommitRange::commit_summaries`] takes as the state before a range.
    pub fn table_state(&self) -> TableState {
        TableState {
            version: self.version(),
            table_config: Arc::new(self.table_configuration().clone()),
        }
    }
}

/// The state of a table as of one version, as far as Kernel needs it to interpret the commits
/// that follow.
///
/// A connector gets one from [`Snapshot::table_state`], or from
/// [`CommitSummary::table_state`] as the state after a commit, and passes it to
/// [`CommitRange::commit_summaries`] as the state before a range. A connector that summarizes
/// consecutive ranges this way needs a snapshot only for the first of them:
///
/// ```no_run
/// # use delta_kernel::commit_range::CommitRange;
/// # use delta_kernel::{Engine, Snapshot};
/// # fn summarize(engine: &dyn Engine) -> delta_kernel::Result<()> {
/// let snapshot = Snapshot::builder_for("file:///data/T").at_version(10).build(engine)?;
/// let mut state = snapshot.table_state();
/// for (start, end) in [(11, 20), (21, 30)] {
///     let range = CommitRange::builder_for("file:///data/T", start)
///         .with_end_version(end)
///         .build(engine)?;
///     let summaries = range.commit_summaries(engine, Some(&state))?;
///     for commit in &summaries {
///         println!("v={} changed data: {:?}", commit.version(), commit.has_data_change());
///     }
///     // The ranges are ascending, so the last summary is that of the range's end version.
///     if let Some(last) = summaries.last() {
///         state = last.table_state().clone();
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct TableState {
    version: Version,
    /// The table's protocol and metadata, shared with the other versions that they apply to.
    /// The configuration carries the version that set it last, not `version`.
    table_config: Arc<TableConfiguration>,
}

impl TableState {
    /// The version of the table that this is the state of.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The logical schema of the table.
    pub fn schema(&self) -> &SchemaRef {
        self.table_config.logical_schema_ref()
    }

    /// The logical names of the table's partition columns.
    pub fn partition_columns(&self) -> &[String] {
        self.table_config.metadata().partition_columns()
    }

    /// Whether row tracking is enabled on the table.
    pub fn is_row_tracking_enabled(&self) -> bool {
        self.table_config
            .is_feature_enabled(&TableFeature::RowTracking)
    }
}

/// What one commit of a [`CommitRange`] did to its table, independent of how the table's log
/// records it.
///
/// A value that the commit does not record, or that Kernel cannot derive, is `None`. `None` never
/// means zero or false: a connector that needs a value it did not get must assume the least
/// convenient one.
///
/// Every commit reports what it changed relative to the table before it. For the table's first
/// commit, version 0, that is an empty table: the commit reports its whole schema and its
/// partition columns as changes.
#[derive(Debug, Clone)]
pub struct CommitSummary {
    table_state: TableState,
    timestamp: i64,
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
        self.table_state.version
    }

    /// The timestamp of the commit in milliseconds since the Unix epoch, as resolved by
    /// [`CommitAction::timestamp`](super::CommitAction::timestamp).
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// The state of the table as of this commit: its schema, its partition columns, and whether
    /// row tracking is enabled. It is also the state before the commit that follows.
    pub fn table_state(&self) -> &TableState {
        &self.table_state
    }

    /// Whether this commit changed the table's partition columns: their names or their order.
    /// Data files written before such a commit are laid out by other columns than
    /// [`TableState::partition_columns`] names.
    ///
    /// The table's first commit, version 0, reports a change if the table is partitioned.
    pub fn partition_columns_changed(&self) -> bool {
        self.partition_columns_changed
    }

    /// The changes this commit made to the table's schema, which is empty if the commit left
    /// the schema unchanged. See [`SchemaChange`] for how columns are matched and for the
    /// commits that report every column as dropped and added.
    ///
    /// The table's first commit, version 0, reports every top-level column of its schema as a
    /// [`SchemaChange::AddColumn`].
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
    /// tree, which Kernel does not read for a summary.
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

/// Returns the summary of the commit that `row` describes. `before` is the state of the table
/// before the commit, or `None` if the commit is the first of the table at `table_root`.
fn summarize_commit(
    before: Option<&TableState>,
    table_root: &Url,
    version: Version,
    last_modified: i64,
    row: SummaryPlanRow,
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
            row.meta_data.is_some(),
        ),
        // A commit with more than one commitInfo has no single timestamp and operation.
        (
            COMMIT_INFO_NAME,
            row.num_commit_info_actions,
            row.commit_info.is_some(),
        ),
    ] {
        require!(
            count <= 1,
            KernelError::InvalidProtocol(format!(
                "found {count} {action} actions, but a commit may hold at most one"
            ))
            .into()
        );
        // An action that the plan counted but did not return would be ignored.
        require!(
            (count == 1) == is_read,
            KernelError::CommitRange(format!(
                "Commit summary result counts {count} {action} actions, which does not match \
                 the action that it holds"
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

    let before = before.map(|state| &state.table_config);
    let metadata = row.meta_data.map(Metadata::from);
    let (table_config, schema_changes, partition_columns_changed) = match before {
        // The commit left the protocol and the metadata as they were.
        Some(before) if row.protocol.is_none() && metadata.is_none() => {
            (Arc::clone(before), Vec::new(), false)
        }
        Some(before) => {
            let after = TableConfiguration::try_new_from(before, metadata, row.protocol, version)?;
            ensure_commit_readable(Some(&after), None)?;
            let schema_changes = diff_schemas(
                before.logical_schema_ref(),
                before.column_mapping_mode(),
                after.logical_schema_ref(),
                after.column_mapping_mode(),
            )?;
            let partition_columns_changed =
                after.metadata().partition_columns() != before.metadata().partition_columns();
            (Arc::new(after), schema_changes, partition_columns_changed)
        }
        // The first commit of a table creates it, so it adds every column of its schema.
        None => {
            let (Some(metadata), Some(protocol)) = (metadata, row.protocol) else {
                return Err(KernelError::InvalidProtocol(
                    "the first commit of a table must hold a protocol and a metaData action"
                        .to_string(),
                )
                .into());
            };
            let after =
                TableConfiguration::try_new(metadata, protocol, table_root.clone(), version)?;
            ensure_commit_readable(Some(&after), None)?;
            let schema_changes = diff_schemas(
                &StructType::new_unchecked([]),
                after.column_mapping_mode(),
                after.logical_schema_ref(),
                after.column_mapping_mode(),
            )?;
            let partition_columns_changed = !after.metadata().partition_columns().is_empty();
            (Arc::new(after), schema_changes, partition_columns_changed)
        }
    };

    let commit_info = row.commit_info.unwrap_or_default();
    let timestamp = resolve_commit_timestamp(
        version,
        last_modified,
        Some(table_config.as_ref()),
        commit_info.in_commit_timestamp,
    )?;
    // A manifest commit whose content root is at its own version records its file changes
    // only in the adaptive metadata tree. TODO(#2866): count them from the tree.
    let content_root_version = commit_info
        .last_manifest_commit
        .and_then(|manifest_commit| manifest_commit.content_root_version);
    let files_in_commit =
        content_root_version.is_none_or(|root| Version::try_from(root) != Ok(version));
    // On a table with adaptive metadata, the commit records whether it changes data, and
    // that takes precedence over its files. The protocol alone tells whether the table has
    // adaptive metadata.
    let has_adaptive_metadata = table_config
        .protocol()
        .has_table_feature(&TableFeature::AdaptiveMetadataPreview);
    let has_data_change = if has_adaptive_metadata {
        commit_info.data_change
    } else {
        files_in_commit.then_some(row.num_data_change_files > 0)
    };
    Ok(CommitSummary {
        table_state: TableState {
            version,
            table_config,
        },
        timestamp,
        schema_changes,
        partition_columns_changed,
        has_data_change,
        num_added_files: files_in_commit.then_some(row.num_add_actions),
        num_removed_files: files_in_commit.then_some(row.num_remove_actions),
        operation: commit_info.operation,
        operation_metrics: commit_info.operation_metrics,
    })
}

/// One row of the summary plan: what the commit file of one version contains. Its schema is the
/// output schema of the plan, and decoding it validates the commit's protocol.
#[derive(Debug, Default, ToSchema, TryFromStructData)]
struct SummaryPlanRow {
    version: i64,
    protocol: Option<Protocol>,
    /// A `metaData` action without `format.options` or `configuration` is read with empty ones.
    meta_data: Option<MetadataRaw>,
    commit_info: Option<SummaryCommitInfo>,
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

/// The `commitInfo` fields that a summary needs, which are fewer than those of
/// [`CommitInfo`](crate::actions::CommitInfo).
#[derive(Debug, Default, ToSchema, TryFromStructData)]
struct SummaryCommitInfo {
    in_commit_timestamp: Option<i64>,
    operation: Option<String>,
    /// A metric recorded as null is dropped.
    #[allow_null_container_values]
    operation_metrics: Option<HashMap<String, String>>,
    /// Whether the commit changes data according to its `commitInfo`.
    data_change: Option<bool>,
    last_manifest_commit: Option<SummaryManifestCommit>,
}

/// The manifest commit that a `commitInfo` points at.
#[derive(Debug, Default, ToSchema, TryFromStructData)]
struct SummaryManifestCommit {
    content_root_version: Option<i64>,
}

/// The rows of the summary plan by their commit versions.
struct SummaryRows(HashMap<Version, SummaryPlanRow>);

impl TryFromStructRows for SummaryRows {
    type Row = SummaryPlanRow;
    type State = HashMap<Version, SummaryPlanRow>;

    fn new_state() -> Self::State {
        HashMap::new()
    }

    fn push(rows: &mut Self::State, row: StructData) -> KernelResult<()> {
        // The version is the first field of `SummaryPlanRow`. It is read before the row is
        // decoded, so that a decoding error names its commit.
        let version = match row.values().first() {
            Some(&Scalar::Long(version)) => Version::try_from(version).ok(),
            _ => None,
        };
        let row = SummaryPlanRow::try_from(row).map_err(|error| match version {
            Some(version) => with_version_context(version, error),
            None => error,
        })?;
        let version = version.ok_or_else(|| {
            KernelError::CommitRange(format!(
                "Commit summary result has a row for the invalid version {}",
                row.version
            ))
        })?;
        require!(
            rows.insert(version, row).is_none(),
            KernelError::CommitRange(format!(
                "Commit summary result has more than one row for version {version}"
            ))
        );
        Ok(())
    }

    fn finish(rows: Self::State) -> KernelResult<Self> {
        Ok(Self(rows))
    }
}

const VERSION: &str = "version";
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
const FILE_DATA_CHANGE: &str = "fileDataChange";
const CHANGES_DATA_MARKER: &str = "changesDataMarker";

/// The actions and fields the summary plan reads from each commit file, tagged with the file's
/// version.
static SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    (&PROTOCOL_FIELD),
    (summary_metadata_field()),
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
    (summary_metadata_field()),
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

/// The `metaData` field of the summary plan, with the schema of [`MetadataRaw`].
fn summary_metadata_field() -> StructField {
    StructField::nullable(METADATA_NAME, MetadataRaw::to_schema())
}

/// The `commitInfo` field of the summary plan, with the fields of [`SummaryCommitInfo`].
fn summary_commit_info_field() -> StructField {
    StructField::nullable(COMMIT_INFO_NAME, SummaryCommitInfo::to_schema())
}
