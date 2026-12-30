//! [`FileChange`]: the files that each commit of a [`CommitRange`] added and removed, listed by a
//! declarative plan whose rows belong to the connector. The `File changes` section of the
//! [`commit_range`](super) module docs describes how the plan and the commit summaries work
//! together.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use delta_kernel_derive::{IntoStructData, ToSchema, TryFromStructData};
use strum::{Display as StrumDisplay, EnumIter, EnumString, IntoEnumIterator as _};

use super::{CommitRange, file_data_change};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_NAME, REMOVE_NAME};
use crate::expressions::{Expression, Predicate, Scalar, col, column_name, lit, null_lit};
use crate::log_segment::version_tagged_scan_files;
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::Agg;
use crate::plans::{Plan, PlanBuilder};
use crate::scan::log_replay::{DATA_CHANGE_NAME, PATH_NAME};
use crate::schema::derive_macro_utils::ToDataType;
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, ToSchema};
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
    /// The plan reports the Delta protocol rules that the actions of a row break in its
    /// [`violation`](FileChange::violation), but does not fail on them: the connector must reject
    /// a plan with such a row. The plan checks only the rows themselves, so it relies on two
    /// preconditions:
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
    ///     // Run `plan` in the connector's query engine and reject it if any row's `violation`
    ///     // is not null.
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
            violation(),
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
/// If the commit holds more than one action of a kind for the path, the side of that kind is an
/// arbitrary one of them, and the row's [`violation`](Self::violation) reports the duplicate.
#[derive(Debug, Clone, PartialEq, ToSchema, TryFromStructData)]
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
    /// The first Delta protocol rule that the row's actions break, or `None` if they break none
    /// that the plan checks.
    pub violation: Option<FileChangeViolation>,
}

/// A Delta protocol rule that the actions of a [`FileChange`] break.
///
/// Within a row, the plan checks for duplicate actions first, because the side of a duplicated
/// action is an arbitrary one of them, and then for missing fields: the `add` side before the
/// `remove` side, and within a side in the order of [`RequiredField`].
///
/// In the plan, the `violation` column is a struct of strings: `kind`, `action`, and `field`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileChangeViolation {
    /// The commit holds more than one `action` for the path.
    DuplicateAction { action: FileActionKind },
    /// The `action` lacks `field`, which the Delta protocol requires.
    MissingField {
        action: FileActionKind,
        field: RequiredField,
    },
}

/// A kind of file action in a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumIter, EnumString, StrumDisplay)]
#[strum(serialize_all = "camelCase")]
pub enum FileActionKind {
    /// An `add` action.
    Add,
    /// A `remove` action.
    Remove,
}

impl FileActionKind {
    /// The plan's column of this action, and the column that counts its actions per row.
    fn columns(self) -> (&'static str, &'static str) {
        match self {
            Self::Add => (ADD_NAME, NUM_ADD_ACTIONS),
            Self::Remove => (REMOVE_NAME, NUM_REMOVE_ACTIONS),
        }
    }
}

/// A field that the Delta protocol requires of an action, by its path within the action.
///
/// Kernel requires `size` and `partitionValues` only of an `add` action, though a `remove` action
/// with `extendedFileMetadata` records them too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumIter, EnumString, StrumDisplay)]
pub enum RequiredField {
    /// The `size` of an `add` action.
    #[strum(serialize = "size")]
    Size,
    /// The `partitionValues` of an `add` action. The connector checks that the map holds a value
    /// for each partition column.
    #[strum(serialize = "partitionValues")]
    PartitionValues,
    /// The `storageType` of the deletion vector.
    #[strum(serialize = "deletionVector.storageType")]
    DeletionVectorStorageType,
    /// The `pathOrInlineDv` of the deletion vector.
    #[strum(serialize = "deletionVector.pathOrInlineDv")]
    DeletionVectorPathOrInlineDv,
    /// The `sizeInBytes` of the deletion vector.
    #[strum(serialize = "deletionVector.sizeInBytes")]
    DeletionVectorSizeInBytes,
    /// The `cardinality` of the deletion vector.
    #[strum(serialize = "deletionVector.cardinality")]
    DeletionVectorCardinality,
}

impl RequiredField {
    /// Whether the protocol requires this field of `action`.
    fn is_required_of(self, action: FileActionKind) -> bool {
        action == FileActionKind::Add || !matches!(self, Self::Size | Self::PartitionValues)
    }
}

impl FileChangeViolation {
    /// Every violation that the plan checks, in the order that it checks them.
    fn all() -> impl Iterator<Item = Self> {
        let duplicates = FileActionKind::iter().map(|action| Self::DuplicateAction { action });
        let missing = FileActionKind::iter().flat_map(|action| {
            RequiredField::iter()
                .filter(move |field| field.is_required_of(action))
                .map(move |field| Self::MissingField { action, field })
        });
        duplicates.chain(missing)
    }

    /// Whether a row of the aggregated actions breaks this rule.
    fn predicate(self) -> Predicate {
        match self {
            Self::DuplicateAction { action } => {
                let (_, count) = action.columns();
                Expression::column([count]).gt(lit(1i64))
            }
            Self::MissingField { action, field } => {
                // The struct that holds the field is present, but the field is not.
                let (action, _) = action.columns();
                let field = field.to_string();
                let path = Vec::from_iter([action].into_iter().chain(field.split('.')));
                Predicate::and(
                    Expression::column(path[..path.len() - 1].iter().copied()).is_not_null(),
                    Expression::column(path).is_null(),
                )
            }
        }
    }

    /// The plan's encoding of this violation.
    fn to_row(self) -> ViolationRow {
        let (kind, action, field) = match self {
            Self::DuplicateAction { action } => (DUPLICATE_ACTION, action, None),
            Self::MissingField { action, field } => (MISSING_FIELD, action, Some(field)),
        };
        ViolationRow {
            kind: kind.to_string(),
            action: action.to_string(),
            field: field.map(|field| field.to_string()),
        }
    }
}

impl TryFrom<ViolationRow> for FileChangeViolation {
    type Error = KernelError;

    fn try_from(row: ViolationRow) -> KernelResult<Self> {
        let malformed =
            || KernelError::internal_error(format!("Malformed file change violation {row:?}"));
        let action = row.action.parse().map_err(|_| malformed())?;
        let field = row.field.as_deref().map(str::parse::<RequiredField>);
        match (row.kind.as_str(), field) {
            (DUPLICATE_ACTION, None) => Ok(Self::DuplicateAction { action }),
            (MISSING_FIELD, Some(Ok(field))) if field.is_required_of(action) => {
                Ok(Self::MissingField { action, field })
            }
            _ => Err(malformed()),
        }
    }
}

impl ToDataType for FileChangeViolation {
    fn to_data_type() -> DataType {
        ViolationRow::to_data_type()
    }
}

impl TryFrom<Scalar> for FileChangeViolation {
    type Error = KernelError;

    fn try_from(scalar: Scalar) -> KernelResult<Self> {
        ViolationRow::try_from(scalar)?.try_into()
    }
}

/// The plan's encoding of a [`FileChangeViolation`].
#[derive(Debug, ToSchema, IntoStructData, TryFromStructData)]
struct ViolationRow {
    kind: String,
    action: String,
    field: Option<String>,
}

/// The `kind` of a [`ViolationRow`] for each variant of [`FileChangeViolation`].
const DUPLICATE_ACTION: &str = "duplicateAction";
const MISSING_FIELD: &str = "missingField";

/// The fields of one `add` or `remove` action of a [`FileChange`], as the commit records them.
///
/// Every field is `None` if the action does not record it. The row's [`FileChange::violation`]
/// reports an action that lacks one of its [`RequiredField`]s, but the plan does not check the
/// values of the fields. A deletion vector that lacks a required field stays present, so a
/// connector cannot mistake it for a file without one. Decoding the row into this type fails on
/// such a deletion vector and on one that [`DeletionVectorDescriptor::try_new`] rejects.
#[derive(Debug, Clone, PartialEq)]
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

impl ToSchema for FileChangeSide {
    fn schema_ref() -> &'static SchemaRef {
        FileChangeSideRow::schema_ref()
    }

    fn leaf_columns() -> &'static ColumnNamesAndTypes {
        FileChangeSideRow::leaf_columns()
    }
}

impl TryFrom<FileChangeSideRow> for FileChangeSide {
    type Error = KernelError;

    fn try_from(row: FileChangeSideRow) -> KernelResult<Self> {
        Ok(Self {
            size: row.size,
            partition_values: row.partition_values,
            deletion_vector: row.deletion_vector.map(TryInto::try_into).transpose()?,
            base_row_id: row.base_row_id,
            default_row_commit_version: row.default_row_commit_version,
        })
    }
}

impl TryFrom<Scalar> for FileChangeSide {
    type Error = KernelError;

    fn try_from(scalar: Scalar) -> KernelResult<Self> {
        FileChangeSideRow::try_from(scalar)?.try_into()
    }
}

/// The plan's encoding of a [`FileChangeSide`], whose deletion vector fields are all optional.
#[derive(ToSchema, TryFromStructData)]
struct FileChangeSideRow {
    size: Option<i64>,
    partition_values: Option<HashMap<String, Option<String>>>,
    deletion_vector: Option<DeletionVectorRow>,
    base_row_id: Option<i64>,
    default_row_commit_version: Option<i64>,
}

/// The fields of a deletion vector as an action records it.
#[derive(ToSchema, TryFromStructData)]
struct DeletionVectorRow {
    storage_type: Option<String>,
    path_or_inline_dv: Option<String>,
    offset: Option<i32>,
    size_in_bytes: Option<i32>,
    cardinality: Option<i64>,
}

impl TryFrom<DeletionVectorRow> for DeletionVectorDescriptor {
    type Error = KernelError;

    fn try_from(row: DeletionVectorRow) -> KernelResult<Self> {
        fn required<T>(value: Option<T>, field: RequiredField) -> KernelResult<T> {
            value.ok_or_else(|| KernelError::invalid_protocol(format!("The action lacks {field}")))
        }
        Self::try_new(
            required(row.storage_type, RequiredField::DeletionVectorStorageType)?.parse()?,
            required(
                row.path_or_inline_dv,
                RequiredField::DeletionVectorPathOrInlineDv,
            )?,
            row.offset,
            required(row.size_in_bytes, RequiredField::DeletionVectorSizeInBytes)?,
            required(row.cardinality, RequiredField::DeletionVectorCardinality)?,
        )
    }
}

const NUM_ADD_ACTIONS: &str = "numAddActions";
const NUM_REMOVE_ACTIONS: &str = "numRemoveActions";

/// The [`FileChange::violation`] of a row of the aggregated actions.
fn violation() -> Expression {
    let branches = FileChangeViolation::all()
        .map(|violation| (violation.predicate(), lit(violation.to_row())));
    Expression::case_when(branches, null_lit(FileChangeViolation::to_data_type()))
}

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
