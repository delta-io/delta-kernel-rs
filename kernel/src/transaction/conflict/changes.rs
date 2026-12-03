//! The changes of the winning commits, for the engine's own conflict checks.

use std::collections::HashMap;
use std::slice;
use std::sync::{Arc, LazyLock};

use delta_kernel_derive::internal_api;
use itertools::Itertools as _;
use url::Url;

use crate::actions::visitors::SelectionVectorVisitor;
use crate::actions::{
    ADD_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, METADATA_NAME, PROTOCOL_NAME, REMOVE_NAME,
    SET_TRANSACTION_NAME,
};
use crate::committer::{WinningCommit, WinningCommits};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{Scalar, col};
use crate::scan::transform_spec::parse_partition_value_raw;
use crate::schema::{
    ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, StructField, lazy_schema_ref,
};
use crate::transaction::{ConflictedTransaction, ExecutionMode, UpdateTable};
use crate::utils::require;
use crate::{
    Engine, KernelError, KernelResult, KernelResultIterator, PredicateEvaluator, PredicateRef,
    Version,
};

/// The changes of one winning commit, read from its commit file. Returned by
/// [`ConflictedTransaction::winner_changes`].
#[internal_api]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WinnerChanges {
    /// The commit version.
    pub version: Version,
    /// The `commitInfo.operation`, such as `WRITE`. `None` if the commit has no `commitInfo` or
    /// no operation.
    pub operation: Option<String>,
    /// The `commitInfo.isBlindAppend` flag. `false` if the commit has no `commitInfo` or no flag.
    pub is_blind_append: bool,
    /// Whether the commit has a `protocol` action, which replaces the table's protocol. The new
    /// protocol can equal the old one.
    pub changes_protocol: bool,
    /// Whether the commit has a `metaData` action, which replaces the table's schema, partition
    /// columns and properties. The new metadata can equal the old one.
    pub changes_metadata: bool,
    /// The application IDs of the commit's `txn` actions, in file order.
    pub app_ids: Vec<String>,
    /// The commit's `domainMetadata` actions, in file order.
    pub domains: Vec<DomainChange>,
    /// The commit's `add` and `remove` actions, in file order.
    pub files: Vec<FileChange>,
}

/// A `domainMetadata` action of a winning commit.
#[internal_api]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DomainChange {
    /// The domain name.
    pub domain: String,
    /// `true` if the action removes the domain.
    pub removed: bool,
}

/// An `add` or `remove` action of a winning commit.
///
/// A deletion-vector update shows as a remove and an add of the same path. Kernel maps the
/// action's physical partition column names with the read snapshot's schema. The partition values
/// are unknown for a `remove` without `partitionValues`, and for every file of a winner at or after
/// the first winner in the range with a `metaData` or `protocol` action.
#[internal_api]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FileChange {
    /// Whether the action adds the file to the table or removes it.
    pub kind: FileChangeKind,
    /// The action's `dataChange` flag. `false` means that the action rearranges data without a
    /// logical change, as a compaction does. An engine must not skip a `remove` with `false`. The
    /// file is still removed.
    pub data_change: bool,
    /// The file that the action adds or removes.
    pub file: FileEntry,
}

/// The kind of a [`FileChange`]. An engine must treat a kind that it doesn't know as a conflict.
#[internal_api]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileChangeKind {
    /// An `add` action.
    Add,
    /// A `remove` action.
    Remove,
}

/// A data file of the table.
///
/// It doesn't carry the file's size, record count, statistics, deletion vector or row-tracking
/// fields.
#[internal_api]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FileEntry {
    /// The absolute URL of the file: the action's URI-encoded `path`, resolved against the table
    /// root. Compare paths as `Url` values, not as strings. A scan's relative path is resolved
    /// against the table root before the comparison.
    pub path: Url,
    /// The partition values, by logical partition column name, typed with the column's type. A
    /// null value, or a column without a value, is [`Scalar::Null`]. `None` means that the values
    /// are unknown, and an engine must treat the file as one that may match its read.
    pub partition_values: Option<HashMap<String, Scalar>>,
}

impl<MODE: ExecutionMode> ConflictedTransaction<UpdateTable, MODE> {
    /// Returns the changes of each winning commit, in version order.
    ///
    /// `winners` must come from [`Self::get_winning_commits`]. Each item reads one winner's commit
    /// file with the engine's JSON handler, so an engine can stop at the first conflict without
    /// reading later winners. The iterator ends after the first error. The engine must treat the
    /// error as a failure, not as an empty winner. A read error is returned unchanged.
    ///
    /// # Errors
    ///
    /// An item fails for a winner with more than one `commitInfo` action, because its operation
    /// and blind-append flag are ambiguous. It also fails for a partition value that doesn't parse.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn winner_changes<'a>(
        &self,
        engine: &'a dyn Engine,
        winners: &'a WinningCommits,
    ) -> KernelResult<impl KernelResultIterator<WinnerChanges> + use<'a, MODE>> {
        let snapshot = self.transaction.state.read_snapshot()?;
        let table_config = snapshot.table_configuration();
        winners.validate_for_conflict(table_config.table_root(), self.conflict_version)?;
        let mut reader = WinnerReader {
            engine,
            table_root: winners.table_root(),
            is_commit_info: engine
                .evaluation_handler()
                .new_predicate_evaluator(CHANGES_SCHEMA.clone(), IS_COMMIT_INFO.clone())?,
            partition_columns: (table_config.physical_partition_fields())
                .map(|(field, physical_name)| (field.clone(), physical_name.to_string()))
                .collect(),
            partitions_known: true,
        };
        // Stop at the first error: a winner that fails to read may hold a `metaData` or `protocol`
        // action.
        Ok(winners
            .iter()
            .map(move |winner| reader.read(winner))
            .take_while_inclusive(Result::is_ok))
    }
}

impl WinnerChanges {
    pub(super) fn new(version: Version) -> Self {
        Self {
            version,
            operation: None,
            is_blind_append: false,
            changes_protocol: false,
            changes_metadata: false,
            app_ids: Vec::new(),
            domains: Vec::new(),
            files: Vec::new(),
        }
    }
}

/// The action fields that [`ChangesVisitor`] reads. The protocol requires the `metaData` and
/// `protocol` fields, so a non-null value marks the action.
static CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable ADD_NAME: {
        not_null "path": STRING,
        not_null "partitionValues": { STRING => nullable STRING },
        not_null "dataChange": BOOLEAN,
    },
    nullable REMOVE_NAME: {
        not_null "path": STRING,
        nullable "partitionValues": { STRING => nullable STRING },
        not_null "dataChange": BOOLEAN,
    },
    nullable METADATA_NAME: { not_null "id": STRING },
    nullable PROTOCOL_NAME: { not_null "minReaderVersion": INTEGER },
    nullable SET_TRANSACTION_NAME: { not_null "appId": STRING },
    nullable DOMAIN_METADATA_NAME: {
        not_null "domain": STRING,
        not_null "removed": BOOLEAN,
    },
    nullable COMMIT_INFO_NAME: {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
    },
};

/// Every `commitInfo` field is optional, so only the struct itself marks the action.
static IS_COMMIT_INFO: LazyLock<PredicateRef> =
    LazyLock::new(|| Arc::new(col!(COMMIT_INFO_NAME).is_not_null()));

/// Reads one winner per call. Call it in version order, because `partitions_known` carries over.
struct WinnerReader<'a> {
    engine: &'a dyn Engine,
    table_root: &'a Url,
    is_commit_info: Arc<dyn PredicateEvaluator>,
    /// Each partition column of the read snapshot, with its physical name.
    partition_columns: Vec<(StructField, String)>,
    /// `false` from the first winner with a `metaData` action, which may change the partitioning,
    /// or a `protocol` action, which may change the physical column names.
    partitions_known: bool,
}

impl WinnerReader<'_> {
    fn read(&mut self, winner: &WinningCommit) -> KernelResult<WinnerChanges> {
        let mut visitor = ChangesVisitor {
            table_root: self.table_root,
            changes: WinnerChanges::new(winner.version),
            raw_partition_values: Vec::new(),
        };
        let mut commit_info_rows = SelectionVectorVisitor::default();
        let files = slice::from_ref(winner.log_path.file_meta());
        let json = self.engine.json_handler();
        for actions in json.read_json_files(files, CHANGES_SCHEMA.clone(), None)? {
            let actions = actions?;
            visitor.visit_rows_of(actions.as_ref())?;
            let is_commit_info = self.is_commit_info.evaluate(actions.as_ref())?;
            commit_info_rows.visit_rows_of(is_commit_info.as_ref())?;
        }
        let commit_info_count = commit_info_rows
            .selection_vector
            .iter()
            .filter(|row| **row)
            .count();
        require!(
            commit_info_count <= 1,
            KernelError::unsupported(format!(
                "The winning commit at version {} has more than one commitInfo action",
                winner.version
            ))
        );
        let mut changes = visitor.changes;
        self.partitions_known &= !changes.changes_metadata && !changes.changes_protocol;
        if self.partitions_known {
            for (change, raw) in changes.files.iter_mut().zip(visitor.raw_partition_values) {
                change.file.partition_values = raw.map(|raw| self.parse(&raw)).transpose()?;
            }
        }
        Ok(changes)
    }

    /// Parses raw partition values, keyed by physical name, into values keyed by logical name.
    fn parse(&self, raw: &HashMap<String, String>) -> KernelResult<HashMap<String, Scalar>> {
        self.partition_columns
            .iter()
            .map(|(field, physical_name)| {
                let value = parse_partition_value_raw(raw.get(physical_name), field.data_type())?;
                Ok((field.name().clone(), value))
            })
            .collect()
    }
}

/// Collects the changes of one commit file.
struct ChangesVisitor<'a> {
    table_root: &'a Url,
    changes: WinnerChanges,
    /// The raw `partitionValues` of each entry of `changes.files`, in the same order. Kernel
    /// parses them after the whole file, because a `metaData` action can follow the file actions.
    raw_partition_values: Vec<Option<HashMap<String, String>>>,
}

impl ChangesVisitor<'_> {
    /// Pushes the `add` or `remove` action of `row`, if the row has one. `getters` are the action's
    /// getters in schema order.
    fn push_file_change<'a>(
        &mut self,
        row: usize,
        kind: FileChangeKind,
        [path_name, values_name, data_change_name]: [&str; 3],
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let Some(path) = getters[0].get_str(row, path_name)? else {
            return Ok(());
        };
        let raw_partition_values = getters[1].get_opt(row, values_name)?;
        self.changes.files.push(FileChange {
            kind,
            data_change: getters[2].get(row, data_change_name)?,
            file: FileEntry {
                path: self.table_root.join(path)?,
                partition_values: None,
            },
        });
        self.raw_partition_values.push(raw_partition_values);
        Ok(())
    }
}

impl RowVisitor for ChangesVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| CHANGES_SCHEMA.leaves(None));
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        require!(
            getters.len() == 13,
            KernelError::internal_error(format!(
                "Wrong number of ChangesVisitor getters: {}",
                getters.len()
            ))
        );
        let add_names = ["add.path", "add.partitionValues", "add.dataChange"];
        let remove_names = ["remove.path", "remove.partitionValues", "remove.dataChange"];
        for row in 0..row_count {
            self.push_file_change(row, FileChangeKind::Add, add_names, &getters[0..3])?;
            self.push_file_change(row, FileChangeKind::Remove, remove_names, &getters[3..6])?;
            let changes = &mut self.changes;
            changes.changes_metadata |= getters[6].get_str(row, "metaData.id")?.is_some();
            changes.changes_protocol |= getters[7]
                .get_int(row, "protocol.minReaderVersion")?
                .is_some();
            changes
                .app_ids
                .extend(getters[8].get_opt(row, "txn.appId")?);
            if let Some(domain) = getters[9].get_opt(row, "domainMetadata.domain")? {
                let removed = getters[10].get(row, "domainMetadata.removed")?;
                changes.domains.push(DomainChange { domain, removed });
            }
            if let Some(operation) = getters[11].get_opt(row, "commitInfo.operation")? {
                changes.operation = Some(operation);
            }
            if let Some(is_blind_append) = getters[12].get_opt(row, "commitInfo.isBlindAppend")? {
                changes.is_blind_append = is_blind_append;
            }
        }
        Ok(())
    }
}
