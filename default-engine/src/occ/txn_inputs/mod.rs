//! The inputs of a transaction T that the default checks compare with a conflict view.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

use delta_kernel::engine_data::{
    FilteredEngineData, FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor, TypedGetData,
};
use delta_kernel::expressions::{ColumnName, MapToStructOptions};
use delta_kernel::schema::{ColumnNamesAndTypes, DataType, StructType};
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::{ConflictView, UpdateTableOperation};
use delta_kernel::{EngineData, KernelError, KernelResult, Snapshot, Version};
use url::Url;

use super::{ReadFiles, ReadScope, Reads, view_error};

/// The staged changes of a transaction T and the reads that it declares.
///
/// Detection trusts these inputs. It can't see the actions that T stages, so an omitted input can
/// hide a conflict. Each `with_*` method says which value fails closed. When unsure, declare the
/// value that fails closed.
///
/// Build it with [`TxnInputs::new`] from the snapshot that T read. Add the staged file actions
/// with the `with_*_files` methods, which take the same batches that T stages.
#[derive(Debug, Clone, PartialEq)]
pub struct TxnInputs {
    /// The version of the snapshot that T read.
    read_version: Version,
    /// The table root of the snapshot that T read.
    read_table_root: Url,
    /// The partition columns of the snapshot that T read, in the order of its metadata.
    read_partition_columns: Vec<String>,
    reads: Reads,
    isolation_level: IsolationLevel,
    operation: UpdateTableOperation,
    data_change: bool,
    is_blind_append: bool,
    changes_metadata: bool,
    changes_protocol: bool,
    writes_manifest_commit: bool,
    removed_paths: Vec<String>,
    updated_paths: Vec<String>,
    added_paths: Vec<String>,
    written_domains: Vec<String>,
    written_app_ids: Vec<String>,
}

impl TxnInputs {
    /// Starts the inputs of a transaction with `operation`, on the snapshot that it read.
    ///
    /// The isolation level is the snapshot's `delta.isolationLevel`, or Serializable when the
    /// property is unset. The defaults are: the reads are [`ReadScope::WholeTable`], the
    /// transaction changes data, metadata and protocol, and it is not a blind append and writes
    /// no file, domain or app ID. The default for a manifest commit is `false`. Manifest commits
    /// are a feature in development, so that default is open: a connector that writes one must
    /// call [`TxnInputs::with_manifest_commit`]. Set each other default that differs.
    ///
    /// # Errors
    ///
    /// Returns an error when `delta.isolationLevel` holds an unknown value.
    pub fn new(read_snapshot: &Snapshot, operation: UpdateTableOperation) -> KernelResult<Self> {
        Ok(Self {
            read_version: read_snapshot.version(),
            read_table_root: read_snapshot.table_root().clone(),
            read_partition_columns: read_snapshot
                .table_configuration()
                .metadata()
                .partition_columns()
                .to_vec(),
            reads: Reads::default(),
            isolation_level: isolation_level(read_snapshot)?,
            operation,
            data_change: true,
            is_blind_append: false,
            changes_metadata: true,
            changes_protocol: true,
            writes_manifest_commit: false,
            removed_paths: Vec::new(),
            updated_paths: Vec::new(),
            added_paths: Vec::new(),
            written_domains: Vec::new(),
            written_app_ids: Vec::new(),
        })
    }

    /// Sets the reads that the transaction declares.
    pub fn with_reads(mut self, reads: Reads) -> Self {
        self.reads = reads;
        self
    }

    /// Sets whether the transaction changes data, as the `dataChange` flag of its file actions.
    ///
    /// Pass `true` if unsure. `false` can allow effective SnapshotIsolation, which skips the
    /// read-append check, when the operation and the other staged actions permit it.
    pub fn with_data_change(mut self, data_change: bool) -> Self {
        self.data_change = data_change;
        self
    }

    /// Sets whether the transaction is a blind append.
    ///
    /// A `true` value requires [`ReadScope::Nothing`]. Detection fails otherwise.
    pub fn with_blind_append(mut self, is_blind_append: bool) -> Self {
        self.is_blind_append = is_blind_append;
        self
    }

    /// Sets whether the transaction changes the table metadata.
    ///
    /// Pass `true` if unsure. `false` allows an identity-only winner metadata change to pass
    /// when its partition columns remain unchanged.
    pub fn with_changed_metadata(mut self, changes_metadata: bool) -> Self {
        self.changes_metadata = changes_metadata;
        self
    }

    /// Sets whether the transaction writes a protocol action.
    ///
    /// Pass `true` if unsure. A `true` value blocks the drop to SnapshotIsolation, as a metadata
    /// change does.
    pub fn with_protocol_change(mut self, changes_protocol: bool) -> Self {
        self.changes_protocol = changes_protocol;
        self
    }

    /// Sets whether the transaction writes a manifest commit.
    ///
    /// Pass `true` if unsure. A manifest commit fails the T checks, so the detection fails.
    pub fn with_manifest_commit(mut self, writes_manifest_commit: bool) -> Self {
        self.writes_manifest_commit = writes_manifest_commit;
        self
    }

    /// Adds the `path` of each selected row of `files` as a file that the transaction removes.
    /// List every file that T removes. An omitted file can hide a conflict on that file.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::MissingData`] when a selected row has a NULL `path`.
    pub fn with_removed_files(mut self, files: &FilteredEngineData) -> KernelResult<Self> {
        self.removed_paths.extend(selected_paths(files)?);
        Ok(self)
    }

    /// Adds each path as a file whose deletion vector the transaction updates.
    ///
    /// Pass the keys of the deletion vector map that T passes to
    /// `stage_deletion_vector_updates`. Each key is a `path` as the log writes it. List every such
    /// file. An omitted file can hide a conflict on that file.
    pub fn with_dv_updated_files(
        mut self,
        paths: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.updated_paths.extend(paths.into_iter().map(Into::into));
        self
    }

    /// Adds the `path` of each row of `files` as a file that the transaction adds.
    /// List every file that T adds. An omitted file can hide a conflict on that file.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::MissingData`] when a row has a NULL `path`.
    pub fn with_added_files(mut self, files: &dyn EngineData) -> KernelResult<Self> {
        let mut visitor = PathVisitor::default();
        RowVisitor::visit_rows_of(&mut visitor, files)?;
        self.added_paths.extend(visitor.0);
        Ok(self)
    }

    /// Adds the domains that the transaction writes. List every domain that T writes, including
    /// the domains that it removes. An omitted domain can hide a conflict on that domain.
    pub fn with_written_domains(
        mut self,
        domains: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.written_domains
            .extend(domains.into_iter().map(Into::into));
        self
    }

    /// Adds the app IDs whose `txn` version the transaction writes. List every app ID that T
    /// writes. An omitted app ID can hide a conflict on that app ID.
    pub fn with_written_app_ids(
        mut self,
        app_ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.written_app_ids
            .extend(app_ids.into_iter().map(Into::into));
        self
    }

    /// The partition columns of the snapshot that the transaction read.
    pub(super) fn read_partition_columns(&self) -> &[String] {
        &self.read_partition_columns
    }

    /// The reads that the transaction declares.
    pub(super) fn reads(&self) -> &Reads {
        &self.reads
    }

    /// The options that parse the partition values of the winner files: those of the `Files`
    /// scope, or the defaults.
    pub(super) fn partition_parse_options(&self) -> MapToStructOptions {
        match self.reads.scope() {
            ReadScope::Files(files) => files.map_to_struct_options().clone(),
            ReadScope::WholeTable | ReadScope::Nothing => MapToStructOptions::default(),
        }
    }

    /// The isolation level of the snapshot that the transaction read.
    pub(super) fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level
    }

    /// Whether the transaction writes a manifest commit.
    pub(super) fn writes_manifest_commit(&self) -> bool {
        self.writes_manifest_commit
    }

    /// Whether the transaction changes data, as the `dataChange` flag of its file actions.
    pub(super) fn data_change(&self) -> bool {
        self.data_change
    }

    /// Whether the operation changes data, as Delta Spark's `Operation.changesData`. AlterTable,
    /// Optimize and Reorg do not. An operation that this version does not know counts as changing
    /// data, so the read-append check stays.
    pub(super) fn operation_changes_data(&self) -> bool {
        !matches!(
            self.operation,
            UpdateTableOperation::AlterTable
                | UpdateTableOperation::Optimize
                | UpdateTableOperation::Reorg
        )
    }

    /// Whether the transaction removes a file or updates a deletion vector.
    pub(super) fn rewrites_files(&self) -> bool {
        !self.removed_paths.is_empty() || !self.updated_paths.is_empty()
    }

    /// The paths of the files that the transaction adds.
    pub(super) fn added_paths(&self) -> &[String] {
        &self.added_paths
    }

    /// The paths of the files that the transaction removes, updates or adds.
    pub(super) fn staged_paths(&self) -> impl Iterator<Item = &str> {
        self.removed_paths
            .iter()
            .chain(&self.updated_paths)
            .chain(&self.added_paths)
            .map(String::as_str)
    }

    /// Whether the transaction changes the table metadata.
    pub(super) fn changes_metadata(&self) -> bool {
        self.changes_metadata
    }

    /// Whether the transaction writes a protocol action.
    pub(super) fn changes_protocol(&self) -> bool {
        self.changes_protocol
    }

    /// The domains that the transaction writes.
    pub(super) fn written_domains(&self) -> &[String] {
        &self.written_domains
    }

    /// The app IDs whose `txn` version the transaction writes.
    pub(super) fn written_app_ids(&self) -> &[String] {
        &self.written_app_ids
    }
}

/// Returns the `path` of each selected row of `files`.
pub(super) fn selected_paths(files: &FilteredEngineData) -> KernelResult<Vec<String>> {
    let mut visitor = PathVisitor::default();
    FilteredRowVisitor::visit_rows_of(&mut visitor, files)?;
    Ok(visitor.0)
}

/// Checks the declared reads of `txn` against `view`. Fails when a check fails.
///
/// The checks cover the snapshot that T read, a blind append, a transaction that rewrites files,
/// and the read files of a `Files` scope: the snapshot they come from, their partition columns and
/// predicate, and the removed and updated files.
pub(super) fn check_reads(view: &ConflictView, txn: &TxnInputs) -> KernelResult<()> {
    check_read_snapshot(view, txn)?;
    let scope = txn.reads.scope();
    if txn.is_blind_append && scope != &ReadScope::Nothing {
        return Err(KernelError::invalid_transaction_state(
            "A blind append reads nothing, so its read scope must be ReadScope::Nothing",
        ));
    }
    if scope == &ReadScope::Nothing && txn.rewrites_files() {
        return Err(KernelError::invalid_transaction_state(
            "A transaction that removes a file or updates a deletion vector must declare the \
             files that it read",
        ));
    }
    match scope {
        ReadScope::Files(files) => check_read_files(view, files, txn),
        ReadScope::WholeTable | ReadScope::Nothing => Ok(()),
    }
}

/// The `path` column of the staged file rows.
static PATH_COLUMN: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| (vec![ColumnName::new(["path"])], vec![DataType::STRING]).into());

/// Collects the `path` of each visited row. A NULL `path` fails the visit with
/// [`KernelError::MissingData`].
#[derive(Default)]
struct PathVisitor(Vec<String>);

impl PathVisitor {
    fn push_paths<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        let [path] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected path getter count {}",
                getters.len()
            )));
        };
        for row in rows {
            self.0.push(path.get(row, "path")?);
        }
        Ok(())
    }
}

impl RowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        PATH_COLUMN.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.push_paths(getters, 0..row_count)
    }
}

impl FilteredRowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        RowVisitor::selected_column_names_and_types(self)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        self.push_paths(getters, rows)
    }
}

/// Checks that T read the snapshot that the view's conflict follows: the version before the
/// conflict version, in the table of the winners.
fn check_read_snapshot(view: &ConflictView, txn: &TxnInputs) -> KernelResult<()> {
    let winners = view.winners();
    let Some(read_version) = winners.start_version().checked_sub(1) else {
        return Err(KernelError::internal_error(
            "A conflict at version 0 has no read snapshot for a transaction",
        ));
    };
    let table_root = winners.table_root();
    if txn.read_version != read_version || &txn.read_table_root != table_root {
        return Err(KernelError::invalid_transaction_state(format!(
            "The transaction read version {} at {}, but the conflict follows version \
             {read_version} at {table_root}",
            txn.read_version, txn.read_table_root
        )));
    }
    Ok(())
}

/// Checks the `Files` scope of `txn`. Its read snapshot is checked by [`check_read_snapshot`].
fn check_read_files(view: &ConflictView, files: &ReadFiles, txn: &TxnInputs) -> KernelResult<()> {
    if files.scan_version() != txn.read_version || files.scan_table_root() != &txn.read_table_root {
        return Err(KernelError::invalid_transaction_state(format!(
            "The read files come from a scan of version {} at {}, but the transaction reads \
             version {} at {}",
            files.scan_version(),
            files.scan_table_root(),
            txn.read_version,
            txn.read_table_root
        )));
    }
    let table_partition_schema = view.partition_schema().map_err(view_error)?;
    let table_partitions = table_partition_schema
        .as_ref()
        .map_or_else(BTreeMap::new, partition_types);
    if table_partitions != partition_types(files.partition_schema()) {
        return Err(KernelError::invalid_transaction_state(
            "The partition columns of the read files do not match the table's physical partition \
             columns, by name and data type",
        ));
    }
    if let Some(predicate) = files.partition_predicate() {
        for column in predicate.references() {
            let is_partition_column =
                matches!(column.path(), [name] if files.partition_schema().contains(name));
            if !is_partition_column {
                return Err(KernelError::invalid_transaction_state(format!(
                    "The partition predicate references {column}, which is not a partition column"
                )));
            }
        }
    }
    let read: HashSet<&str> = files.read_files().iter().map(String::as_str).collect();
    for path in txn.removed_paths.iter().chain(&txn.updated_paths) {
        if !read.contains(path.as_str()) {
            return Err(KernelError::invalid_transaction_state(format!(
                "The transaction removes or updates '{path}', but its read files don't include it"
            )));
        }
    }
    Ok(())
}

/// Maps each field name of `schema` to its type.
fn partition_types(schema: &StructType) -> BTreeMap<&str, &DataType> {
    schema
        .fields()
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect()
}

/// The table property that sets the isolation level.
const ISOLATION_LEVEL: &str = "delta.isolationLevel";

/// Returns the isolation level of `read_snapshot`. The value ignores ASCII letter case.
fn isolation_level(read_snapshot: &Snapshot) -> KernelResult<IsolationLevel> {
    let Some(value) = read_snapshot.metadata_configuration().get(ISOLATION_LEVEL) else {
        return Ok(IsolationLevel::default());
    };
    IsolationLevel::try_from(value.as_str()).map_err(|_| {
        KernelError::unsupported(format!("Unknown value '{value}' for delta.isolationLevel"))
    })
}
