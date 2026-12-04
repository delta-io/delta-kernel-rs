//! What a transaction read, as the engine declares it for conflict detection.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use delta_kernel_derive::internal_api;
use url::Url;

use crate::expressions::{
    JunctionPredicate, JunctionPredicateOp, MapToStructOptions, Predicate, PredicateRef,
};
use crate::scan::Scan;
use crate::schema::{DataType, SchemaRef, StructField, StructType};
use crate::snapshot::Snapshot;
use crate::{KernelError, KernelResult, Version};

/// The reads of a transaction: the part of the table it read, and the app IDs whose `txn` version
/// it read. Set them with [`Transaction::set_reads`](super::Transaction::set_reads).
///
/// The default is [`ReadScope::WholeTable`], with no app IDs. A transaction that doesn't declare
/// its reads therefore fails closed: any winner change can conflict with it. A blind append
/// defaults to [`ReadScope::Nothing`] instead. Its
/// [`set_reads`](super::Transaction::set_reads) call returns an error for any other scope.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reads {
    /// The part of the table that the transaction read.
    scope: ReadScope,
    /// The app IDs whose `txn` version the transaction read.
    app_ids: Vec<String>,
}

impl Reads {
    /// Declares a read of `scope`, with no app IDs.
    pub fn new(scope: ReadScope) -> Self {
        Self {
            scope,
            app_ids: Vec::new(),
        }
    }

    /// The reads of a transaction that declares none. A blind append reads nothing, and any other
    /// transaction reads the whole table.
    pub(crate) fn undeclared(is_blind_append: bool) -> Self {
        Self::new(if is_blind_append {
            ReadScope::Nothing
        } else {
            ReadScope::WholeTable
        })
    }

    /// Adds the app IDs whose `txn` version the transaction read.
    pub fn with_app_ids(mut self, app_ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.app_ids.extend(app_ids.into_iter().map(Into::into));
        self
    }

    /// The part of the table that the transaction read.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn scope(&self) -> &ReadScope {
        &self.scope
    }

    /// The app IDs whose `txn` version the transaction read.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn app_ids(&self) -> &[String] {
        &self.app_ids
    }

    /// Checks the parts of the declaration that don't depend on the staged files: the blind-append
    /// scope, and the snapshot and partition schema of a `Files` scope. `read_snapshot` is `None`
    /// for a create-table transaction, which has nothing to compare.
    pub(crate) fn validate_declaration(
        &self,
        read_snapshot: Option<&Snapshot>,
        is_blind_append: bool,
    ) -> KernelResult<()> {
        if is_blind_append && self.scope != ReadScope::Nothing {
            return Err(KernelError::invalid_transaction_state(
                "A blind append reads nothing, so its read scope must be ReadScope::Nothing",
            ));
        }
        if let (ReadScope::Files(files), Some(read_snapshot)) = (&self.scope, read_snapshot) {
            files.validate_declared(read_snapshot)?;
        }
        Ok(())
    }

    /// Checks the declaration at commit. `rewrites_files` is true when the transaction removes a
    /// file or updates a deletion vector.
    pub(crate) fn validate_for_commit(
        &self,
        read_snapshot: Option<&Snapshot>,
        is_blind_append: bool,
        rewrites_files: bool,
    ) -> KernelResult<()> {
        self.validate_declaration(read_snapshot, is_blind_append)?;
        if self.scope == ReadScope::Nothing && rewrites_files {
            return Err(KernelError::invalid_transaction_state(
                "A transaction that removes a file or updates a deletion vector must declare the \
                 files that it read",
            ));
        }
        Ok(())
    }
}

/// The part of the table that a transaction read.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ReadScope {
    /// The transaction read the whole table. Any winner add or remove can conflict with it. See
    /// [`Reads`] for the default.
    #[default]
    WholeTable,
    /// The transaction read only the files of a partition-filtered scan.
    Files(ReadFiles),
    /// The transaction read no files, for example a blind append. Its app IDs still apply.
    /// Commit records a transaction with this scope that only adds files as a blind append. See
    /// [`Transaction::set_reads`](super::Transaction::set_reads) for the conditions.
    Nothing,
}

/// The files that a transaction's scan returned, with the partition filter that selected them.
///
/// Build it with [`ReadFiles::from_scan`], so that the partition inputs come from the table. A
/// transaction that runs more than one scan of the table, such as a MERGE whose source reads the
/// same table, declares [`ReadScope::WholeTable`] instead. The files of one scan don't cover the
/// reads of another.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadFiles {
    /// The paths of the files that the scan returned, as the log writes them.
    read_files: Vec<String>,
    /// The partition columns of the read, keyed by physical name.
    partition_schema: SchemaRef,
    /// The conjuncts of the read predicate that reference only partition columns, keyed by
    /// physical names. `None` matches every add.
    partition_predicate: Option<PredicateRef>,
    /// The options that the scan used to read offset-less `TIMESTAMP` partition values.
    map_to_struct_options: MapToStructOptions,
    /// The version and table root of the snapshot that the files come from.
    scan_snapshot: (Version, Url),
}

impl ReadFiles {
    /// Declares `read_files`, the files that `scan` returned.
    ///
    /// The list covers every file that the scans returned, not only the files that the transaction
    /// changes. It must include each file that the transaction removes or updates, and commit
    /// rejects the transaction otherwise.
    ///
    /// Each path is the [`ScanFile::path`](crate::scan::state::ScanFile::path) of a scan file, as
    /// the log writes it. Kernel can't check the form of the paths. Commit compares each removed or
    /// updated path with the list as an exact string, so a URL or a decoded path fails commit.
    /// Detection compares the exact strings too.
    ///
    /// The partition schema is the table's physical partition columns. The partition predicate is
    /// the conjuncts of the scan's physical predicate that reference only partition columns. The
    /// timestamp options are those of the scan.
    ///
    /// # Errors
    ///
    /// Returns an error if the table's partition columns can't form a schema.
    pub fn from_scan(scan: &Scan, read_files: Vec<String>) -> KernelResult<Self> {
        let snapshot = scan.snapshot();
        let table = snapshot.table_configuration();
        let partition_fields = table
            .physical_partition_fields()
            .map(|(field, physical_name)| {
                StructField::nullable(physical_name, field.data_type().clone())
            });
        let partition_schema = Arc::new(StructType::try_new(partition_fields)?);
        let names: HashSet<&str> = partition_schema.field_names().map(String::as_str).collect();
        let partition_predicate = scan.physical_predicate().and_then(|predicate| {
            let mut conjuncts = Vec::new();
            collect_partition_conjuncts(&predicate, &names, &mut conjuncts);
            (!conjuncts.is_empty())
                .then(|| Arc::new(Predicate::and_from(conjuncts)) as PredicateRef)
        });
        let mut map_to_struct_options = MapToStructOptions::default();
        if let Some(timezone) = scan.partition_timestamp_timezone() {
            map_to_struct_options = map_to_struct_options.with_timestamp_timezone(timezone);
        }
        Ok(Self {
            read_files,
            partition_schema,
            partition_predicate,
            map_to_struct_options,
            scan_snapshot: (snapshot.version(), snapshot.table_root().clone()),
        })
    }

    /// Declares `read_files` of the snapshot at `version` under `table_root`, with no partition
    /// filter and the default timestamp options. Use [`Self::from_scan`] for files from a scan.
    ///
    /// For tests. Needs the `test-utils` feature.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new(
        read_files: Vec<String>,
        partition_schema: SchemaRef,
        version: Version,
        table_root: Url,
    ) -> Self {
        Self {
            read_files,
            partition_schema,
            partition_predicate: None,
            map_to_struct_options: MapToStructOptions::default(),
            scan_snapshot: (version, table_root),
        }
    }

    /// Sets the partition predicate, keyed by physical names.
    ///
    /// For tests. Needs the `test-utils` feature.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_partition_predicate(mut self, predicate: PredicateRef) -> Self {
        self.partition_predicate = Some(predicate);
        self
    }

    /// The paths of the files that the scan returned, as the log writes them.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn read_files(&self) -> &[String] {
        &self.read_files
    }

    /// The partition columns of the read, keyed by physical name.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn partition_schema(&self) -> &SchemaRef {
        &self.partition_schema
    }

    /// The partition predicate, keyed by physical names. `None` matches every add.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn partition_predicate(&self) -> Option<&PredicateRef> {
        self.partition_predicate.as_ref()
    }

    /// The options that the scan used to read offset-less `TIMESTAMP` partition values.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn map_to_struct_options(&self) -> &MapToStructOptions {
        &self.map_to_struct_options
    }

    /// Fails unless the files come from a scan of `read_snapshot`, and their partition schema and
    /// partition predicate match the table.
    fn validate_declared(&self, read_snapshot: &Snapshot) -> KernelResult<()> {
        let (version, table_root) = &self.scan_snapshot;
        if *version != read_snapshot.version() || table_root != read_snapshot.table_root() {
            return Err(KernelError::invalid_transaction_state(format!(
                "The read files come from a scan of version {version} at {table_root}, but \
                 the transaction reads version {} at {}",
                read_snapshot.version(),
                read_snapshot.table_root(),
            )));
        }
        ensure_partition_schema_matches(read_snapshot, &self.partition_schema)?;
        self.ensure_predicate_on_partition_columns()
    }

    /// Fails unless the partition predicate references only partition columns. The plans evaluate
    /// it against the partition values by physical name. An executor may evaluate a missing column
    /// to NULL, which drops winner adds that should match.
    fn ensure_predicate_on_partition_columns(&self) -> KernelResult<()> {
        let Some(predicate) = &self.partition_predicate else {
            return Ok(());
        };
        for column in predicate.references() {
            let is_partition_column =
                matches!(column.path(), [name] if self.partition_schema.contains(name));
            if !is_partition_column {
                return Err(KernelError::invalid_transaction_state(format!(
                    "The partition predicate references {column}, which is not a partition column"
                )));
            }
        }
        Ok(())
    }
}

/// Fails unless `partition_schema` has the physical partition columns of `read_snapshot`, by name
/// and data type. The plans compare partition values by name, so a different schema would drop
/// the winner adds that should match.
fn ensure_partition_schema_matches(
    read_snapshot: &Snapshot,
    partition_schema: &StructType,
) -> KernelResult<()> {
    let table: BTreeMap<&str, &DataType> = read_snapshot
        .table_configuration()
        .physical_partition_fields()
        .map(|(field, physical_name)| (physical_name, field.data_type()))
        .collect();
    let scope: BTreeMap<&str, &DataType> = partition_schema
        .fields()
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect();
    if table != scope {
        return Err(KernelError::invalid_transaction_state(
            "The partition columns of the read files do not match the table's physical partition \
             columns, by name and data type",
        ));
    }
    Ok(())
}

/// Pushes the conjuncts of `predicate` that reference only the partition columns in `names`.
/// Dropping a conjunct only widens the filter, so the result never matches fewer adds.
fn collect_partition_conjuncts(
    predicate: &Predicate,
    names: &HashSet<&str>,
    conjuncts: &mut Vec<Predicate>,
) {
    match predicate {
        Predicate::Junction(JunctionPredicate {
            op: JunctionPredicateOp::And,
            preds,
        }) => {
            for pred in preds {
                collect_partition_conjuncts(pred, names, conjuncts);
            }
        }
        _ => {
            let only_partition_columns = predicate
                .references()
                .iter()
                .all(|column| matches!(column.path(), [name] if names.contains(name.as_str())));
            if only_partition_columns {
                conjuncts.push(predicate.clone());
            }
        }
    }
}
