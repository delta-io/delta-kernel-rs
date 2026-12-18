//! What a transaction read, as the connector declares it for conflict detection.

#[cfg(test)]
mod read_batch_tests;

use std::collections::HashSet;
use std::sync::Arc;

use delta_kernel::expressions::{
    JunctionPredicate, JunctionPredicateOp, MapToStructOptions, Predicate, PredicateRef,
};
use delta_kernel::scan::{Scan, ScanMetadata};
use delta_kernel::schema::{SchemaRef, StructType};
use delta_kernel::{KernelError, KernelResult, Snapshot, Version};
use url::Url;

use super::txn_inputs::selected_paths;

/// The reads of a transaction: the part of the table it read, and the app IDs whose `txn` version
/// it read.
///
/// The default file scope is [`ReadScope::WholeTable`], so any winner add or remove can conflict.
/// No app IDs are declared by default. Declare every app ID read with [`Reads::with_app_ids`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reads {
    scope: ReadScope,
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

    /// Adds the app IDs whose `txn` version the transaction read.
    pub fn with_app_ids(mut self, app_ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.app_ids.extend(app_ids.into_iter().map(Into::into));
        self
    }

    /// Carries the read scope and app IDs into the next attempt.
    ///
    /// Use the reads passed to `detect_conflicts` when it returned `NoConflict`, and the snapshot
    /// from `ConflictView::into_next_attempt` on that same view. For file reads, see
    /// [`ReadFiles::for_next_attempt`].
    pub fn for_next_attempt(self, snapshot: &Snapshot) -> KernelResult<Self> {
        let scope = match self.scope {
            ReadScope::Files(files) => ReadScope::Files(files.for_next_attempt(snapshot)?),
            scope => scope,
        };
        Ok(Self {
            scope,
            app_ids: self.app_ids,
        })
    }

    /// The part of the table that the transaction read.
    pub fn scope(&self) -> &ReadScope {
        &self.scope
    }

    /// The app IDs whose `txn` version the transaction read.
    pub fn app_ids(&self) -> &[String] {
        &self.app_ids
    }
}

/// The part of the table that a transaction read.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ReadScope {
    /// The transaction read the whole table. Any winner add or remove can conflict with it.
    #[default]
    WholeTable,
    /// The transaction read files of a scan. See [`ReadFiles`].
    Files(ReadFiles),
    /// The transaction read no files, for example a blind append. Its app IDs still apply.
    /// A metadata change that checks existing data, such as adding a constraint, must declare
    /// [`ReadScope::WholeTable`] or [`ReadScope::Files`].
    Nothing,
}

/// Records the files returned by one scan and the partition-only conjuncts of its predicate.
///
/// When there are no partition-only conjuncts, every eligible winner add matches.
///
/// Build it with [`ReadFiles::from_scan`] and [`ReadFiles::with_scan_metadata`], so that the
/// partition inputs come from the table. A transaction that runs more than one scan of the table
/// declares [`ReadScope::WholeTable`] to cover every scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadFiles {
    /// The paths of the files that the scan returned, as the log writes them.
    read_files: Vec<String>,
    /// The physical partition columns of the read, with their types.
    partition_schema: SchemaRef,
    /// The conjuncts of the read predicate that reference only partition columns, keyed by
    /// physical names. `None` matches every add.
    partition_predicate: Option<PredicateRef>,
    /// The options that the scan used to read offset-less `TIMESTAMP` partition values.
    map_to_struct_options: MapToStructOptions,
    /// The version of the snapshot that the scan read.
    scan_version: Version,
    /// The table root of the snapshot that the scan read.
    scan_table_root: Url,
}

impl ReadFiles {
    /// Declares the reads of `scan` with no read files yet. Add the files of each scan metadata
    /// batch with [`ReadFiles::with_scan_metadata`].
    ///
    /// # Errors
    ///
    /// Returns an error if the table's partition columns can't form a schema.
    pub fn from_scan(scan: &Scan) -> KernelResult<Self> {
        let snapshot = scan.snapshot();
        let partition_schema = partition_schema_of(snapshot)?;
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
            read_files: Vec::new(),
            partition_schema,
            partition_predicate,
            map_to_struct_options,
            scan_version: snapshot.version(),
            scan_table_root: snapshot.table_root().clone(),
        })
    }

    /// Adds the files of one scan metadata batch of the scan that [`ReadFiles::from_scan`] read.
    ///
    /// The read files are the `path` of each selected row of the batch, compared as exact
    /// strings. The batches cover every file that the scan returned, not only the files that the
    /// transaction changes. They must include each file that the transaction removes or updates.
    /// Detection rejects the transaction otherwise.
    ///
    /// # Errors
    ///
    /// Returns an error if a selected row has a NULL `path`.
    pub fn with_scan_metadata(mut self, metadata: &ScanMetadata) -> KernelResult<Self> {
        self.read_files
            .extend(selected_paths(&metadata.scan_files)?);
        Ok(self)
    }

    /// Declares the same reads for an attempt that reads `snapshot`.
    ///
    /// Use the reads from the `NoConflict` check on the conflict view. Use the exact snapshot
    /// returned by `into_next_attempt` on that view. To change the reads, rescan and recompute the
    /// transaction and its read declaration instead.
    ///
    /// The files and the partition predicate stay those of the scan. `snapshot` must be a snapshot
    /// of the same table, at or after the version that the scan read, and its physical partition
    /// columns must match those of the scan. The result holds the version and table root of
    /// `snapshot`.
    ///
    /// # Errors
    ///
    /// Returns an error if `snapshot` belongs to another table, is older than the scan, or has
    /// other partition columns.
    pub fn for_next_attempt(mut self, snapshot: &Snapshot) -> KernelResult<Self> {
        if snapshot.table_root() != &self.scan_table_root {
            return Err(KernelError::invalid_transaction_state(format!(
                "The read files belong to the table at {}, not to the table at {}",
                self.scan_table_root,
                snapshot.table_root()
            )));
        }
        if snapshot.version() < self.scan_version {
            return Err(KernelError::invalid_transaction_state(format!(
                "The snapshot at version {} is older than the scan at version {}",
                snapshot.version(),
                self.scan_version
            )));
        }
        if partition_schema_of(snapshot)? != self.partition_schema {
            return Err(KernelError::invalid_transaction_state(
                "The partition columns of the snapshot differ from those of the read files",
            ));
        }
        self.scan_version = snapshot.version();
        self.scan_table_root = snapshot.table_root().clone();
        Ok(self)
    }

    /// Declares `read_files` of the snapshot at `version` under `table_root`, with no partition
    /// filter and the default timestamp options.
    #[cfg(test)]
    pub(super) fn new(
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
            scan_version: version,
            scan_table_root: table_root,
        }
    }

    /// Sets the partition predicate, keyed by physical names.
    #[cfg(test)]
    pub(super) fn with_partition_predicate(mut self, predicate: PredicateRef) -> Self {
        self.partition_predicate = Some(predicate);
        self
    }

    /// The options that the scan used to read offset-less `TIMESTAMP` partition values.
    pub fn map_to_struct_options(&self) -> &MapToStructOptions {
        &self.map_to_struct_options
    }

    /// The paths of the files that the scan returned, as the log writes them.
    pub fn read_files(&self) -> &[String] {
        &self.read_files
    }

    /// The physical partition columns of the read, with their types.
    pub(super) fn partition_schema(&self) -> &StructType {
        &self.partition_schema
    }

    /// The conjuncts of the read predicate over partition columns. `None` matches every add.
    pub fn partition_predicate(&self) -> Option<&PredicateRef> {
        self.partition_predicate.as_ref()
    }

    /// The version of the snapshot that the scan read.
    pub(super) fn scan_version(&self) -> Version {
        self.scan_version
    }

    /// The table root of the snapshot that the scan read.
    pub(super) fn scan_table_root(&self) -> &Url {
        &self.scan_table_root
    }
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
            let references = predicate.references();
            let only_partition_columns = !references.is_empty()
                && references
                    .iter()
                    .all(|column| matches!(column.path(), [name] if names.contains(name.as_str())));
            if only_partition_columns {
                conjuncts.push(predicate.clone());
            }
        }
    }
}

/// The physical partition columns of `snapshot`, with their types.
fn partition_schema_of(snapshot: &Snapshot) -> KernelResult<SchemaRef> {
    let schema: StructType = snapshot.table_configuration().physical_partition_schema()?;
    Ok(Arc::new(schema))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use delta_kernel::expressions::{MapToStructOptions, col, lit};
    use delta_kernel::scan::PartitionValuesOptions;
    use delta_kernel::schema::{SchemaRef, schema_ref};
    use rstest::rstest;

    use super::*;
    use crate::occ::test_support::{
        commit_winner, copy_table, create_partitioned_table, id_eq, latest_snapshot, name_eq,
        read_files_of_scan, test_engine, v_eq,
    };

    #[rstest]
    #[case::partition_conjunct_of_an_and_keeps_it(Predicate::and(id_eq(), v_eq()), Some(id_eq()))]
    #[case::or_with_a_data_column_is_dropped(Predicate::or(id_eq(), v_eq()), None)]
    #[case::not_of_a_data_column_is_dropped(Predicate::not(v_eq()), None)]
    #[case::nested_and_keeps_every_partition_conjunct(
        Predicate::and(id_eq(), Predicate::and(name_eq(), v_eq())),
        Some(Predicate::and_from([id_eq(), name_eq()])),
    )]
    #[case::literal_conjunct_is_dropped(Predicate::and(id_eq(), Predicate::TRUE), Some(id_eq()))]
    #[case::literal_alone_is_dropped(Predicate::TRUE, None)]
    #[case::data_predicate_has_no_partition_conjunct(v_eq(), None)]
    fn from_scan_keeps_only_the_partition_conjuncts(
        #[case] predicate: Predicate,
        #[case] expected: Option<Predicate>,
    ) -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let files = read_files_of_scan(&snapshot, Some(Arc::new(predicate)))?;
        assert_eq!(
            files.partition_predicate.map(|p| p.as_ref().clone()),
            expected
        );
        Ok(())
    }

    #[test]
    fn from_scan_of_an_unpartitioned_table_has_an_empty_partition_schema()
    -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (url, _tempdir) = copy_table("table-without-dv-small")?;
        let snapshot = latest_snapshot(&engine, &url)?;
        let predicate = col!("value").eq(lit(1i64));
        let files = read_files_of_scan(&snapshot, Some(Arc::new(predicate)))?;
        assert_eq!(files.partition_schema().num_fields(), 0);
        assert_eq!(files.partition_predicate, None);
        Ok(())
    }

    #[test]
    fn from_scan_keeps_the_partition_timezone_of_the_scan() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let options = PartitionValuesOptions::string_map_only()
            .with_timestamp_timezone("America/Los_Angeles");
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_partition_values(options)
            .build()?;
        let files = ReadFiles::from_scan(&scan)?;
        assert_eq!(
            files.map_to_struct_options,
            MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles"),
        );
        Ok(())
    }

    #[test]
    fn reads_default_to_the_whole_table_without_app_ids() {
        let reads = Reads::default();

        assert_eq!(reads.scope(), &ReadScope::WholeTable);
        assert!(reads.app_ids().is_empty());
    }

    #[test]
    fn reads_for_next_attempt_keeps_file_reads_and_app_ids() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let mut files = read_files_of_scan(&snapshot, Some(Arc::new(id_eq())))?;
        files.read_files = vec!["a.parquet".into(), "b.parquet".into()];
        let expected_predicate = files.partition_predicate.clone();
        let expected_partition_schema = files.partition_schema.clone();
        let expected_options = files.map_to_struct_options.clone();
        let reads = Reads::new(ReadScope::Files(files)).with_app_ids(["app-a", "app-b"]);
        commit_winner(&engine, &url)?;
        let next_snapshot = latest_snapshot(&engine, &url)?;

        let rebound = reads.for_next_attempt(&next_snapshot)?;

        let app_ids = rebound.app_ids();
        let ReadScope::Files(files) = rebound.scope() else {
            panic!("expected file reads");
        };
        let paths = files.read_files();
        let predicate = &files.partition_predicate;
        let partition_schema = &files.partition_schema;
        let options = &files.map_to_struct_options;
        let version = files.scan_version();
        let table_root = files.scan_table_root();
        let expected_version = next_snapshot.version();
        let expected_table_root = next_snapshot.table_root();
        assert_eq!(app_ids, ["app-a", "app-b"]);
        assert_eq!(paths, ["a.parquet", "b.parquet"]);
        assert_eq!(predicate, &expected_predicate);
        assert_eq!(partition_schema, &expected_partition_schema);
        assert_eq!(options, &expected_options);
        assert_eq!(version, expected_version);
        assert_eq!(table_root, expected_table_root);
        Ok(())
    }

    #[rstest]
    #[case::whole_table(ReadScope::WholeTable)]
    #[case::nothing(ReadScope::Nothing)]
    fn reads_for_next_attempt_keeps_scope_and_app_ids(
        #[case] scope: ReadScope,
    ) -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let reads = Reads::new(scope.clone()).with_app_ids(["app-a", "app-b"]);

        let rebound = reads.for_next_attempt(&snapshot)?;

        let rebound_scope = rebound.scope();
        let app_ids = rebound.app_ids();
        assert_eq!(rebound_scope, &scope);
        assert_eq!(app_ids, ["app-a", "app-b"]);
        Ok(())
    }

    #[test]
    fn reads_for_next_attempt_propagates_rejected_snapshot() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let (_other_url, _other_tempdir, other) = create_partitioned_table(&engine, "none")?;
        let files = read_files_of_scan(&snapshot, None)?;
        let reads = Reads::new(ReadScope::Files(files)).with_app_ids(["app-a"]);

        let error = reads.for_next_attempt(&other).unwrap_err();

        let is_invalid = matches!(
            error.without_backtrace(),
            KernelError::InvalidTransactionState(_)
        );
        assert!(is_invalid);
        Ok(())
    }

    fn assert_invalid_read_files(result: KernelResult<ReadFiles>) {
        let error = result.unwrap_err();
        let invalid_state = matches!(
            error.without_backtrace(),
            KernelError::InvalidTransactionState(_)
        );
        assert!(invalid_state);
    }

    #[test]
    fn for_next_attempt_rejects_a_snapshot_of_another_table() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (_url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let (_other_url, _other_tempdir, other) = create_partitioned_table(&engine, "none")?;
        let files = read_files_of_scan(&snapshot, None)?;

        let result = files.for_next_attempt(&other);
        assert_invalid_read_files(result);
        Ok(())
    }

    #[test]
    fn for_next_attempt_rejects_a_snapshot_older_than_the_scan() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        commit_winner(&engine, &url)?;
        let newer = latest_snapshot(&engine, &url)?;
        let files = read_files_of_scan(&newer, None)?;

        let result = files.for_next_attempt(&snapshot);
        assert_invalid_read_files(result);
        Ok(())
    }

    #[test]
    fn for_next_attempt_rejects_other_partition_columns() -> delta_kernel::Result<()> {
        let engine = test_engine();
        let (url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
        let other_partitions: SchemaRef = schema_ref! { nullable "other": STRING };
        let files = ReadFiles::new(vec![], other_partitions, 0, url);

        let result = files.for_next_attempt(&snapshot);
        assert_invalid_read_files(result);
        Ok(())
    }
}
