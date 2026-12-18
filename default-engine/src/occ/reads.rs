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
use delta_kernel::{KernelResult, Snapshot};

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
    use rstest::rstest;

    use super::*;
    use crate::occ::test_support::{
        copy_table, create_partitioned_table, id_eq, latest_snapshot, name_eq, read_files_of_scan,
        test_engine, v_eq,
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
        assert_eq!(files.partition_schema.num_fields(), 0);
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
}
