use std::sync::Arc;

use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::scan::{Scan, ScanMetadata};
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::{ConflictView, UpdateTableOperation};
use delta_kernel::{Engine, KernelError, KernelResult, SnapshotRef};
use rstest::rstest;
use tempfile::TempDir;
use test_utils::assert_result_error_with_message;
use url::Url;

use super::*;
use crate::occ::test_support::{
    commit_winner, conflict_view, copy_table, create_partitioned_table, latest_snapshot, path_rows,
    read_files_of_scan, set_first_commit_isolation_level, test_engine, v_eq,
};
use crate::occ::{ReadFiles, ReadScope, Reads};

/// Runs [`check_reads`] with the winners of `view`, which must list them.
fn check(view: &ConflictView, txn: &TxnInputs) -> KernelResult<()> {
    let winners = view
        .winners()
        .ok_or_else(|| KernelError::internal_error("The view lists no winners"))?;
    check_reads(view, winners, txn)
}

/// The scan-file batches of a scan of `snapshot`.
fn scan_files(
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
) -> delta_kernel::Result<Vec<FilteredEngineData>> {
    let scan = snapshot.clone().scan_builder().build()?;
    scan.scan_metadata(engine)?
        .map(|metadata| Ok(metadata?.scan_files))
        .collect()
}

/// The `path` of each file that a scan of `snapshot` returns, in scan order.
fn scan_paths(engine: &dyn Engine, snapshot: &SnapshotRef) -> delta_kernel::Result<Vec<String>> {
    let mut paths = Vec::new();
    for batch in scan_files(engine, snapshot)? {
        paths.extend(selected_paths(&batch)?);
    }
    Ok(paths)
}

/// The scan metadata batches of `scan`.
fn scan_metadata(engine: &dyn Engine, scan: &Scan) -> delta_kernel::Result<Vec<ScanMetadata>> {
    scan.scan_metadata(engine)?.collect()
}

/// The first scan-file batch of a scan of `snapshot`.
fn first_scan_batch(
    engine: &dyn Engine,
    snapshot: &SnapshotRef,
) -> delta_kernel::Result<FilteredEngineData> {
    scan_files(engine, snapshot)?
        .into_iter()
        .next()
        .ok_or_else(|| KernelError::internal_error("The scan returned no batch").into())
}

/// Keeps only the first selected row of `batch`, so that the other rows are not visited.
fn first_selected_row(batch: FilteredEngineData) -> delta_kernel::Result<FilteredEngineData> {
    let (data, selection) = batch.into_parts();
    let mut kept_one = false;
    let selection = selection
        .into_iter()
        .map(|selected| {
            let keep = selected && !kept_one;
            kept_one |= selected;
            keep
        })
        .collect();
    Ok(FilteredEngineData::try_new(data, selection)?)
}

/// Passes `result` to a check that expects `expected_error`, or no error when it is `None`.
fn assert_check(
    result: KernelResult<()>,
    expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    match expected_error {
        None => Ok(result?),
        Some(message) => {
            assert_result_error_with_message(result, message);
            Ok(())
        }
    }
}

/// Copies the test table `table-without-dv-small` and sets `delta.isolationLevel` to `value` in
/// its first commit. The kernel API refuses to set this property, so the commit is edited.
fn copy_table_with_isolation(value: &str) -> delta_kernel::Result<(Url, TempDir)> {
    let (url, tempdir) = copy_table("table-without-dv-small")?;
    set_first_commit_isolation_level(&tempdir.path().join("table-without-dv-small"), value);
    Ok((url, tempdir))
}

#[rstest]
#[case::serializable_in_upper_case("SERIALIZABLE", IsolationLevel::Serializable)]
#[case::write_serializable_in_lower_case("writeserializable", IsolationLevel::WriteSerializable)]
#[case::snapshot_isolation_in_camel_case("SnapshotIsolation", IsolationLevel::SnapshotIsolation)]
fn txn_inputs_reads_the_isolation_level_without_regard_to_case(
    #[case] value: &str,
    #[case] expected: IsolationLevel,
) -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table_with_isolation(value)?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?;
    assert_eq!(txn.isolation_level, expected);
    Ok(())
}

#[test]
fn txn_inputs_defaults_the_isolation_level_to_serializable_when_unset() -> delta_kernel::Result<()>
{
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?;
    assert_eq!(txn.isolation_level, IsolationLevel::Serializable);
    Ok(())
}

#[test]
fn txn_inputs_rejects_an_unknown_isolation_level() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table_with_isolation("Bogus")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let result = TxnInputs::new(&snapshot, UpdateTableOperation::Write);
    assert_result_error_with_message(result, "Unknown value 'Bogus' for delta.isolationLevel");
    Ok(())
}

#[test]
fn txn_inputs_keeps_the_written_domains_and_app_ids() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_written_domains(["delta.rowTracking", "app.domain"])
        .with_written_app_ids(["app-1"]);
    assert_eq!(txn.written_domains, ["delta.rowTracking", "app.domain"]);
    assert_eq!(txn.written_app_ids, ["app-1"]);
    Ok(())
}

#[test]
fn txn_inputs_removes_only_the_selected_rows_of_a_batch() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("basic_partitioned")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let paths = scan_paths(&engine, &snapshot)?;
    let batch = first_selected_row(first_scan_batch(&engine, &snapshot)?)?;

    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?.with_removed_files(&batch)?;

    assert_eq!(txn.removed_paths, [paths[0].clone()]);
    Ok(())
}

#[test]
fn txn_inputs_adds_every_row_of_an_add_batch() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("basic_partitioned")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let batch = path_rows(&[Some("a.parquet"), Some("b.parquet")]);

    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?.with_added_files(&batch)?;

    assert_eq!(txn.added_paths, ["a.parquet", "b.parquet"]);
    Ok(())
}

#[rstest]
#[case::added(true)]
#[case::removed(false)]
fn txn_inputs_fails_with_missing_data_on_a_null_path(
    #[case] added: bool,
) -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("basic_partitioned")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?;

    let result = if added {
        txn.with_added_files(&path_rows(&[None]))
    } else {
        let batch = FilteredEngineData::try_new(Box::new(path_rows(&[None])), vec![true])?;
        txn.with_removed_files(&batch)
    };

    assert_result_error_with_message(result, "Data missing for field path");
    Ok(())
}

#[test]
fn reads_accept_files_read_from_a_scan_of_the_read_snapshot() -> delta_kernel::Result<()> {
    // GIVEN: T read the files of a scan of version 0, and a winner commits version 1.
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let files = read_files_of_scan(&snapshot, None)?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));

    // WHEN: The reads of T are checked against the view.
    // THEN: The check passes.
    check(&view, &txn)?;
    Ok(())
}

#[test]
fn reads_reject_files_read_from_a_scan_of_another_snapshot() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let files = read_files_of_scan(&latest_snapshot(&engine, &url)?, None)?;
    commit_winner(&engine, &url)?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));

    assert_result_error_with_message(check(&view, &txn), "a scan of version 0");
    Ok(())
}

#[test]
fn reads_reject_files_read_from_a_scan_of_another_table() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let (other_url, _other_tempdir) = copy_table("table-without-dv-small")?;
    let files = read_files_of_scan(&latest_snapshot(&engine, &other_url)?, None)?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));

    assert_result_error_with_message(check(&view, &txn), "a scan of version 0");
    Ok(())
}

#[test]
fn reads_reject_a_snapshot_that_the_conflict_does_not_follow() -> delta_kernel::Result<()> {
    // GIVEN: T read version 0, and a winner commits version 1 before the view is built.
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let read_snapshot = latest_snapshot(&engine, &url)?;
    commit_winner(&engine, &url)?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let view = conflict_view(&engine, &url, &snapshot)?;

    // WHEN: The inputs of T are checked against the view.
    let txn = TxnInputs::new(&read_snapshot, UpdateTableOperation::Write)?;

    // THEN: The check fails, because the view does not follow the snapshot that T read.
    assert_result_error_with_message(check(&view, &txn), "The transaction read version 0");
    Ok(())
}

#[test]
fn reads_reject_a_snapshot_of_another_table() -> delta_kernel::Result<()> {
    // GIVEN: T read version 0 of another table, and a winner commits version 1 of this table.
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let (other_url, _other_tempdir) = copy_table("table-without-dv-small")?;
    let read_snapshot = latest_snapshot(&engine, &other_url)?;
    commit_winner(&engine, &url)?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let view = conflict_view(&engine, &url, &snapshot)?;

    // WHEN: The inputs of T are checked against the view.
    let txn = TxnInputs::new(&read_snapshot, UpdateTableOperation::Write)?;

    // THEN: The check fails, because the table root of the read snapshot differs.
    let expected = format!("The transaction read version 0 at {other_url}");
    assert_result_error_with_message(check(&view, &txn), &expected);
    Ok(())
}

#[rstest]
#[case::schema_of_the_table(
    schema_ref! { nullable "id": INTEGER, nullable "name": STRING },
    Ok(())
)]
#[case::read_schema_lacks_a_table_column(
    schema_ref! { nullable "id": INTEGER },
    Err("partition columns of the read files do not match")
)]
#[case::column_of_another_type(
    schema_ref! { nullable "id": STRING, nullable "name": STRING },
    Err("partition columns of the read files do not match")
)]
fn reads_check_the_partition_schema_of_the_read_files(
    #[case] schema: SchemaRef,
    #[case] expected: std::result::Result<(), &str>,
) -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let files = ReadFiles::new(
        vec![],
        schema,
        snapshot.version(),
        snapshot.table_root().clone(),
    );
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));

    let result = check(&view, &txn);
    match expected {
        Ok(()) => result?,
        Err(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

#[test]
fn reads_reject_a_partition_predicate_on_a_data_column() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir, snapshot) = create_partitioned_table(&engine, "none")?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let schema: SchemaRef = schema_ref! { nullable "id": INTEGER, nullable "name": STRING };
    let files = ReadFiles::new(
        vec![],
        schema,
        snapshot.version(),
        snapshot.table_root().clone(),
    )
    .with_partition_predicate(Arc::new(v_eq()));
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));

    assert_result_error_with_message(check(&view, &txn), "is not a partition column");
    Ok(())
}

#[rstest]
#[case::empty_read_list(false, Some("don't include it"))]
#[case::read_list_holds_the_scan_paths(true, None)]
fn removed_files_are_checked_against_the_read_files(
    #[case] declare_scan_paths: bool,
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    // GIVEN: T removes every file of version 0, and its read list holds the scan paths or is empty.
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let scan = snapshot.clone().scan_builder().build()?;
    let mut files = ReadFiles::from_scan(&scan)?;
    if declare_scan_paths {
        for batch in scan_metadata(&engine, &scan)? {
            files = files.with_scan_metadata(&batch)?;
        }
    }
    let mut txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)));
    for batch in scan_files(&engine, &snapshot)? {
        txn = txn.with_removed_files(&batch)?;
    }
    let view = conflict_view(&engine, &url, &snapshot)?;

    // WHEN: The removed files are checked against the read list.
    // THEN: The check fails when a removed file is missing from the read list.
    assert_check(check(&view, &txn), expected_error)
}

#[rstest]
#[case::empty_read_list(false, Some("don't include it"))]
#[case::read_list_holds_the_scan_paths(true, None)]
fn dv_updated_files_are_checked_against_the_read_files(
    #[case] declare_scan_paths: bool,
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-with-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let scan = snapshot.clone().scan_builder().build()?;
    let mut files = ReadFiles::from_scan(&scan)?;
    if declare_scan_paths {
        for batch in scan_metadata(&engine, &scan)? {
            files = files.with_scan_metadata(&batch)?;
        }
    }
    let dv_key = scan_paths(&engine, &snapshot)?.swap_remove(0);
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)))
        .with_dv_updated_files([dv_key]);
    let view = conflict_view(&engine, &url, &snapshot)?;

    assert_check(check(&view, &txn), expected_error)
}

#[test]
fn reads_ignore_the_unselected_rows_of_a_remove_batch() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("basic_partitioned")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let scan = snapshot.clone().scan_builder().build()?;
    // Only the first file is removed. Its path is the only read path, so the other rows of the
    // batch must be skipped by the check.
    let mut read_batch = scan_metadata(&engine, &scan)?.swap_remove(0);
    read_batch.scan_files = first_selected_row(first_scan_batch(&engine, &snapshot)?)?;
    let files = ReadFiles::from_scan(&scan)?.with_scan_metadata(&read_batch)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Files(files)))
        .with_removed_files(&read_batch.scan_files)?;
    let view = conflict_view(&engine, &url, &snapshot)?;

    check(&view, &txn)?;
    Ok(())
}

#[rstest]
#[case::removes_files(false)]
#[case::updates_a_deletion_vector(true)]
fn nothing_scope_rejects_a_transaction_that_rewrites_files(
    #[case] update_deletion_vector: bool,
) -> delta_kernel::Result<()> {
    // GIVEN: T reads nothing, and it removes a file or updates a deletion vector.
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-with-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let batch = first_scan_batch(&engine, &snapshot)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_reads(Reads::new(ReadScope::Nothing));
    let txn = if update_deletion_vector {
        txn.with_dv_updated_files(scan_paths(&engine, &snapshot)?)
    } else {
        txn.with_removed_files(&batch)?
    };
    let view = conflict_view(&engine, &url, &snapshot)?;

    // WHEN: The transaction is checked against the view.
    // THEN: The check fails, because T must declare the files that it read.
    assert_check(
        check(&view, &txn),
        Some("must declare the files that it read"),
    )
}

#[rstest]
#[case::whole_table_for_a_blind_append(ReadScope::WholeTable, Some("must be ReadScope::Nothing"))]
#[case::nothing_for_a_blind_append(ReadScope::Nothing, None)]
fn blind_append_rejects_reads_other_than_nothing(
    #[case] scope: ReadScope,
    #[case] expected_error: Option<&str>,
) -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let view = conflict_view(&engine, &url, &snapshot)?;
    let txn = TxnInputs::new(&snapshot, UpdateTableOperation::Write)?
        .with_blind_append(true)
        .with_reads(Reads::new(scope));

    assert_check(check(&view, &txn), expected_error)
}
