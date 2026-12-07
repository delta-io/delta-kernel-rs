use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use url::Url;

use super::declarative_file_change_plan;
use crate::arrow::array::{ArrayRef, StringArray};
use crate::arrow::record_batch::RecordBatch;
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_conversion::{TryIntoArrow as _, TryIntoKernel as _};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::engine_data::FilteredEngineData;
use crate::expressions::{Expression, col, lit};
use crate::plans::{Operation, PlanBuilder, PlanExecutor, RelationRef};
use crate::scan::PartitionValuesOptions;
use crate::schema::{DataType, SchemaRef, StructField, StructType, schema_ref};
use crate::table_properties::{COLUMN_MAPPING_MODE, IsolationLevel};
use crate::transaction::conflict::tests::{
    remove_all_files, scan_paths, update_first_dv, write_raw_winners,
};
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::test_utils::{TransactionTestHelper as _, dummy_add_file};
use crate::transaction::{
    ConflictedTransaction, Declarative, ReadFiles, ReadScope, Reads, Transaction,
    UpdateTableOperation,
};
use crate::unit_test_utils::plans::{execute_plan, json_rows};
use crate::unit_test_utils::{
    assert_result_error_with_message, copy_test_table, nullable_add_files,
};
use crate::{Engine, KernelError, KernelResult, Result, Snapshot, Version};

// === Helpers ===

/// Creates a table with `schema` at version 0, partitioned by `partition_columns`.
pub(super) fn create_table_partitioned_by(
    engine: &dyn Engine,
    schema: SchemaRef,
    partition_columns: &[&str],
    column_mapping: &str,
) -> Result<(Url, TempDir)> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    create_table(url.as_str(), schema, "test-engine", true)
        .with_table_properties([(COLUMN_MAPPING_MODE, column_mapping)])
        .with_data_layout(DataLayout::partitioned(partition_columns.iter().copied()))
        .build(engine, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
        .unwrap_committed();
    Ok((url, tempdir))
}

/// A table with `id`, `name` and `v`, partitioned by `id` and `name`, at version 0.
fn create_partitioned_table(engine: &dyn Engine, column_mapping: &str) -> Result<(Url, TempDir)> {
    let schema =
        schema_ref! { nullable "id": INTEGER, nullable "name": STRING, nullable "v": LONG };
    create_table_partitioned_by(engine, schema, &["id", "name"], column_mapping)
}

/// A table partitioned by a `TIMESTAMP` column `ts`, at version 0.
fn create_timestamp_partitioned_table(engine: &dyn Engine) -> Result<(Url, TempDir)> {
    let schema = schema_ref! { nullable "ts": TIMESTAMP, nullable "v": LONG };
    create_table_partitioned_by(engine, schema, &["ts"], "none")
}

/// Builds a transaction at the latest version, writes `winners` after it, and commits the
/// transaction into the conflict.
fn conflict_with(
    engine: &dyn Engine,
    url: &Url,
    winners: &[Vec<&str>],
    stage: impl FnOnce(&mut Transaction) -> Result<()>,
) -> Result<ConflictedTransaction> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, Box::new(FileSystemCommitter::new()))?;
    stage(&mut txn)?;
    write_raw_winners(url, winners, "");
    Ok(txn.commit(engine)?.unwrap_conflicted())
}

/// Writes the raw `action` line as the commit file of `version`.
fn write_winner_at(url: &Url, version: Version, action: &str) {
    let log_dir = url.to_file_path().unwrap().join("_delta_log");
    std::fs::write(log_dir.join(format!("{version:020}.json")), action).unwrap();
}

/// The rows of a plan that the sync engine runs, as JSON, with explicit nulls.
fn rows_of(engine: &dyn Engine, plan: PlanBuilder) -> Result<Vec<Value>> {
    let batches = execute_plan(engine, plan.build()?)?;
    Ok(json_rows(&batches, true)?)
}

/// The rows of a plan that a scoped executor runs, as JSON, with explicit nulls.
fn scoped_rows(executor: &ScopedSyncPlanExecutor, plan: PlanBuilder) -> Result<Vec<Value>> {
    let batches = executor
        .execute_op(Operation::QueryPlan(plan.build()?))?
        .into_data()?
        .map(|data| data?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(json_rows(&batches, true)?)
}

/// The expected rows of a plan, in the order that `json_rows` returns.
fn expected(rows: Value) -> Vec<Value> {
    let mut rows = rows.as_array().unwrap().clone();
    rows.iter_mut().for_each(Value::sort_all_objects);
    rows.sort_by_cached_key(Value::to_string);
    rows
}

const BLIND_APPEND_INFO: &str = r#"{"commitInfo":{"operation":"WRITE","isBlindAppend":true}}"#;
const ADD_A: &str = r#"{"add":{"path":"a.parquet","partitionValues":{},"dataChange":true}}"#;
const REMOVE_A: &str = r#"{"remove":{"path":"a.parquet","dataChange":true}}"#;
const PROTOCOL: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
const METADATA: &str = r#"{"metaData":{"id":"other"}}"#;
const IDENTITY_TAG_INFO: &str =
    r#"{"commitInfo":{"operation":"WRITE","tags":{"delta.identity.schemaUpdate":"true"}}}"#;
const IDENTITY_TAG_UPPER_INFO: &str =
    r#"{"commitInfo":{"operation":"WRITE","tags":{"delta.identity.schemaUpdate":"TRUE"}}}"#;
const MANIFEST: &str = r#"{"checkpoint":[{"checkpointMetadata":{"version":1}}]}"#;

/// An add of `a.parquet` in the partition `id=1, name=x` of a table with `id` and `name`.
fn partitioned_add() -> String {
    json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "1", "name": "x"}, "dataChange": true,
    }})
    .to_string()
}

// === winner_commits ===

#[test]
fn winner_commits_describes_each_winner() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let winners = [
        vec![BLIND_APPEND_INFO, ADD_A],
        vec![],
        vec![BLIND_APPEND_INFO, BLIND_APPEND_INFO],
        vec![PROTOCOL, METADATA, IDENTITY_TAG_INFO],
        vec![MANIFEST],
    ];
    // GIVEN: Five winners that cover each kind of action, and a winner with no action.
    let conflicted = conflict_with(&engine, &url, &winners, |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let view = conflicted.conflict_view(&winners)?;

    // WHEN: The view lists one row for each winner.
    let rows = rows_of(&engine, view.winner_commits()?)?;

    // THEN: Each row counts the actions of its winner.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "operation": "WRITE", "is_blind_append": true, "commit_info_count": 1,
             "action_count": 2, "changes_protocol": false, "changes_metadata": false,
             "identity_only_metadata_update": false, "is_manifest_commit": false},
            {"version": 2, "operation": null, "is_blind_append": false, "commit_info_count": 0,
             "action_count": 0, "changes_protocol": false, "changes_metadata": false,
             "identity_only_metadata_update": false, "is_manifest_commit": false},
            {"version": 3, "operation": "WRITE", "is_blind_append": true, "commit_info_count": 2,
             "action_count": 2, "changes_protocol": false, "changes_metadata": false,
             "identity_only_metadata_update": false, "is_manifest_commit": false},
            {"version": 4, "operation": "WRITE", "is_blind_append": false, "commit_info_count": 1,
             "action_count": 3, "changes_protocol": true, "changes_metadata": true,
             "identity_only_metadata_update": true, "is_manifest_commit": false},
            {"version": 5, "operation": null, "is_blind_append": false, "commit_info_count": 0,
             "action_count": 1, "changes_protocol": false, "changes_metadata": false,
             "identity_only_metadata_update": false, "is_manifest_commit": true},
        ]))
    );
    Ok(())
}

#[rstest]
#[case::exact_tag_with_metadata(vec![METADATA, IDENTITY_TAG_INFO], true)]
#[case::upper_case_tag_is_not_identity(vec![METADATA, IDENTITY_TAG_UPPER_INFO], false)]
#[case::tag_without_metadata_is_not_identity(vec![IDENTITY_TAG_INFO], false)]
fn winner_commits_identity_only_needs_the_exact_tag_and_metadata(
    #[case] winner: Vec<&str>,
    #[case] identity_only: bool,
) -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let conflicted = conflict_with(&engine, &url, &[winner], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_commits()?,
    )?;

    assert_eq!(
        rows[0]["identity_only_metadata_update"],
        json!(identity_only)
    );
    Ok(())
}

// === winner_file_changes ===

#[test]
fn winner_file_changes_reads_partition_values_and_nulls_a_remove_without_them() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = json!({"add": {
        "path": "id=1/name=x/a.parquet", "partitionValues": {"id": "1", "name": "x"},
        "dataChange": true,
    }})
    .to_string();
    let remove =
        json!({"remove": {"path": "id=2/name=y/b.parquet", "dataChange": true}}).to_string();
    let conflicted = conflict_with(
        &engine,
        &url,
        &[vec![add.as_str(), remove.as_str()]],
        |_| Ok(()),
    )?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "id=1/name=x/a.parquet", "data_change": true,
             "partition": {"id": 1, "name": "x"}},
            {"version": 1, "kind": "remove", "path": "id=2/name=y/b.parquet", "data_change": true,
             "partition": null},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_omits_partition_on_an_unpartitioned_table() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let conflicted = conflict_with(&engine, &url, &[vec![ADD_A, REMOVE_A]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true},
            {"version": 1, "kind": "remove", "path": "a.parquet", "data_change": true},
        ]))
    );
    Ok(())
}

#[rstest]
#[case::identity_only_metadata_keeps_partitions(
    vec![METADATA, IDENTITY_TAG_INFO],
    json!({"id": 1, "name": "x"})
)]
#[case::other_metadata_nulls_partitions(vec![METADATA], Value::Null)]
#[case::protocol_nulls_partitions(vec![PROTOCOL], Value::Null)]
#[case::no_schema_change_keeps_partitions(vec![BLIND_APPEND_INFO], json!({"id": 1, "name": "x"}))]
fn winner_file_changes_layout_change_nulls_partitions(
    #[case] later_winner: Vec<&str>,
    #[case] partition: Value,
) -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = partitioned_add();
    let winners = [vec![add.as_str()], later_winner];
    let conflicted = conflict_with(&engine, &url, &winners, |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": partition},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_gives_each_row_one_null_partition_for_two_layout_changes() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = partitioned_add();
    let winners = [vec![add.as_str()], vec![PROTOCOL], vec![METADATA]];
    let conflicted = conflict_with(&engine, &url, &winners, |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": null},
        ]))
    );
    Ok(())
}

#[rstest]
#[case::column_mapping_name("name")]
#[case::no_column_mapping("none")]
fn winner_file_changes_names_partition_fields_by_physical_name(
    #[case] column_mapping: &str,
) -> Result<()> {
    // GIVEN: A partitioned table with column mapping, and a winner that adds one file.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, column_mapping)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut physical = snapshot.table_configuration().physical_partition_columns();
    let (id, name) = (physical.next().unwrap(), physical.next().unwrap());
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": { &id: "1", &name: "x" }, "dataChange": true,
    }})
    .to_string();

    // WHEN: The view lists the winner files, and a scan predicates on the logical `id`.
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Some(Arc::new(col!("id").eq(lit(1)))))
        .build()?;
    let files = ReadFiles::from_scan(&scan, vec![])?;

    // THEN: The partition struct and the predicate both use the physical names.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": { &id: 1, &name: "x" }},
        ]))
    );
    assert_eq!(
        files.partition_predicate().map(|p| p.as_ref().clone()),
        Some(Expression::column([id]).eq(lit(1))),
    );
    Ok(())
}

#[test]
fn winner_file_changes_parses_timestamp_partitions_in_the_declared_zone() -> Result<()> {
    // GIVEN: A table partitioned by `ts`, and a scan that declares the Los Angeles zone.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_timestamp_partitioned_table(&engine)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let options =
        PartitionValuesOptions::string_map_only().with_timestamp_timezone("America/Los_Angeles");
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_partition_values(options)
        .build()?;
    let files = ReadFiles::from_scan(&scan, vec![])?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"ts": "2024-01-01 00:00:00"}, "dataChange": true,
    }})
    .to_string();

    // WHEN: A winner adds the file, and the view lists the winner files.
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]], |txn| {
        Ok(txn.set_reads(Reads::new(ReadScope::Files(files.clone())))?)
    })?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    // THEN: The value is 2024-01-01 08:00 UTC, which is midnight in Los Angeles.
    assert_eq!(rows[0]["partition"]["ts"], json!("2024-01-01T08:00:00Z"));
    Ok(())
}

#[test]
fn winner_file_changes_reads_an_empty_integer_partition_value_as_null() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "", "name": "x"}, "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": {"id": null, "name": "x"}},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_gives_null_path_and_data_change_when_the_fields_are_missing() -> Result<()> {
    // GIVEN: A winner with an `add` without `dataChange`, and a `remove` without `path`.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let add = r#"{"add":{"path":"a.parquet","partitionValues":{}}}"#;
    let remove = r#"{"remove":{"dataChange":true}}"#;
    let conflicted = conflict_with(&engine, &url, &[vec![add, remove]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    // WHEN: The view lists the winner files.
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.winner_file_changes()?,
    )?;

    // THEN: Each missing field is NULL in its row.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": null},
            {"version": 1, "kind": "remove", "path": null, "data_change": true},
        ]))
    );
    Ok(())
}

#[test]
fn partition_schema_is_the_physical_partition_fields() -> Result<()> {
    // GIVEN: A table partitioned by `id` and `name`, without column mapping.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    // WHEN: The view reads its partition schema.
    let view = conflicted.conflict_view(&winners)?;

    // THEN: The schema holds the partition fields with their logical types.
    assert_eq!(
        view.partition_schema(),
        Some(&StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("name", DataType::STRING),
        ])?)
    );
    Ok(())
}

// === winner_domain_changes and winner_app_ids ===

#[test]
fn winner_domain_changes_and_app_ids_list_each_action() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let domain = r#"{"domainMetadata":{"domain":"d1","configuration":"{}","removed":false}}"#;
    let removed = r#"{"domainMetadata":{"domain":"d2","configuration":"{}","removed":true}}"#;
    let txn = r#"{"txn":{"appId":"app","version":1}}"#;
    let conflicted = conflict_with(&engine, &url, &[vec![domain, removed, txn]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let view = conflicted.conflict_view(&winners)?;

    let domains = rows_of(&engine, view.winner_domain_changes()?)?;
    let app_ids = rows_of(&engine, view.winner_app_ids()?)?;

    assert_eq!(
        domains,
        expected(json!([
            {"version": 1, "domain": "d1", "removed": false},
            {"version": 1, "domain": "d2", "removed": true},
        ]))
    );
    assert_eq!(app_ids, expected(json!([{"version": 1, "app_id": "app"}])));
    Ok(())
}

#[test]
fn winner_domain_changes_treats_a_missing_removed_flag_as_a_removal() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let domain = r#"{"domainMetadata":{"domain":"d1","configuration":"{}"}}"#;
    let conflicted = conflict_with(&engine, &url, &[vec![domain]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let rows = rows_of(
        &engine,
        conflicted
            .conflict_view(&winners)?
            .winner_domain_changes()?,
    )?;

    assert_eq!(
        rows,
        expected(json!([{"version": 1, "domain": "d1", "removed": true}]))
    );
    Ok(())
}

#[test]
fn winner_domain_and_app_id_rows_are_null_without_their_fields() -> Result<()> {
    // GIVEN: A winner with a `domainMetadata` without `domain`, and a `txn` without `appId`.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let domain = r#"{"domainMetadata":{"configuration":"{}","removed":false}}"#;
    let txn = r#"{"txn":{"version":1}}"#;
    let conflicted = conflict_with(&engine, &url, &[vec![domain, txn]], |_| Ok(()))?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let view = conflicted.conflict_view(&winners)?;

    // WHEN: The view lists the domains and the app IDs.
    let domains = rows_of(&engine, view.winner_domain_changes()?)?;
    let app_ids = rows_of(&engine, view.winner_app_ids()?)?;

    // THEN: The missing fields are NULL.
    assert_eq!(
        domains,
        expected(json!([{"version": 1, "domain": null, "removed": false}]))
    );
    assert_eq!(app_ids, expected(json!([{"version": 1, "app_id": null}])));
    Ok(())
}

// === txn_file_changes and txn_read_files ===

#[test]
fn txn_file_changes_lists_staged_removes_and_adds() -> Result<()> {
    // GIVEN: T removes every file of the table and adds `extra.parquet`.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let paths = scan_paths(&engine, &Snapshot::builder_for(url.clone()).build(&engine)?)?;
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]], |txn| {
        remove_all_files(&engine, txn)?;
        let add = nullable_add_files(&["extra.parquet"]);
        txn.add_files(Box::new(ArrowEngineData::new(add)));
        Ok(())
    })?;
    let winners = conflicted.get_winning_commits(&engine)?;

    // WHEN: The view lists the staged file actions.
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.txn_file_changes()?,
    )?;

    // THEN: Each removed path and the added path appear.
    let mut expected_rows: Vec<Value> = paths
        .iter()
        .map(|path| json!({"path": path, "kind": "remove"}))
        .collect();
    expected_rows.push(json!({"path": "extra.parquet", "kind": "add"}));
    assert_eq!(rows, expected(Value::Array(expected_rows)));
    Ok(())
}

#[test]
fn txn_file_changes_lists_only_the_selected_rows_of_each_action() -> Result<()> {
    // GIVEN: A deletion-vector table with one file. T stages a remove batch whose only row is not
    // selected, a deletion-vector update of that file, and two adds. A winner takes version 2.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-with-dv-small")?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let paths = scan_paths(&engine, &snapshot)?;
    let scan = snapshot.clone().scan_builder().build()?;
    let (data, _) = scan
        .scan_metadata(&engine)?
        .next()
        .unwrap()?
        .scan_files
        .into_parts();
    let selection = vec![false; data.len()];
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;

    // WHEN: T stages the actions, and the view lists the staged file actions.
    txn.remove_files(FilteredEngineData::try_new(data, selection)?);
    update_first_dv(&engine, &mut txn)?;
    let add = nullable_add_files(&["extra1.parquet", "extra2.parquet"]);
    txn.add_files(Box::new(ArrowEngineData::new(add)));
    write_winner_at(&url, 2, BLIND_APPEND_INFO);
    let conflicted = txn.commit(&engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(&engine)?;
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.txn_file_changes()?,
    )?;

    // THEN: The unselected remove does not appear. Only the deletion-vector update of the file
    // and the two adds appear.
    assert_eq!(
        rows,
        expected(json!([
            {"path": paths[0], "kind": "dv_update"},
            {"path": "extra1.parquet", "kind": "add"},
            {"path": "extra2.parquet", "kind": "add"},
        ]))
    );
    Ok(())
}

#[test]
fn txn_file_changes_lists_only_the_selected_remove_row() -> Result<()> {
    // GIVEN: A table with at least two files. T selects the remove row of the first file only.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("parsed-stats")?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let paths = scan_paths(&engine, &snapshot)?;
    assert!(paths.len() >= 2);
    let next_version = snapshot.version() + 1;
    let scan = snapshot.clone().scan_builder().build()?;
    let (data, _) = scan
        .scan_metadata(&engine)?
        .next()
        .unwrap()?
        .scan_files
        .into_parts();
    let mut selection = vec![false; data.len()];
    selection[0] = true;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.remove_files(FilteredEngineData::try_new(data, selection)?);
    write_winner_at(&url, next_version, BLIND_APPEND_INFO);

    // WHEN: The view lists the staged file actions.
    let conflicted = txn.commit(&engine)?.unwrap_conflicted();
    let winners = conflicted.get_winning_commits(&engine)?;
    let rows = rows_of(
        &engine,
        conflicted.conflict_view(&winners)?.txn_file_changes()?,
    )?;

    // THEN: Only the selected path appears.
    assert_eq!(
        rows,
        expected(json!([{"path": paths[0], "kind": "remove"}]))
    );
    Ok(())
}

#[test]
fn declarative_conflict_view_reads_staged_relations_on_the_executor() -> Result<()> {
    // GIVEN: A declarative transaction that removes every file and adds `extra.parquet` by
    // relation. A winner commits after the read version.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let executor = SyncPlanExecutor::default().get_scoped();
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let paths = scan_paths(&engine, &snapshot)?;
    let mut txn = Declarative::default().build_txn(
        snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true),
        &engine,
        Box::new(FileSystemCommitter::new()),
    )?;
    let scan = snapshot.clone().scan_builder().build()?;
    for metadata in scan.scan_metadata(&engine)? {
        let batch = metadata?
            .scan_files
            .apply_selection_vector()?
            .try_into_record_batch()?;
        let schema: StructType = batch
            .schema()
            .try_into_kernel()
            .map_err(KernelError::from)?;
        txn.remove_files_ref(executor.create_ref("removes", Arc::new(schema), batch)?)?;
    }
    let add = dummy_add_file(&txn)?;
    let add_schema: StructType = add.schema().try_into_kernel().map_err(KernelError::from)?;
    txn.add_files_ref(executor.create_ref("adds", Arc::new(add_schema), add)?)?;
    write_raw_winners(&url, &[vec![BLIND_APPEND_INFO]], "");

    // WHEN: T commits with the executor, and the view runs on the same executor.
    let conflicted = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_conflicted();
    let winners = conflicted.get_winning_commits(&engine)?;
    let view = conflicted.conflict_view(&winners)?;
    let commits = scoped_rows(&executor, view.winner_commits()?)?;
    let staged = scoped_rows(&executor, view.txn_file_changes()?)?;

    // THEN: The winner row and the staged rows match the relations.
    assert_eq!(
        commits,
        expected(json!([
            {"version": 1, "operation": "WRITE", "is_blind_append": true, "commit_info_count": 1,
             "action_count": 1, "changes_protocol": false, "changes_metadata": false,
             "identity_only_metadata_update": false, "is_manifest_commit": false},
        ]))
    );
    let mut expected_rows: Vec<Value> = paths
        .iter()
        .map(|path| json!({"path": path, "kind": "remove"}))
        .collect();
    expected_rows.push(json!({"path": "dummy", "kind": "add"}));
    assert_eq!(staged, expected(Value::Array(expected_rows)));
    Ok(())
}

#[rstest]
#[case::whole_table(ReadScope::WholeTable)]
#[case::nothing(ReadScope::Nothing)]
fn txn_read_files_is_none_unless_the_read_scope_lists_files(
    #[case] scope: ReadScope,
) -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]], |txn| {
        Ok(txn.set_reads(Reads::new(scope.clone()))?)
    })?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let view = conflicted.conflict_view(&winners)?;

    assert!(view.txn_read_files()?.is_none());
    Ok(())
}

#[rstest]
#[case::duplicates_are_kept(vec!["a.parquet", "a.parquet"])]
#[case::empty_list_is_a_relation(vec![])]
fn txn_read_files_lists_each_path_of_a_files_scope(#[case] paths: Vec<&str>) -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let schema: SchemaRef = Arc::new(StructType::try_new(Vec::<StructField>::new())?);
    let read_files = ReadFiles::new(
        paths.iter().map(|path| path.to_string()).collect(),
        schema,
        0,
        url.clone(),
    );
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]], |txn| {
        Ok(txn.set_reads(Reads::new(ReadScope::Files(read_files.clone())))?)
    })?;
    let winners = conflicted.get_winning_commits(&engine)?;
    let view = conflicted.conflict_view(&winners)?;
    let plan = view
        .txn_read_files()?
        .expect("a files scope has read files");

    let rows = rows_of(&engine, plan)?;

    assert_eq!(
        rows,
        expected(json!(
            paths
                .iter()
                .map(|path| json!({"path": path}))
                .collect::<Vec<_>>()
        ))
    );
    Ok(())
}

// === txn and reads ===

#[test]
fn view_returns_the_facts_and_reads_of_the_transaction() -> Result<()> {
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let reads = Reads::new(ReadScope::WholeTable).with_app_ids(["app"]);
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]], |txn| {
        Ok(txn.set_reads(reads.clone())?)
    })?;
    let winners = conflicted.get_winning_commits(&engine)?;

    let view = conflicted.conflict_view(&winners)?;

    assert_eq!(view.reads(), &reads);
    assert_eq!(view.txn().read_version(), 0);
    assert_eq!(view.txn().isolation_level(), IsolationLevel::Serializable);
    assert!(view.txn().written_app_ids().is_empty());
    Ok(())
}

// === conflict_view errors ===

#[test]
fn conflict_view_rejects_a_conflict_version_that_skips_the_read_version() -> Result<()> {
    // GIVEN: T reads version 0 and conflicts at version 1. The conflict version is then set to 2,
    // which the commit path never reports. Versions 1 and 2 hold winners.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    write_winner_at(&url, 1, BLIND_APPEND_INFO);
    write_winner_at(&url, 2, BLIND_APPEND_INFO);
    let conflicted = txn.commit(&engine)?.unwrap_conflicted();
    let skipped = ConflictedTransaction {
        transaction: conflicted.transaction,
        conflict_version: 2,
    };
    let winners = skipped.get_winning_commits(&engine)?;

    // WHEN / THEN: The view rejects the conflict version that does not follow the read version.
    assert_result_error_with_message(
        skipped.conflict_view(&winners),
        "does not follow read version",
    );
    Ok(())
}

#[test]
fn conflict_view_rejects_winners_that_start_at_another_version() -> Result<()> {
    // GIVEN: T reads version 0 and conflicts at version 1. The winners start at version 2.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let first = Snapshot::builder_for(url.clone())
        .build(&engine)?
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    write_winner_at(&url, 1, BLIND_APPEND_INFO);
    let conflicted = first.commit(&engine)?.unwrap_conflicted();
    let later = Snapshot::builder_for(url.clone())
        .build(&engine)?
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    write_winner_at(&url, 2, BLIND_APPEND_INFO);
    let winners = later
        .commit(&engine)?
        .unwrap_conflicted()
        .get_winning_commits(&engine)?;

    // WHEN / THEN: The view rejects the winners.
    let error = conflicted.conflict_view(&winners).err();
    assert!(
        matches!(
            error.as_ref().map(KernelError::without_backtrace),
            Some(KernelError::InvalidTransactionState(_))
        ),
        "unexpected error: {error:?}"
    );
    Ok(())
}

// === Declarative file changes ===

/// Stages one `path` column, in a relation of the scoped executor. A `None` row has a NULL path.
fn path_relation(
    executor: &ScopedSyncPlanExecutor,
    name: &str,
    paths: Vec<Option<&str>>,
) -> Result<RelationRef> {
    let schema = schema_ref! { nullable "path": STRING };
    let arrow_schema = schema
        .as_ref()
        .try_into_arrow()
        .map_err(KernelError::from)?;
    let array = Arc::new(StringArray::from(paths)) as ArrayRef;
    let batch =
        RecordBatch::try_new(Arc::new(arrow_schema), vec![array]).map_err(KernelError::from)?;
    Ok(executor.create_ref(name, schema, batch)?)
}

#[rstest]
#[case::each_staged_relation(
    vec![Some("b.parquet")],
    vec![Some("a.parquet")],
    json!([{"path": "a.parquet", "kind": "remove"}, {"path": "b.parquet", "kind": "add"}])
)]
#[case::null_path_is_kept(vec![None], vec![], json!([{"path": null, "kind": "add"}]))]
fn declarative_file_changes_list_each_staged_path(
    #[case] adds: Vec<Option<&str>>,
    #[case] removes: Vec<Option<&str>>,
    #[case] expected_rows: Value,
) -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let staged = Declarative {
        add_files: vec![path_relation(&executor, "adds", adds)?],
        remove_files: vec![path_relation(&executor, "removes", removes)?],
        dv_updates: vec![],
    };

    let rows = scoped_rows(&executor, declarative_file_change_plan(&staged)?)?;

    assert_eq!(rows, expected(expected_rows));
    Ok(())
}

#[test]
fn declarative_file_changes_are_empty_without_staged_relations() -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();

    let rows = scoped_rows(
        &executor,
        declarative_file_change_plan(&Declarative::default())?,
    )?;

    assert!(rows.is_empty());
    Ok(())
}

#[test]
fn declarative_file_changes_reject_deletion_vector_updates() -> Result<()> {
    let relation = RelationRef::new("dvs", schema_ref! { nullable "path": STRING });
    let staged = Declarative {
        add_files: vec![],
        remove_files: vec![],
        dv_updates: vec![(relation.clone(), relation)],
    };

    assert_result_error_with_message(
        declarative_file_change_plan(&staged),
        "deletion-vector updates",
    );
    Ok(())
}
