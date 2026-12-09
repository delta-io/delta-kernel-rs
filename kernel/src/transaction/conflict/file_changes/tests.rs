use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use url::Url;

use super::{CHANGES_METADATA, CHANGES_PROTOCOL, IDENTITY_ONLY, changes_partitioning};
use crate::committer::FileSystemCommitter;
use crate::engine::sync::SyncEngine;
use crate::expressions::{MapToStructOptions, Scalar};
use crate::plans::PlanBuilder;
use crate::schema::{DataType, SchemaRef, StructField, StructType, schema_ref};
use crate::table_properties::COLUMN_MAPPING_MODE;
use crate::transaction::ConflictView;
use crate::transaction::conflict::tests::{
    CommitAnswer, TestCommitter, latest_snapshot, unlisted, write_raw_winners, write_txn,
};
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::unit_test_utils::copy_test_table;
use crate::unit_test_utils::plans::{execute_plan, json_rows};
use crate::{Engine, KernelError, Result, Snapshot};

// === Helpers ===

/// Creates a table with `schema` at version 0, partitioned by `partition_columns`.
fn create_table_partitioned_by(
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

/// Builds a transaction at version 0, writes `winners` from version 1, and conflicts the
/// transaction with them.
fn conflict_with(engine: &dyn Engine, url: &Url, winners: &[Vec<&str>]) -> Result<ConflictView> {
    let txn = write_txn(
        engine,
        &latest_snapshot(engine, url)?,
        Box::new(FileSystemCommitter::new()),
    )?;
    write_raw_winners(url, winners, "");
    Ok(txn.commit(engine)?.unwrap_conflicted())
}

/// The rows of the winner file changes of `conflicted`, as JSON with explicit nulls.
fn winner_rows(
    engine: &dyn Engine,
    conflicted: &ConflictView,
    options: &MapToStructOptions,
) -> Result<Vec<Value>> {
    rows_of(engine, conflicted.winner_file_changes(options)?)
}

/// The rows of a plan that the sync engine runs, as JSON, with explicit nulls.
fn rows_of(engine: &dyn Engine, plan: PlanBuilder) -> Result<Vec<Value>> {
    let batches = execute_plan(engine, plan.build()?)?;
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

/// An add of `a.parquet` in the partition `id=1, name=x` of a table with `id` and `name`.
fn partitioned_add() -> String {
    json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "1", "name": "x"}, "dataChange": true,
    }})
    .to_string()
}

// === winner_file_changes ===

#[test]
fn winner_file_changes_reads_partition_values_and_nulls_a_remove_without_them() -> Result<()> {
    // GIVEN: A partitioned table, and a winner that adds one file and removes another.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = json!({"add": {
        "path": "id=1/name=x/a.parquet", "partitionValues": {"id": "1", "name": "x"},
        "dataChange": true,
    }})
    .to_string();
    let remove =
        json!({"remove": {"path": "id=2/name=y/b.parquet", "dataChange": true}}).to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str(), remove.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The remove without partition values has a NULL partition.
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
    // GIVEN: An unpartitioned table, and a winner that adds and removes a file.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let conflicted = conflict_with(&engine, &url, &[vec![ADD_A, REMOVE_A]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The rows have no partition column.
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
    // GIVEN: A partitioned table, a winner that adds a file, and a later winner of the case.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = partitioned_add();
    let winners = [vec![add.as_str()], later_winner];
    let conflicted = conflict_with(&engine, &url, &winners)?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The partition of the file is NULL only when the later winner changes the layout.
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
    // GIVEN: A partitioned table, and winners that add a file, change the protocol and change
    // the metadata.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = partitioned_add();
    let winners = [vec![add.as_str()], vec![PROTOCOL], vec![METADATA]];
    let conflicted = conflict_with(&engine, &url, &winners)?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The file has one NULL partition, not one for each layout change.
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
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The partition struct uses the physical names.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": { &id: 1, &name: "x" }},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_parses_timestamp_partitions_in_the_declared_zone() -> Result<()> {
    // GIVEN: A table partitioned by `ts`, and a winner that adds a file with a timestamp value.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_timestamp_partitioned_table(&engine)?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"ts": "2024-01-01 00:00:00"}, "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]])?;

    // WHEN: The view lists the winner files, with the Los Angeles zone in the options.
    let options = MapToStructOptions::default().with_timestamp_timezone("America/Los_Angeles");
    let rows = winner_rows(&engine, &conflicted, &options)?;

    // THEN: The value is 2024-01-01 08:00 UTC, which is midnight in Los Angeles.
    assert_eq!(rows[0]["partition"]["ts"], json!("2024-01-01T08:00:00Z"));
    Ok(())
}

#[test]
fn winner_file_changes_reads_an_empty_integer_partition_value_as_null() -> Result<()> {
    // GIVEN: A partitioned table, and a winner that adds a file with an empty integer partition.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "", "name": "x"}, "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The empty value is a NULL field of the partition.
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
    let conflicted = conflict_with(&engine, &url, &[vec![add, remove]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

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
fn winner_file_changes_without_winners_is_unsupported() -> Result<()> {
    // GIVEN: A committer that cannot list the winners.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
    let committer = TestCommitter::new(CommitAnswer::Conflict, unlisted());
    let txn = write_txn(
        &engine,
        &latest_snapshot(&engine, &url)?,
        Box::new(committer),
    )?;
    let conflicted = txn.commit(&engine)?.unwrap_conflicted();

    // WHEN: The view plans the winner file changes.
    let error = conflicted
        .winner_file_changes(&MapToStructOptions::default())
        .unwrap_err();

    // THEN: Kernel refuses, because there are no winners to read.
    assert!(
        matches!(error.without_backtrace(), KernelError::Unsupported(_)),
        "unexpected error: {error}"
    );
    Ok(())
}

// === partition_schema ===

#[test]
fn partition_schema_is_the_physical_partition_fields() -> Result<()> {
    // GIVEN: A table partitioned by `id` and `name`, without column mapping.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none")?;
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]])?;

    // WHEN: The view reads its partition schema.
    let schema = conflicted.partition_schema();

    // THEN: The schema holds the partition fields with their logical types.
    assert_eq!(
        schema,
        Some(&StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("name", DataType::STRING),
        ])?)
    );
    Ok(())
}

// === Layout predicate ===

#[test]
fn rows_with_null_layout_flags_match_changes_partitioning() {
    // GIVEN: rows with NULL and with false or true layout flags
    let schema = std::sync::Arc::new(
        StructType::try_new([
            StructField::nullable(CHANGES_PROTOCOL, DataType::BOOLEAN),
            StructField::nullable(CHANGES_METADATA, DataType::BOOLEAN),
            StructField::nullable(IDENTITY_ONLY, DataType::BOOLEAN),
        ])
        .unwrap(),
    );
    let null = Scalar::Null(DataType::BOOLEAN);
    let rows = vec![
        vec![null.clone(), Scalar::from(false), null.clone()],
        vec![Scalar::from(false), null.clone(), null.clone()],
        vec![Scalar::from(false), Scalar::from(false), null],
        vec![Scalar::from(false), Scalar::from(true), Scalar::from(true)],
    ];
    let plan = PlanBuilder::values(schema, rows)
        .unwrap()
        .filter(changes_partitioning())
        .unwrap()
        .build()
        .unwrap();

    // WHEN: the filter keeps the rows that match the layout predicate
    let batches = execute_plan(&SyncEngine::new(), plan).unwrap();
    let expected = vec![
        json!({
            CHANGES_PROTOCOL: null,
            CHANGES_METADATA: false,
            IDENTITY_ONLY: null,
        }),
        json!({
            CHANGES_PROTOCOL: false,
            CHANGES_METADATA: null,
            IDENTITY_ONLY: null,
        }),
    ];

    // THEN: a NULL flag matches, and a row with no layout change does not
    assert_eq!(json_rows(&batches, true).unwrap(), expected);
}
