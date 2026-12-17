use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use url::Url;

use super::layout_changing_predicate;
use crate::committer::FileSystemCommitter;
use crate::engine::sync::SyncEngine;
use crate::expressions::{MapToStructOptions, Scalar};
use crate::plans::PlanBuilder;
use crate::schema::{DataType, SchemaRef, StructField, StructType, schema_ref};
use crate::table_properties::COLUMN_MAPPING_MODE;
use crate::transaction::ConflictView;
use crate::transaction::conflict::test_utils::{
    copy_small_table, latest_snapshot, write_commit_text, write_txn,
};
use crate::transaction::create_table::create_table;
use crate::transaction::data_layout::DataLayout;
use crate::unit_test_utils::plans::{execute_plan, json_rows};
use crate::{Engine, KernelError, Result, Snapshot, Version};

// === Helpers ===

/// Creates a table with `schema` at version 0, partitioned by `partition_columns`.
fn create_table_partitioned_by(
    engine: &dyn Engine,
    schema: SchemaRef,
    partition_columns: &[&str],
    column_mapping: &str,
) -> Result<(Url, TempDir)> {
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let table_path = std::fs::canonicalize(tempdir.path()).map_err(KernelError::from)?;
    let url = Url::from_directory_path(table_path).unwrap();
    create_table(
        url.as_str(),
        schema,
        "test-engine",
        true, /* data_change */
    )
    .with_table_properties([(COLUMN_MAPPING_MODE, column_mapping)])
    .with_data_layout(DataLayout::partitioned(partition_columns.iter().copied()))
    .build(engine)?
    .commit(engine, &FileSystemCommitter::new())?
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
    create_table_partitioned_by(engine, schema, &["ts"], "none" /* column_mapping */)
}

/// Builds a transaction at version 0, writes `winners` from version 1, and conflicts the
/// transaction with them.
fn conflict_with(engine: &dyn Engine, url: &Url, winners: &[Vec<&str>]) -> Result<ConflictView> {
    let txn = write_txn(engine, &latest_snapshot(engine, url)?)?;
    let log = url.to_file_path().unwrap().join("_delta_log");
    for (index, lines) in winners.iter().enumerate() {
        write_commit_text(&log, index as Version + 1, &lines.join("\n"))?;
    }
    Ok(txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted())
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
    Ok(json_rows(&batches, true /* explicit_nulls */)?)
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
const IDENTITY_TAG_INFO: &str =
    r#"{"commitInfo":{"operation":"WRITE","tags":{"delta.identity.schemaUpdate":"true"}}}"#;
/// A `metaData` action with the partition column `id` only.
const METADATA_PARTITIONED_BY_ID: &str = concat!(
    r#"{"metaData":{"id":"other","format":{"provider":"parquet","options":{}},"#,
    r#""schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":["id"],"#,
    r#""configuration":{}}}"#,
);

/// A `metaData` action with no partition columns.
fn metadata_action() -> String {
    json!({"metaData": {
        "id": "other", "format": {"provider": "parquet", "options": {}},
        "schemaString": "{\"type\":\"struct\",\"fields\":[]}", "partitionColumns": [],
        "configuration": {},
    }})
    .to_string()
}

/// A `metaData` action that keeps the partition columns `id` and `name` of the table.
fn metadata_keeping_partitions() -> String {
    json!({"metaData": {
        "id": "other", "format": {"provider": "parquet", "options": {}},
        "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
        "partitionColumns": ["id", "name"], "configuration": {},
    }})
    .to_string()
}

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
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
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
fn winner_file_changes_reads_partition_values_of_a_remove() -> Result<()> {
    // GIVEN: A partitioned table, and a winner that removes a file with partition values.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let remove = json!({"remove": {
        "path": "id=2/name=y/b.parquet", "partitionValues": {"id": "2", "name": "y"},
        "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![remove.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The remove has its partition values.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "remove", "path": "id=2/name=y/b.parquet", "data_change": true,
             "partition": {"id": 2, "name": "y"}},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_omits_partition_on_an_unpartitioned_table() -> Result<()> {
    // GIVEN: An unpartitioned table, and a winner that adds and removes a file.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_small_table()?;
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
    vec![metadata_keeping_partitions(), IDENTITY_TAG_INFO.into()],
    json!({"id": 1, "name": "x"})
)]
#[case::identity_only_metadata_changing_partition_columns_keeps_partitions(
    vec![METADATA_PARTITIONED_BY_ID.into(), IDENTITY_TAG_INFO.into()],
    json!({"id": 1, "name": "x"})
)]
#[case::other_metadata_nulls_partitions(vec![metadata_action()], Value::Null)]
#[case::protocol_nulls_partitions(vec![PROTOCOL.into()], Value::Null)]
#[case::manifest_commit_nulls_partitions(
    vec![r#"{"checkpoint":[{"checkpointMetadata":{"version":1}}]}"#.into()],
    Value::Null
)]
#[case::malformed_commit_nulls_partitions(
    vec![BLIND_APPEND_INFO.into(), BLIND_APPEND_INFO.into()],
    Value::Null
)]
#[case::no_schema_change_keeps_partitions(
    vec![BLIND_APPEND_INFO.into()],
    json!({"id": 1, "name": "x"})
)]
fn winner_file_changes_partition_depends_on_the_later_winner(
    #[case] later_winner: Vec<String>,
    #[case] partition: Value,
) -> Result<()> {
    // GIVEN: A partitioned table, a winner that adds a file, and a later winner of the case.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let add = partitioned_add();
    let later: Vec<&str> = later_winner.iter().map(String::as_str).collect();
    let winners = [vec![add.as_str()], later];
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
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let add = partitioned_add();
    let metadata = metadata_action();
    let winners = [vec![add.as_str()], vec![PROTOCOL], vec![metadata.as_str()]];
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
    // GIVEN: A partitioned table with the column mapping mode of the case, and a winner that adds
    // one file.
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
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": {"ts": "2024-01-01T08:00:00Z"}},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_reads_an_empty_integer_partition_value_as_null() -> Result<()> {
    // GIVEN: A partitioned table, and a winner that adds a file with an empty integer partition.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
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
fn winner_file_changes_fails_on_an_unparseable_integer_partition_value() -> Result<()> {
    // GIVEN: A partitioned table, and a winner that adds a file with the partition value "abc"
    // for the INTEGER column `id`.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "abc", "name": "x"}, "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]])?;

    // WHEN: The view lists the winner files.
    let error = winner_rows(&engine, &conflicted, &MapToStructOptions::default())
        .expect_err("expected a parse error");

    // THEN: The read fails with a parse error.
    assert!(
        matches!(
            &error,
            crate::Error::Kernel(source)
                if matches!(source.without_backtrace(), KernelError::ParseError(..))
        ),
        "unexpected error: {error}"
    );
    Ok(())
}

#[test]
fn winner_file_changes_gives_a_null_field_for_a_partition_key_the_add_omits() -> Result<()> {
    // GIVEN: A partitioned table, and a winner whose add has the partition value of `id` only.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let add = json!({"add": {
        "path": "a.parquet", "partitionValues": {"id": "1"}, "dataChange": true,
    }})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![add.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The partition keeps the value of `id`, and `name` is NULL.
    assert_eq!(
        rows,
        expected(json!([
            {"version": 1, "kind": "add", "path": "a.parquet", "data_change": true,
             "partition": {"id": 1, "name": null}},
        ]))
    );
    Ok(())
}

#[test]
fn winner_file_changes_gives_null_path_and_data_change_when_the_fields_are_missing() -> Result<()> {
    // GIVEN: A winner with an `add` without `dataChange`, and a `remove` without `path`.
    let engine = SyncEngine::new();
    let (url, _tempdir) = copy_small_table()?;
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
fn winner_file_changes_gives_no_rows_for_a_manifest_commit() -> Result<()> {
    // GIVEN: A partitioned table, and a manifest-commit winner whose add is inside its checkpoint.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let manifest = json!({"checkpoint": [
        {"checkpointMetadata": {"version": 1}},
        {"add": {
            "path": "id=1/name=x/a.parquet", "partitionValues": {"id": "1", "name": "x"},
            "dataChange": true,
        }},
    ]})
    .to_string();
    let conflicted = conflict_with(&engine, &url, &[vec![manifest.as_str()]])?;

    // WHEN: The view lists the winner files.
    let rows = winner_rows(&engine, &conflicted, &MapToStructOptions::default())?;

    // THEN: The relation has no row, because it reads only top-level actions.
    assert_eq!(rows, expected(json!([])));
    Ok(())
}

// === partition_schema ===

#[test]
fn partition_schema_is_the_physical_partition_fields() -> Result<()> {
    // GIVEN: A table partitioned by `id` and `name`, without column mapping.
    let engine = SyncEngine::new();
    let (url, _tempdir) = create_partitioned_table(&engine, "none" /* column_mapping */)?;
    let conflicted = conflict_with(&engine, &url, &[vec![BLIND_APPEND_INFO]])?;

    // WHEN: The view reads its partition schema.
    let schema = conflicted.partition_schema()?;

    // THEN: The schema holds the partition fields with their logical types.
    assert_eq!(
        schema,
        Some(StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("name", DataType::STRING),
        ])?)
    );
    Ok(())
}

// === layout_changing_predicate ===

#[rstest]
#[case::null_manifest_commit(None, Some(false), 1)]
#[case::null_malformed(Some(false), None, 1)]
#[case::known_false_flags(Some(false), Some(false), 0)]
fn layout_changing_predicate_keeps_a_winner_with_a_null_flag(
    #[case] is_manifest_commit: Option<bool>,
    #[case] malformed: Option<bool>,
    #[case] kept_rows: usize,
) -> Result<()> {
    // GIVEN: A winner fact row with NULL protocol, metadata and identity_only, and the given
    // manifest and malformed flags.
    let engine = SyncEngine::new();
    let schema = schema_ref! {
        nullable "version": LONG,
        nullable "protocol": STRING,
        nullable "metadata": STRING,
        nullable "identity_only": BOOLEAN,
        nullable "is_manifest_commit": BOOLEAN,
        nullable "malformed": BOOLEAN,
    };
    let row = vec![
        Scalar::Long(1),
        Scalar::Null(DataType::STRING),
        Scalar::Null(DataType::STRING),
        Scalar::Null(DataType::BOOLEAN),
        is_manifest_commit.map_or(Scalar::Null(DataType::BOOLEAN), Scalar::Boolean),
        malformed.map_or(Scalar::Null(DataType::BOOLEAN), Scalar::Boolean),
    ];

    // WHEN: The layout predicate filters the row.
    let plan = PlanBuilder::values(schema, vec![row])?.filter(layout_changing_predicate())?;
    let rows = rows_of(&engine, plan)?;

    // THEN: A NULL flag keeps the row. Two FALSE flags drop it.
    assert_eq!(rows.len(), kept_rows);
    Ok(())
}
