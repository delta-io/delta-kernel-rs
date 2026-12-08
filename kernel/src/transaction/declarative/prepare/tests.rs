use std::sync::Arc;

use rstest::rstest;
use serde_json::json;
use test_utils::{assert_batches_sorted_eq, read_actions_from_commit};
use url::Url;

use super::*;
use crate::Result;
use crate::arrow::array::RecordBatch;
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::expressions::{ArrayData, DecimalData, MapData, Predicate, StructData};
use crate::metrics::MetricEvent;
use crate::plans::{Operation, PlanExecutor};
use crate::row_tracking::{ROW_TRACKING_DOMAIN_NAME, parse_row_tracking_high_water_mark};
use crate::scan::log_replay::scan_row_schema_with_parsed_columns;
use crate::schema::{ArrayType, ColumnName, DecimalType, StructType, schema_ref};
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::transaction::declarative::test_utils::{
    StagedAction, Stats, add_with_stats, make_ref, stage_rows,
};
use crate::unit_test_utils::{
    CapturingReporter, assert_result_error_with_message, install_thread_local_metrics_reporter,
    load_test_table,
};

fn action_batches(
    executor: &ScopedSyncPlanExecutor,
    actions: &[RelationRef],
    name: &str,
    columns: &[&str],
) -> KernelResult<Vec<RecordBatch>> {
    let schema = actions[0].schema();
    let fields = columns
        .iter()
        .map(|column| schema.field_at(&ColumnName::new([name, *column])).cloned())
        .collect::<KernelResult<Vec<_>>>()?;
    let expressions = columns
        .iter()
        .map(|column| Expression::column([name, *column]));
    let inputs = actions.iter().cloned().map(PlanBuilder::relation_source);
    let plan = PlanBuilder::union_all(inputs)?
        .filter(Expression::column([name]).is_not_null())?
        .project(
            Expression::struct_from(expressions),
            Arc::new(StructType::try_new(fields)?),
        )?
        .build()?;
    executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .map(|batch| batch?.try_into_record_batch())
        .collect()
}

fn domain_loads(reporter: &CapturingReporter) -> Vec<(bool, u64)> {
    reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::DomainMetadataLoadSuccess(load) => {
                Some((load.from_cache, load.num_domains_returned))
            }
            _ => None,
        })
        .collect()
}

#[rstest]
#[case::integer_map(Scalar::Map(MapData::from_pairs::<String, i32>([("added", 3)], true)))]
#[case::null_map_entry(Scalar::Map(MapData::from_pairs::<String, i32>(
    [("added", Some(3)), ("missing", None)], true
)))]
#[case::nested_array(Scalar::Struct(StructData::try_new(
    schema_ref! { nullable "a": (ArrayType::new(DataType::INTEGER, true)), nullable "b": STRING },
    vec![Scalar::Array(ArrayData::try_new(ArrayType::new(DataType::INTEGER, true),
        [Some(7), None, Some(-1)])?), Scalar::null(DataType::STRING)]
)?))]
#[case::null_struct(Scalar::null(schema_ref! { nullable "value": LONG }.as_ref().clone()))]
#[case::binary(Scalar::Binary(vec![0, 0xab, 0xff]))]
#[case::decimal(Scalar::Decimal(DecimalData::try_new(
    12345678901234567890123456789012345678_i128, DecimalType::try_new(38, 12)?
)?))]
#[case::timestamp(Scalar::Timestamp(1_783_019_755_298_677))]
#[case::timestamp_ntz(Scalar::TimestampNtz(-123_456))]
fn connector_commit_info_retains_typed_value(#[case] value: Scalar) -> Result<()> {
    // GIVEN: The connector supplies a custom field and a conflicting reserved operation.
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let schema =
        schema_ref! { nullable "custom": (value.data_type()), not_null "operation": INTEGER };
    let row = engine
        .evaluation_handler()
        .create_many(schema.clone(), vec![vec![value.clone(), 42.into()]])?;
    let txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { nullable "id": LONG },
        "test",
        true,
    )
    .with_commit_info(row, schema)
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let nonfile = txn.prepare_nonfile_actions(&engine)?;
    let expected_schema = Arc::new(StructType::try_new([
        StructField::nullable("custom", value.data_type()),
        CommitInfo::schema_ref().field("operation").unwrap().clone(),
    ])?);
    let expected = engine
        .evaluation_handler()
        .create_many(
            expected_schema,
            vec![vec![
                value,
                nonfile.kernel_commit_info.operation.clone().into(),
            ]],
        )?
        .try_into_record_batch()?;

    // WHEN: Preparation retains the commit-info action and the remaining create actions.
    let batches = txn.assemble_commit_batches(&engine, &executor, &nonfile, None, None)?;

    // THEN: Every relation has the extended schema and the custom value survives exactly.
    assert!(
        batches
            .actions
            .iter()
            .all(|r| r.schema() == batches.actions[0].schema())
    );
    let actual = action_batches(
        &executor,
        &batches.actions[..1],
        COMMIT_INFO_NAME,
        &["custom", "operation"],
    )?;
    assert_eq!(actual, vec![expected]);
    Ok(())
}

#[rstest]
#[case::matching_schema(DataType::INTEGER, None)]
#[case::wrong_declared_type(DataType::BOOLEAN, Some("does not match the data schema type"))]
fn connector_commit_info_with_only_reserved_fields(
    #[case] declared: DataType,
    #[case] expected_error: Option<&str>,
) -> Result<()> {
    // GIVEN: The connector supplies a conflicting operation and a tag with a null value.
    let engine = SyncEngine::new();
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let tags = Scalar::Map(MapData::from_pairs::<String, String>(
        [("missing", None::<String>)],
        true,
    ));
    let schema =
        |ty| schema_ref! { not_null "operation": (ty), nullable "tags": (tags.data_type()) };
    let declared = schema(declared);
    let data = engine
        .evaluation_handler()
        .create_many(schema(DataType::INTEGER), vec![vec![7.into(), tags]])?;
    let txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { nullable "id": LONG },
        "test",
        true,
    )
    .with_commit_info(data, declared)
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;

    // WHEN: The transaction commits without any connector-only fields.
    let result = txn.commit_declarative(&engine, &SyncPlanExecutor::default().get_scoped());

    // THEN: The input schema is validated and the merged kernel action reaches the commit file.
    if let Some(message) = expected_error {
        assert_result_error_with_message(result, message);
    } else {
        let table = Url::from_directory_path(tempdir.path()).unwrap();
        let info = read_actions_from_commit(
            &table,
            result?.unwrap_committed().commit_version(),
            COMMIT_INFO_NAME,
        )
        .unwrap();
        assert_eq!(info.len(), 1);
        assert_eq!(info[0]["operation"], "CREATE TABLE");
        assert_eq!(
            info[0]["tags"].get("missing"),
            Some(&serde_json::Value::Null)
        );
    }
    Ok(())
}

fn persisted_custom_field(value: Scalar, declarative: bool) -> Result<Option<serde_json::Value>> {
    let engine = SyncEngine::new();
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let schema = schema_ref! { nullable "custom": (value.data_type()), not_null "sibling": STRING };
    let data = engine
        .evaluation_handler()
        .create_many(schema.clone(), vec![vec![value, "present".into()]])?;
    let builder = create_table(
        dir.path().to_string_lossy(),
        schema_ref! { nullable "id": LONG },
        "test",
        true,
    )
    .with_commit_info(data, schema);
    let committer = Box::new(FileSystemCommitter::new());
    let version = if declarative {
        builder
            .with_execution_mode::<Declarative>()
            .build(&engine, committer)?
            .commit_declarative(&engine, &SyncPlanExecutor::default().get_scoped())?
            .unwrap_committed()
            .commit_version()
    } else {
        builder
            .build(&engine, committer)?
            .commit(&engine)?
            .unwrap_committed()
            .commit_version()
    };
    let table = Url::from_directory_path(dir.path()).unwrap();
    let rows = read_actions_from_commit(&table, version, COMMIT_INFO_NAME).unwrap();
    assert_eq!(rows.len(), 1);
    // A permissive JSON parsing failure would null out the whole struct.
    assert_eq!(rows[0]["sibling"], "present");
    Ok(rows[0].get("custom").cloned())
}

#[rstest]
#[case::nan(Scalar::Float(f32::NAN), Ok(Some(serde_json::Value::Null)))]
#[case::infinity(Scalar::Double(f64::INFINITY), Ok(Some(serde_json::Value::Null)))]
#[case::negative_infinity(Scalar::Double(f64::NEG_INFINITY), Ok(Some(serde_json::Value::Null)))]
#[case::null_int_key_map(
    Scalar::null(crate::schema::MapType::new(DataType::INTEGER, DataType::STRING, true)),
    Ok(None)
)]
#[case::present_int_key_map(Scalar::Map(MapData::from_pairs::<i32, String>([(42, "v")], true)), Err("Only UTF8 keys"))]
#[case::nested_map(Scalar::Map(MapData::from_pairs::<String, i32>([("present", Some(3)), ("null", None)], true)),
    Ok(Some(json!({"present": 3, "null": null}))))]
fn persisted_commit_info_edges(
    #[case] value: Scalar,
    #[case] expected: std::result::Result<Option<serde_json::Value>, &str>,
) {
    let imperative = persisted_custom_field(value.clone(), false).map_err(|err| err.to_string());
    let declarative = persisted_custom_field(value, true).map_err(|err| err.to_string());
    match expected {
        Ok(field) => assert_eq!([imperative, declarative], [Ok(field.clone()), Ok(field)]),
        Err(message) => {
            assert!(imperative.unwrap_err().contains(message));
            assert!(declarative.unwrap_err().contains(message));
        }
    }
}

#[rstest]
#[case::empty(&[], &[], -1, &[
    "+------+-------+------+-----------+-------------------------+",
    "| path | stats | tags | baseRowId | defaultRowCommitVersion |",
    "+------+-------+------+-----------+-------------------------+",
    "+------+-------+------+-----------+-------------------------+",
])]
#[case::zero_records(&[
    add_with_stats("empty.parquet", Stats::with_num_records(0)),
], &[], -1, &[
    r#"+---------------+---------------------------------------------------------------+--------------+-----------+-------------------------+"#,
    r#"| path          | stats                                                         | tags         | baseRowId | defaultRowCommitVersion |"#,
    r#"+---------------+---------------------------------------------------------------+--------------+-----------+-------------------------+"#,
    r#"| empty.parquet | {"numRecords":0,"nullCount":{},"minValues":{},"maxValues":{}} | {key: value} | 0         | 0                       |"#,
    r#"+---------------+---------------------------------------------------------------+--------------+-----------+-------------------------+"#,
])]
#[case::two_relations_with_column_stats(&[
    add_with_stats("a", Stats {
        null_count: Some(1), min: Some(-2), max: Some(4),
        ..Stats::with_num_records(3)
    }),
    add_with_stats("b", Stats {
        null_count: Some(0), min: Some(1), max: Some(2),
        ..Stats::with_num_records(2)
    }),
], &[
    add_with_stats("c", Stats {
        null_count: Some(2), min: Some(5), max: Some(6),
        ..Stats::with_num_records(4)
    }),
], 8, &[
    r#"+------+-------------------------------------------------------------------------------------------------------------+--------------+-----------+-------------------------+"#,
    r#"| path | stats                                                                                                       | tags         | baseRowId | defaultRowCommitVersion |"#,
    r#"+------+-------------------------------------------------------------------------------------------------------------+--------------+-----------+-------------------------+"#,
    r#"| a    | {"numRecords":3,"nullCount":{"physical.id":1},"minValues":{"physical.id":-2},"maxValues":{"physical.id":4}} | {key: value} | 0         | 0                       |"#,
    r#"| b    | {"numRecords":2,"nullCount":{"physical.id":0},"minValues":{"physical.id":1},"maxValues":{"physical.id":2}}  | {key: value} | 3         | 0                       |"#,
    r#"| c    | {"numRecords":4,"nullCount":{"physical.id":2},"minValues":{"physical.id":5},"maxValues":{"physical.id":6}}  | {key: value} | 5         | 0                       |"#,
    r#"+------+-------------------------------------------------------------------------------------------------------------+--------------+-----------+-------------------------+"#,
])]
fn assembles_create_actions_with_commit_info_first(
    #[case] first: &[StagedAction],
    #[case] second: &[StagedAction],
    #[case] watermark: i64,
    #[case] expected_adds: &[&str],
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // GIVEN: A row-tracking create transaction stages add relations with matching schemas.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "physical.id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([
        ("delta.enableInCommitTimestamps", "true"),
        ("delta.enableRowTracking", "true"),
    ])
    .with_transaction_id("app", 7)
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.commit_timestamp = 1000;
    for rows in [first, second] {
        if !rows.is_empty() {
            let actions = rows
                .iter()
                .cloned()
                .map(|action| action.with_tags(json!({"key": "value"})))
                .collect::<Vec<_>>();
            txn.add_files_ref(make_ref(&executor, &actions)?)?;
        }
    }

    // WHEN: Commit actions are assembled from the staged relations.
    let batches = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    )?;
    // THEN: CommitInfo comes first, adds preserve their stats, and row ID ranges are contiguous.
    assert!(domain_loads(&reporter).is_empty());
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(batches.domain_metadata_changes.len(), 1);
    assert_eq!(
        batches.domain_metadata_changes[0].domain(),
        ROW_TRACKING_DOMAIN_NAME
    );
    assert_eq!(
        parse_row_tracking_high_water_mark(batches.domain_metadata_changes[0].configuration())?,
        watermark
    );

    assert_batches_sorted_eq!(
        vec![
            "+-----------+-------------------+",
            "| timestamp | inCommitTimestamp |",
            "+-----------+-------------------+",
            "| 1000      | 1000              |",
            "+-----------+-------------------+",
        ],
        &action_batches(
            &executor,
            &batches.actions[..1],
            COMMIT_INFO_NAME,
            &["timestamp", "inCommitTimestamp"],
        )?
    );
    assert_batches_sorted_eq!(
        expected_adds,
        &action_batches(
            &executor,
            &batches.actions,
            ADD_NAME,
            &[
                "path",
                "stats",
                "tags",
                "baseRowId",
                "defaultRowCommitVersion"
            ],
        )?
    );
    assert_batches_sorted_eq!(
        vec![
            "+-------+---------+",
            "| appId | version |",
            "+-------+---------+",
            "| app   | 7       |",
            "+-------+---------+",
        ],
        &action_batches(
            &executor,
            &batches.actions,
            SET_TRANSACTION_NAME,
            &["appId", "version"]
        )?
    );
    assert_batches_sorted_eq!(
        vec![
            "+----------------------------------+",
            "| format                           |",
            "+----------------------------------+",
            "| {provider: parquet, options: {}} |",
            "+----------------------------------+",
        ],
        &action_batches(&executor, &batches.actions, METADATA_NAME, &["format"])?
    );
    assert_batches_sorted_eq!(
        vec![
            "+------------------+------------------+",
            "| minReaderVersion | minWriterVersion |",
            "+------------------+------------------+",
            "| 3                | 7                |",
            "+------------------+------------------+",
        ],
        &action_batches(
            &executor,
            &batches.actions,
            PROTOCOL_NAME,
            &["minReaderVersion", "minWriterVersion"],
        )?
    );
    Ok(())
}

#[rstest]
fn assembles_add_relations_with_different_optional_columns(
    #[values(false, true)] row_tracking: bool,
) -> Result<()> {
    // GIVEN: Staged adds differ in their optional columns.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "physical.id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", row_tracking.to_string())])
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("a", Stats::with_num_records(3))],
    )?)?;
    txn.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("b", Stats::with_num_records(2)).with_tags(json!({"key": "value"}))],
    )?)?;

    let batches = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    )?;
    assert_batches_sorted_eq!(
        vec![
            "+------+--------------+",
            "| path | tags         |",
            "+------+--------------+",
            "| a    |              |",
            "| b    | {key: value} |",
            "+------+--------------+",
        ],
        &action_batches(&executor, &batches.actions, ADD_NAME, &["path", "tags"])?
    );
    Ok(())
}

#[test]
fn assembles_append_without_row_tracking_fields() -> Result<()> {
    let (engine, snapshot, _table_dir) = load_test_table("table-without-dv-small")?;
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    txn.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("new.parquet", Stats::with_num_records(3))
            .with_stats_schema(txn.stats_schema()?)],
    )?)?;

    let batches = txn.assemble_commit_batches(
        engine.as_ref(),
        &executor,
        &txn.prepare_nonfile_actions(engine.as_ref())?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    )?;
    assert!(batches.domain_metadata_changes.is_empty());
    assert_batches_sorted_eq!(
        vec![
            r#"+-------------+------+------------------+------------+---------------------------------------------------------------+"#,
            r#"| path        | size | modificationTime | dataChange | stats                                                         |"#,
            r#"+-------------+------+------------------+------------+---------------------------------------------------------------+"#,
            r#"| new.parquet | 10   | 100              | true       | {"numRecords":3,"nullCount":{},"minValues":{},"maxValues":{}} |"#,
            r#"+-------------+------+------------------+------------+---------------------------------------------------------------+"#,
        ],
        &action_batches(
            &executor,
            &batches.actions,
            ADD_NAME,
            &["path", "size", "modificationTime", "dataChange", "stats"],
        )?
    );
    assert_batches_sorted_eq!(
        vec![
            "+-----------+-------------------------+",
            "| baseRowId | defaultRowCommitVersion |",
            "+-----------+-------------------------+",
            "|           |                         |",
            "+-----------+-------------------------+",
        ],
        &action_batches(
            &executor,
            &batches.actions,
            ADD_NAME,
            &["baseRowId", "defaultRowCommitVersion"],
        )?
    );
    Ok(())
}

#[rstest]
#[case::null_stats(Stats { null_parent: true, ..Stats::default() })]
#[case::missing_num_records(Stats::default())]
#[case::negative_num_records(Stats::with_num_records(-1))]
fn rejects_invalid_num_records_when_assigning_row_ids(#[case] stats: Stats) -> Result<()> {
    // GIVEN: One staged add has missing or negative row-count statistics.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(make_ref(
        &executor,
        &[
            add_with_stats("valid.parquet", Stats::with_num_records(3))
                .with_stats_schema(stats_schema.clone()),
            add_with_stats("invalid.parquet", stats).with_stats_schema(stats_schema),
        ],
    )?)?;

    // WHEN/THEN: Pre-commit validation rejects the invalid row count before action preparation.
    assert_result_error_with_message(txn.validate_precommit(&executor, None), "numRecords");
    Ok(())
}

#[test]
fn assembles_only_one_relation_for_a_commit_with_no_other_actions() -> Result<()> {
    let (engine, snapshot, _table_dir) = load_test_table("table-without-dv-small")?;
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_execution_mode::<Declarative>()
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    txn.commit_timestamp = 1000;
    let batches = txn.assemble_commit_batches(
        engine.as_ref(),
        &executor,
        &txn.prepare_nonfile_actions(engine.as_ref())?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    )?;

    assert_eq!(batches.actions.len(), 1);
    assert_batches_sorted_eq!(
        vec![
            "+-----------+",
            "| timestamp |",
            "+-----------+",
            "| 1000      |",
            "+-----------+",
        ],
        &action_batches(
            &executor,
            &batches.actions,
            COMMIT_INFO_NAME,
            &["timestamp"]
        )?
    );
    Ok(())
}

#[rstest]
fn assembles_domain_tombstones_and_preserves_remove_metadata(
    #[values(false, true)] add_file: bool,
    #[values(false, true)] with_parsed_stats: bool,
    #[values(false, true)] empty_add_relation: bool,
    #[values(false, true)] checkpoint_base: bool,
) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // GIVEN: A table has a reserved row ID range and user domain metadata to remove.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let snapshot = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_domain_metadata("app.config", "initial")
    .with_domain_metadata("app.deleted", "initial")
    .with_domain_metadata("app.kept", "untouched")
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?
    .unwrap_post_commit_snapshot();
    if checkpoint_base {
        snapshot.checkpoint(&engine, None)?;
    }
    let snapshot = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_domain_metadata("app.config", "previous")
        .with_domain_metadata_removed("app.deleted")
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .with_row_tracking_high_water_mark(19)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    let snapshot = if checkpoint_base {
        crate::Snapshot::builder_for(snapshot.table_root()).build(&engine)?
    } else {
        snapshot
    };
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_domain_metadata_removed("app.config")
        .with_domain_metadata_removed("app.deleted")
        .with_domain_metadata_removed("app.missing")
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.commit_timestamp = 1000;
    txn.ack_row_tracking_preservation();
    if add_file || empty_add_relation {
        let adds = make_ref(
            &executor,
            &[add_with_stats("new", Stats::with_num_records(2))
                .with_tags(json!({"key": "value"}))
                .with_stats_schema(txn.stats_schema()?)],
        )?;
        if add_file {
            txn.add_files_ref(adds.clone())?;
        }
        if empty_add_relation {
            let empty_adds = PlanBuilder::relation_source(adds)
                .filter(Predicate::FALSE)?
                .build()?;
            txn.add_files_ref(executor.execute_and_retain("empty_adds", empty_adds)?)?;
        }
    }
    let schema = scan_row_schema_with_parsed_columns(
        with_parsed_stats.then(|| schema_ref! { nullable NUM_RECORDS: LONG }),
        None,
    )?;
    let mut remove = json!({
        "path": "old",
        "size": 10,
        "modificationTime": 50,
        "stats": "{\"numRecords\":5}",
        "fileConstantValues": {
            "partitionValues": {}, "baseRowId": 12, "defaultRowCommitVersion": 0,
            "tags": {"key": "value"},
        },
    });
    if with_parsed_stats {
        remove["stats"] = json!(null);
        remove[STATS_PARSED_NAME] = json!({"numRecords": 5});
    }
    txn.remove_files_ref(stage_rows(&executor, schema, [remove])?)?;

    // WHEN: A remove, optional add, and optional empty add relation are prepared with domain
    // removals.
    let setup_loads = domain_loads(&reporter).len();
    let batches = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    )?;
    // THEN: Domain tombstones and removes preserve their metadata and adds use fresh row IDs.
    assert_eq!(
        &domain_loads(&reporter)[setup_loads..],
        &[(!checkpoint_base, 3)]
    );
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(
        batches.domain_metadata_changes.len(),
        1 + usize::from(add_file)
    );
    let tombstone = batches.domain_metadata_changes.last().unwrap();
    assert_eq!(tombstone.domain(), "app.config");
    assert_eq!(tombstone.configuration(), "previous");
    if add_file {
        assert_eq!(
            parse_row_tracking_high_water_mark(batches.domain_metadata_changes[0].configuration())?,
            21
        );
    }
    let expected_adds = if add_file {
        vec![
            "+------+-----------+-------------------------+",
            "| path | baseRowId | defaultRowCommitVersion |",
            "+------+-----------+-------------------------+",
            "| new  | 20        | 2                       |",
            "+------+-----------+-------------------------+",
        ]
    } else {
        vec![
            "+------+-----------+-------------------------+",
            "| path | baseRowId | defaultRowCommitVersion |",
            "+------+-----------+-------------------------+",
            "+------+-----------+-------------------------+",
        ]
    };
    assert_batches_sorted_eq!(
        expected_adds,
        &action_batches(
            &executor,
            &batches.actions,
            ADD_NAME,
            &["path", "baseRowId", "defaultRowCommitVersion"],
        )?
    );
    assert_batches_sorted_eq!(
        vec![
            "+------+------+------------+-------------------+----------------------+",
            "| path | size | dataChange | deletionTimestamp | extendedFileMetadata |",
            "+------+------+------------+-------------------+----------------------+",
            "| old  | 10   | false      | 1000              | true                 |",
            "+------+------+------------+-------------------+----------------------+",
        ],
        &action_batches(
            &executor,
            &batches.actions,
            REMOVE_NAME,
            &[
                "path",
                "size",
                "dataChange",
                "deletionTimestamp",
                "extendedFileMetadata"
            ],
        )?
    );
    assert_batches_sorted_eq!(
        vec![
            r#"+-----------------+------------------+--------------+-----------+-------------------------+"#,
            r#"| partitionValues | stats            | tags         | baseRowId | defaultRowCommitVersion |"#,
            r#"+-----------------+------------------+--------------+-----------+-------------------------+"#,
            r#"| {}              | {"numRecords":5} | {key: value} | 12        | 0                       |"#,
            r#"+-----------------+------------------+--------------+-----------+-------------------------+"#,
        ],
        &action_batches(
            &executor,
            &batches.actions,
            REMOVE_NAME,
            &[
                "partitionValues",
                "stats",
                "tags",
                "baseRowId",
                "defaultRowCommitVersion"
            ],
        )?
    );
    let expected_domains = if add_file {
        vec![
            r#"+-------------------+---------------------------+---------+"#,
            r#"| domain            | configuration             | removed |"#,
            r#"+-------------------+---------------------------+---------+"#,
            r#"| app.config        | previous                  | true    |"#,
            r#"| delta.rowTracking | {"rowIdHighWaterMark":21} | false   |"#,
            r#"+-------------------+---------------------------+---------+"#,
        ]
    } else {
        vec![
            "+------------+---------------+---------+",
            "| domain     | configuration | removed |",
            "+------------+---------------+---------+",
            "| app.config | previous      | true    |",
            "+------------+---------------+---------+",
        ]
    };
    assert_batches_sorted_eq!(
        expected_domains,
        &action_batches(
            &executor,
            &batches.actions,
            DOMAIN_METADATA_NAME,
            &["domain", "configuration", "removed"],
        )?
    );
    Ok(())
}

#[rstest]
#[case::no_domain_read(None)]
#[case::watermark_too_low(Some(18))]
#[case::watermark_advanced(Some(20))]
fn supplied_watermark_without_adds_uses_the_snapshot(#[case] provided: Option<i64>) -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // GIVEN: The snapshot has a reserved row-ID range and the next transaction adds no files.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let snapshot = create_table(
        dir.path().to_string_lossy(),
        schema_ref! { nullable "id": LONG },
        "test",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?
    .unwrap_post_commit_snapshot();
    let snapshot = snapshot
        .update_table(UpdateTableOperation::Write, "test", false)
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .with_row_tracking_high_water_mark(19)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test", false)
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    if let Some(value) = provided {
        txn = txn.with_row_tracking_high_water_mark(value)?;
    }

    // WHEN: The transaction prepares its domain actions.
    let setup_loads = domain_loads(&reporter).len();
    let result = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        None,
        txn.validate_precommit(&executor, None)?.total_add_records,
    );

    // THEN: Only an explicit watermark requires a read, and it cannot shrink the reserved range.
    assert_eq!(
        domain_loads(&reporter).len() - setup_loads,
        usize::from(provided.is_some())
    );
    match provided {
        Some(value) if value < 19 => {
            assert_result_error_with_message(result, "cannot be less than the calculated value 19");
        }
        Some(value) => {
            let domain = DomainMetadata::try_from(RowTrackingDomainMetadata::new(value))?;
            assert_eq!(result?.domain_metadata_changes, [domain]);
        }
        None => assert!(result?.domain_metadata_changes.is_empty()),
    }
    Ok(())
}
