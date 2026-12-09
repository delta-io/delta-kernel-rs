use rstest::rstest;
use serde_json::json;
use test_utils::{assert_batches_sorted_eq, read_actions_from_commit};
use url::Url;

use super::*;
use crate::Result;
use crate::arrow::array::RecordBatch;
use crate::committer::{FileSystemCommitter, write_commit_json_declarative};
use crate::engine::arrow_data::EngineDataArrowExt;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::expressions::Predicate;
use crate::plans::{Operation, PlanExecutor};
use crate::row_tracking::{ROW_TRACKING_DOMAIN_NAME, parse_row_tracking_high_water_mark};
use crate::scan::log_replay::scan_row_schema_with_parsed_columns;
use crate::schema::{ColumnName, StructType};
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::transaction::declarative::test_utils::{
    StagedAction, Stats, add_with_stats, make_ref, stage_rows,
};
use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

fn action_batches(
    executor: &ScopedSyncPlanExecutor,
    actions: &[RelationRef],
    name: &str,
    columns: &[&str],
) -> KernelResult<Vec<RecordBatch>> {
    let schema = get_commit_schema();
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
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;
    // THEN: CommitInfo comes first, adds preserve their stats, and row ID ranges are contiguous.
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
fn commit_info_actions_share_schema_and_preserve_default_json(
    #[values("none", "custom", "reordered", "empty")] info_case: &str,
) -> Result<()> {
    // GIVEN: A create transaction with protocol, metadata, and optional connector fields.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let table_url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { nullable "id": LONG },
        "test-engine",
        true,
    )
    .with_transaction_id("app", 7)
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let timestamp = txn.commit_timestamp;
    let nonfile = txn.prepare_nonfile_actions(&engine)?;
    let baseline_path = tempdir.path().join("baseline.json");
    let baseline = if info_case == "none" || info_case == "empty" {
        let batches = txn.assemble_commit_batches(&engine, &executor, &nonfile)?;
        for action in &batches.actions {
            assert_eq!(action.schema(), get_commit_schema());
        }
        if info_case == "empty" {
            let baseline_url = table_url.join("baseline.json").map_err(KernelError::from)?;
            write_commit_json_declarative(&executor, batches.actions.clone(), baseline_url)?;
        }
        Some(batches)
    } else {
        None
    };
    let info = match info_case {
        "custom" => Some(stage_rows(
            &executor,
            schema_ref! { not_null "custom": STRING },
            [json!({"custom": "value"})],
        )?),
        "reordered" => Some(stage_rows(
            &executor,
            schema_ref! { nullable "operation": STRING, nullable "timestamp": LONG },
            [json!({"operation": "stale", "timestamp": 1})],
        )?),
        "empty" => Some(stage_rows(&executor, schema_ref! {}, [json!({})])?),
        _ => None,
    };
    if let Some(info) = info {
        txn.commit_info_ref(info)?;
    }
    let batches = if info_case == "none" {
        baseline.unwrap()
    } else {
        txn.assemble_commit_batches(&engine, &executor, &nonfile)?
    };

    // WHEN: The assembled relations are committed together.
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(batches.actions[0].schema(), batches.actions[1].schema());
    let metadata = txn.create_commit_metadata(
        nonfile.commit_version,
        nonfile.kernel_commit_info.in_commit_timestamp,
        nonfile.protocol,
        nonfile.metadata,
        batches.domain_metadata_changes,
    )?;
    let response = txn.committer.commit_declarative(
        &executor,
        Box::new(batches.actions.into_iter()),
        metadata,
    )?;
    assert!(matches!(
        response,
        crate::committer::CommitResponse::Committed { .. }
    ));

    // THEN: The committed JSON contains the connector field or matches the baseline bytes.
    let actions = read_actions_from_commit(&table_url, 0, "commitInfo").unwrap();
    assert_eq!(actions.len(), 1);
    match info_case {
        "custom" => assert_eq!(actions[0]["custom"], "value"),
        "reordered" => {
            assert_eq!(actions[0]["operation"], "CREATE TABLE");
            assert_eq!(actions[0]["timestamp"], timestamp);
        }
        "empty" => {
            let actual = std::fs::read(tempdir.path().join("_delta_log/00000000000000000000.json"))
                .map_err(KernelError::from)?;
            let baseline = std::fs::read(baseline_path).map_err(KernelError::from)?;
            assert_eq!(actual, baseline);
        }
        "none" => {
            let contents = std::fs::read_to_string(
                tempdir.path().join("_delta_log/00000000000000000000.json"),
            )
            .map_err(KernelError::from)?;
            let rows = contents
                .lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Value>(line).map_err(KernelError::from)
                })
                .collect::<KernelResult<Vec<_>>>()?;
            let action_names = rows
                .iter()
                .map(|row| {
                    let object = row.as_object().unwrap();
                    assert_eq!(object.len(), 1);
                    object.keys().next().unwrap().as_str()
                })
                .collect::<Vec<_>>();
            assert_eq!(action_names, ["commitInfo", "protocol", "metaData", "txn"]);
            let info = &rows[0]["commitInfo"];
            assert_eq!(info["timestamp"], timestamp);
            assert_eq!(info["operation"], "CREATE TABLE");
            assert_eq!(info["operationParameters"], json!({}));
            assert_eq!(info["engineInfo"], "test-engine");
            assert_eq!(
                info["kernelVersion"],
                format!("v{}", env!("CARGO_PKG_VERSION"))
            );
            assert!(uuid::Uuid::parse_str(info["txnId"].as_str().unwrap()).is_ok());
            assert_eq!(rows[3]["txn"]["appId"], "app");
            assert_eq!(rows[3]["txn"]["version"], 7);
        }
        _ => unreachable!(),
    }
    Ok(())
}

#[test]
fn commit_info_ref_with_staged_adds_writes_info_and_add() -> Result<()> {
    // GIVEN: A create transaction with commit info and an add relation.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let table_url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "physical.id": LONG },
        "test-engine",
        true,
    )
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let info = stage_rows(
        &executor,
        schema_ref! { nullable "custom": STRING },
        [json!({"custom": "value"})],
    )?;
    txn.commit_info_ref(info)?;
    txn.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("data.parquet", Stats::with_num_records(2))],
    )?)?;

    // WHEN: The transaction commits.
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // THEN: The commit contains the connector field and the add action.
    let infos =
        read_actions_from_commit(&table_url, committed.commit_version(), "commitInfo").unwrap();
    let adds = read_actions_from_commit(&table_url, committed.commit_version(), "add").unwrap();
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0]["custom"], "value");
    assert_eq!(adds.len(), 1);
    assert_eq!(adds[0]["path"], "data.parquet");
    Ok(())
}

#[test]
fn row_tracking_update_commits_info_add_remove_and_domain() -> Result<()> {
    // GIVEN: A row-tracking table with an existing add action.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let table_url = Url::from_directory_path(tempdir.path()).unwrap();
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut create = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "physical.id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let stats_schema = create.stats_schema()?;
    create.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("old.parquet", Stats::with_num_records(3))
            .with_stats_schema(stats_schema)],
    )?)?;
    create
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    let snapshot = crate::Snapshot::builder_for(table_url.as_str()).build(&engine)?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.ack_row_tracking_preservation();
    let info = stage_rows(
        &executor,
        schema_ref! { nullable "custom": STRING },
        [json!({"custom": "connector"})],
    )?;
    txn.commit_info_ref(info)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(make_ref(
        &executor,
        &[add_with_stats("new.parquet", Stats::with_num_records(2))
            .with_stats_schema(stats_schema)],
    )?)?;
    let remove = json!({
        "path": "old.parquet",
        "size": 10,
        "modificationTime": 100,
        "stats": r#"{"numRecords":3}"#,
        "fileConstantValues": {
            "partitionValues": {},
            "baseRowId": 0,
            "defaultRowCommitVersion": 0,
        },
    });
    let removes = stage_rows(
        &executor,
        scan_row_schema_with_parsed_columns(None, None)?,
        [remove],
    )?;
    txn.remove_files_ref(removes)?;

    // WHEN: The transaction prepares its action relations and commits.
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(batches.actions[0].schema(), batches.actions[1].schema());
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // THEN: The commit contains the info, add, remove, and row-tracking domain actions.
    let version = committed.commit_version();
    let infos = read_actions_from_commit(&table_url, version, "commitInfo").unwrap();
    let adds = read_actions_from_commit(&table_url, version, "add").unwrap();
    let removes = read_actions_from_commit(&table_url, version, "remove").unwrap();
    let domains = read_actions_from_commit(&table_url, version, "domainMetadata").unwrap();
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0]["custom"], "connector");
    assert_eq!(infos[0]["tags"]["delta.rowTracking.preserved"], "true");
    assert_eq!(adds.len(), 1);
    assert_eq!(adds[0]["path"], "new.parquet");
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0]["path"], "old.parquet");
    assert_eq!(domains.len(), 1);
    assert_eq!(domains[0]["domain"], ROW_TRACKING_DOMAIN_NAME);
    let configuration = domains[0]["configuration"].as_str().unwrap();
    let watermark = parse_row_tracking_high_water_mark(configuration)?;
    assert_eq!(watermark, 4);
    Ok(())
}

#[rstest]
fn rejects_add_relations_with_different_optional_columns(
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

    // WHEN/THEN: The raw union rejects incompatible input schemas during action preparation.
    assert_result_error_with_message(
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?),
        "schema differing from input 0",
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
    assert_result_error_with_message(txn.validate_file_actions(&executor), "numRecords");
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
) -> Result<()> {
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
    .with_domain_metadata("app.config", "previous")
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?
    .unwrap_post_commit_snapshot();
    let snapshot = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .with_row_tracking_high_water_mark(19)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_domain_metadata_removed("app.config")
        .with_domain_metadata_removed("app.missing")
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.commit_timestamp = 1000;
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
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;
    // THEN: Domain tombstones and removes preserve their metadata and adds use fresh row IDs.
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
