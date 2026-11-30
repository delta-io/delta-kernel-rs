use rstest::rstest;
use serde_json::{Value, json};
use test_utils::assert_batches_sorted_eq;

use super::*;
use crate::Result;
use crate::arrow::array::RecordBatch;
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::EngineDataArrowExt;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::plans::{Operation, PlanExecutor};
use crate::row_tracking::{ROW_TRACKING_DOMAIN_NAME, parse_row_tracking_high_water_mark};
use crate::scan::log_replay::TAGS_NAME;
use crate::scan::scan_row_schema;
use crate::schema::{ColumnName, SchemaRef};
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

fn stage_rows(
    executor: &ScopedSyncPlanExecutor,
    schema: SchemaRef,
    rows: impl IntoIterator<Item = Value>,
) -> KernelResult<RelationRef> {
    let rows = rows
        .into_iter()
        .map(|row| vec![row.to_string().into()])
        .collect();
    let plan = PlanBuilder::values(schema_ref! { not_null "json": STRING }, rows)?
        .project(Expression::parse_json(col!("json"), schema.clone()), schema)?
        .build()?;
    executor.execute_and_retain("staged", plan)
}

fn stage_adds(
    executor: &ScopedSyncPlanExecutor,
    rows: &[(&str, i64)],
    with_tags: bool,
) -> KernelResult<RelationRef> {
    let rows = rows
        .iter()
        .map(|&(path, count)| (path, json!({"numRecords": count})));
    stage_adds_with_stats(
        executor,
        rows,
        with_tags,
        schema_ref! { nullable NUM_RECORDS: LONG },
    )
}

fn stage_adds_with_stats<'a>(
    executor: &ScopedSyncPlanExecutor,
    rows: impl IntoIterator<Item = (&'a str, Value)>,
    with_tags: bool,
    stats_schema: SchemaRef,
) -> KernelResult<RelationRef> {
    let schema = schema_ref! {
        nullable "stats": (stats_schema),
        not_null "path": STRING,
        not_null "partitionValues": { STRING => nullable STRING },
        not_null "size": LONG,
        not_null "modificationTime": LONG,
    };
    let schema = if with_tags {
        schema_ref! {
            ..(schema.fields()),
            nullable TAGS_NAME: { STRING => nullable STRING },
        }
    } else {
        schema
    };
    stage_rows(
        executor,
        schema,
        rows.into_iter().map(|(path, stats)| {
            json!({
                "path": path, "partitionValues": {}, "size": 10, "modificationTime": 100,
                "stats": stats, "tags": {"key": "value"},
            })
        }),
    )
}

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
#[case::zero_records(&[("empty.parquet", 0)], &[], -1, &[
    "+---------------+------------------+--------------+-----------+-------------------------+",
    "| path          | stats            | tags         | baseRowId | defaultRowCommitVersion |",
    "+---------------+------------------+--------------+-----------+-------------------------+",
    "| empty.parquet | {\"numRecords\":0} | {key: value} | 0         | 0                       |",
    "+---------------+------------------+--------------+-----------+-------------------------+",
])]
#[case::two_relations(&[("a", 3), ("b", 2)], &[("c", 4)], 8, &[
    "+------+------------------+--------------+-----------+-------------------------+",
    "| path | stats            | tags         | baseRowId | defaultRowCommitVersion |",
    "+------+------------------+--------------+-----------+-------------------------+",
    "| a    | {\"numRecords\":3} | {key: value} | 0         | 0                       |",
    "| b    | {\"numRecords\":2} | {key: value} | 3         | 0                       |",
    "| c    | {\"numRecords\":4} |              | 5         | 0                       |",
    "+------+------------------+--------------+-----------+-------------------------+",
])]
fn assembles_create_actions_with_commit_info_first(
    #[case] first: &[(&str, i64)],
    #[case] second: &[(&str, i64)],
    #[case] watermark: i64,
    #[case] expected_adds: &[&str],
) -> Result<()> {
    // GIVEN: A row-tracking create transaction stages adds with different optional columns.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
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
    for (rows, with_tags) in [(first, true), (second, false)] {
        if !rows.is_empty() {
            txn.add_files_ref(stage_adds(&executor, rows, with_tags)?);
        }
    }

    // WHEN: Commit actions are assembled from the staged relations.
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;
    // THEN: CommitInfo comes first and the adds cover contiguous row ID ranges.
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(batches.dm_changes.len(), 1);
    assert_eq!(batches.dm_changes[0].domain(), ROW_TRACKING_DOMAIN_NAME);
    assert_eq!(
        parse_row_tracking_high_water_mark(batches.dm_changes[0].configuration())?,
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
#[case::untracked(false, true, &[
    "+------+-------------------------------------+-----------+",
    "| path | stats                               | baseRowId |",
    "+------+-------------------------------------+-----------+",
    "| a    | {\"numRecords\":3}                    |           |",
    "| b    | {\"numRecords\":2,\"tightBounds\":true} |           |",
    "+------+-------------------------------------+-----------+",
])]
#[case::row_tracking(true, true, &[
    "+------+-------------------------------------+-----------+",
    "| path | stats                               | baseRowId |",
    "+------+-------------------------------------+-----------+",
    "| a    | {\"numRecords\":3}                    | 0         |",
    "| b    | {\"numRecords\":2,\"tightBounds\":true} | 3         |",
    "+------+-------------------------------------+-----------+",
])]
#[case::reordered_inputs(true, false, &[
    "+------+------------------+-----------+",
    "| path | stats            | baseRowId |",
    "+------+------------------+-----------+",
    "| a    | {\"numRecords\":3} | 0         |",
    "| b    | {\"numRecords\":2} | 3         |",
    "+------+------------------+-----------+",
])]
fn preserves_add_stats_across_staged_schemas(
    #[case] row_tracking: bool,
    #[case] different_stats: bool,
    #[case] expected: &[&str],
) -> Result<()> {
    // GIVEN: Staged adds have different field orderings and optionally different stats schemas.
    let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", row_tracking.to_string())])
    .with_execution_mode::<Declarative>()
    .build(&engine, Box::new(FileSystemCommitter::new()))?;
    txn.add_files_ref(stage_adds(&executor, &[("a", 3)], false)?);
    let stats_schema = if different_stats {
        schema_ref! { nullable NUM_RECORDS: LONG, nullable "tightBounds": BOOLEAN }
    } else {
        schema_ref! { nullable NUM_RECORDS: LONG }
    };
    let relation = stage_adds_with_stats(
        &executor,
        [("b", json!({"numRecords": 2, "tightBounds": true}))],
        false,
        stats_schema,
    )?;
    let schema = schema_ref! { ..(relation.schema().fields().rev()) };
    let columns = schema
        .fields()
        .map(|field| Expression::column([field.name()]));
    let plan = PlanBuilder::relation_source(relation)
        .project(Expression::struct_from(columns), schema.clone())?
        .build()?;
    txn.add_files_ref(executor.execute_and_retain("reordered", plan)?);

    // WHEN: The adds are prepared in the same commit.
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;

    // THEN: Each stats payload is preserved and row IDs span both relations when enabled.
    assert_batches_sorted_eq!(
        expected,
        &action_batches(
            &executor,
            &batches.actions,
            ADD_NAME,
            &["path", "stats", "baseRowId"]
        )?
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
    txn.add_files_ref(stage_adds(&executor, &[("new.parquet", 3)], false)?);

    let batches = txn.assemble_commit_batches(
        engine.as_ref(),
        &executor,
        &txn.prepare_nonfile_actions(engine.as_ref())?,
    )?;
    assert!(batches.dm_changes.is_empty());
    assert_batches_sorted_eq!(
        vec![
            "+-------------+------+------------------+------------+------------------+",
            "| path        | size | modificationTime | dataChange | stats            |",
            "+-------------+------+------------------+------------+------------------+",
            "| new.parquet | 10   | 100              | true       | {\"numRecords\":3} |",
            "+-------------+------+------------------+------------+------------------+",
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
#[case::null_stats(Value::Null)]
#[case::missing_num_records(json!({}))]
#[case::null_num_records(json!({"numRecords": null}))]
#[case::negative_num_records(json!({"numRecords": -1}))]
fn rejects_invalid_num_records_when_assigning_row_ids(#[case] stats: Value) -> Result<()> {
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
    txn.add_files_ref(stage_adds_with_stats(
        &executor,
        [
            ("valid.parquet", json!({"numRecords": 3})),
            ("invalid.parquet", stats),
        ],
        false,
        txn.stats_schema()?,
    )?);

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
    if add_file {
        txn.add_files_ref(stage_adds(&executor, &[("new", 2)], true)?);
    }
    let schema = schema_ref! {
        nullable "stats_parsed": { nullable NUM_RECORDS: LONG },
        ..(scan_row_schema().fields().rev()),
    };
    let remove = json!({
        "path": "old",
        "size": 10,
        "modificationTime": 50,
        "fileConstantValues": {
            "partitionValues": {}, "baseRowId": 12, "defaultRowCommitVersion": 0,
            "tags": {"key": "value"},
        },
        "stats_parsed": {"numRecords": 5},
    });
    txn.remove_files_ref(stage_rows(&executor, schema, [remove])?);

    // WHEN: A remove and an optional add are prepared with domain removals.
    let batches =
        txn.assemble_commit_batches(&engine, &executor, &txn.prepare_nonfile_actions(&engine)?)?;
    // THEN: Domain tombstones and removes preserve their metadata and adds use fresh row IDs.
    assert_eq!(batches.actions.len(), 2);
    assert_eq!(batches.dm_changes.len(), 1 + usize::from(add_file));
    let tombstone = batches.dm_changes.last().unwrap();
    assert_eq!(tombstone.domain(), "app.config");
    assert_eq!(tombstone.configuration(), "previous");
    if add_file {
        assert_eq!(
            parse_row_tracking_high_water_mark(batches.dm_changes[0].configuration())?,
            21
        );
    }
    if add_file {
        assert_batches_sorted_eq!(
            vec![
                "+------+-----------+-------------------------+",
                "| path | baseRowId | defaultRowCommitVersion |",
                "+------+-----------+-------------------------+",
                "| new  | 20        | 2                       |",
                "+------+-----------+-------------------------+",
            ],
            &action_batches(
                &executor,
                &batches.actions,
                ADD_NAME,
                &["path", "baseRowId", "defaultRowCommitVersion"],
            )?
        );
    }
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
            concat!(
                "+-----------------+------------------+-------",
                "-------+-----------+-------------------------+",
            ),
            concat!(
                "| partitionValues | stats            | tags  ",
                "       | baseRowId | defaultRowCommitVersion |",
            ),
            concat!(
                "+-----------------+------------------+-------",
                "-------+-----------+-------------------------+",
            ),
            concat!(
                "| {}              | {\"numRecords\":5} | {key: ",
                "value} | 12        | 0                       |",
            ),
            concat!(
                "+-----------------+------------------+-------",
                "-------+-----------+-------------------------+",
            ),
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
            "+-------------------+---------------------------+---------+",
            "| domain            | configuration             | removed |",
            "+-------------------+---------------------------+---------+",
            "| app.config        | previous                  | true    |",
            "| delta.rowTracking | {\"rowIdHighWaterMark\":21} | false   |",
            "+-------------------+---------------------------+---------+",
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
