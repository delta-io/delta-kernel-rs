use std::sync::Arc;

use rstest::rstest;
use serde_json::json;
use test_utils::{IntoArray, add_commit, assert_batches_sorted_eq, record_batch_to_bytes};

use super::*;
use crate::Result;
use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorPath};
use crate::actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter};
use crate::arrow::array::{Array, AsArray, RecordBatch};
use crate::arrow::datatypes::Int64Type;
use crate::committer::FileSystemCommitter;
use crate::engine::DelegatingEngine;
use crate::engine::arrow_conversion::TryIntoKernel;
use crate::engine::arrow_data::EngineDataArrowExt;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::Predicate;
use crate::object_store::local::LocalFileSystem;
use crate::plans::{Operation, PlanExecutor};
use crate::row_tracking::{ROW_TRACKING_DOMAIN_NAME, parse_row_tracking_high_water_mark};
use crate::scan::data_skipping::stats_schema::schema_with_all_fields_nullable;
use crate::scan::log_replay::scan_row_schema_with_parsed_columns;
use crate::scan::{ScanMetadata, StatsOptions};
use crate::schema::{ColumnName, SchemaRef, StructField, StructType, ToSchema as _, schema_ref};
use crate::table_configuration::TableConfiguration;
use crate::transaction::UpdateTableOperation;
use crate::transaction::create_table::create_table;
use crate::transaction::declarative::test_utils::{
    StagedAction, Stats, add, add_with_stats, make_ref, stage_rows,
};
use crate::unit_test_utils::plans::json_rows;
use crate::unit_test_utils::{assert_result_error_with_message, load_test_table};

fn action_batches(
    executor: &SyncPlanExecutor,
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
    let executor = SyncPlanExecutor::default();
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
    .build(&engine)?;
    txn.commit_timestamp = 1000;
    for rows in [first, second] {
        if !rows.is_empty() {
            let actions = rows
                .iter()
                .cloned()
                .map(|action| action.with_tags(json!({"key": "value"})))
                .collect::<Vec<_>>();
            txn.stage_file_additions_ref(make_ref(&executor, &actions)?)?;
        }
    }

    // WHEN: Commit actions are assembled from the staged relations.
    let batches = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        &txn.validate_file_actions(&engine, &executor, None)?,
    )?;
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

#[test]
fn assembles_append_without_row_tracking_fields() -> Result<()> {
    let (engine, snapshot, _table_dir) = load_test_table("table-without-dv-small")?;
    let executor = SyncPlanExecutor::default();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(engine.as_ref())?;
    txn.stage_file_additions_ref(make_ref(
        &executor,
        &[add_with_stats("new.parquet", Stats::with_num_records(3))
            .with_stats_schema(txn.stats_schema()?)],
    )?)?;

    let batches = txn.assemble_commit_batches(
        engine.as_ref(),
        &executor,
        &txn.prepare_nonfile_actions(engine.as_ref())?,
        &txn.validate_file_actions(engine.as_ref(), &executor, None)?,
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
    let executor = SyncPlanExecutor::default();
    let mut txn = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.stage_file_additions_ref(make_ref(
        &executor,
        &[
            add_with_stats("valid.parquet", Stats::with_num_records(3))
                .with_stats_schema(stats_schema.clone()),
            add_with_stats("invalid.parquet", stats).with_stats_schema(stats_schema.clone()),
        ],
    )?)?;

    // WHEN/THEN: Pre-commit validation rejects the invalid row count before action preparation.
    assert_result_error_with_message(
        txn.validate_file_actions(&engine, &executor, None),
        "numRecords",
    );
    Ok(())
}

#[test]
fn assembles_only_one_relation_for_a_commit_with_no_other_actions() -> Result<()> {
    let (engine, snapshot, _table_dir) = load_test_table("table-without-dv-small")?;
    let executor = SyncPlanExecutor::default();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_execution_mode::<Declarative>()
        .build(engine.as_ref())?;
    txn.commit_timestamp = 1000;
    let batches = txn.assemble_commit_batches(
        engine.as_ref(),
        &executor,
        &txn.prepare_nonfile_actions(engine.as_ref())?,
        &txn.validate_file_actions(engine.as_ref(), &executor, None)?,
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
    let executor = SyncPlanExecutor::default();
    let snapshot = create_table(
        tempdir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_domain_metadata("app.config", "previous")
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?
    .unwrap_post_commit_snapshot();
    let snapshot = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .build(&engine)?
        .with_row_tracking_high_water_mark(19)?
        .commit(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", false)
        .with_domain_metadata_removed("app.config")
        .with_domain_metadata_removed("app.missing")
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    txn.commit_timestamp = 1000;
    if add_file || empty_add_relation {
        let adds = make_ref(
            &executor,
            &[add_with_stats("new", Stats::with_num_records(2))
                .with_tags(json!({"key": "value"}))
                .with_stats_schema(txn.stats_schema()?)],
        )?;
        if add_file {
            txn.stage_file_additions_ref(adds.clone())?;
        }
        if empty_add_relation {
            let empty_adds = PlanBuilder::relation_source(adds)
                .filter(Predicate::FALSE)?
                .build()?;
            txn.stage_file_additions_ref(executor.execute_and_retain("empty_adds", empty_adds)?)?;
        }
    }
    let schema = scan_row_schema_with_parsed_columns(
        true,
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
    txn.stage_file_removals_ref(stage_rows(&executor, schema, [remove])?)?;

    // WHEN: A remove, optional add, and optional empty add relation are prepared with domain
    // removals.
    let batches = txn.assemble_commit_batches(
        &engine,
        &executor,
        &txn.prepare_nonfile_actions(&engine)?,
        &txn.validate_file_actions(&engine, &executor, None)?,
    )?;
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

#[rstest]
#[case::first_dv(0, false)]
#[case::replace_dv(1, false)]
#[case::partial_match(1, true)]
fn commits_deletion_vector_replacement(
    #[case] version: u64,
    #[case] include_unmatched: bool,
    #[values(false, true)] extended_stats: bool,
) -> Result<()> {
    // GIVEN: scan an active file before or after its first DV, optionally with historical stats.
    let (url, _dir) = crate::unit_test_utils::copy_test_table("table-with-dv-small")?;
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    if version == 0 {
        let second_commit = url
            .to_file_path()
            .unwrap()
            .join("_delta_log/00000000000000000001.json");
        std::fs::remove_file(second_commit).map_err(KernelError::from)?;
    }
    let snapshot = crate::Snapshot::builder_for(url.clone()).build(&engine)?;
    let old = test_utils::read_actions_from_commit(&url, version, "add")
        .unwrap()
        .remove(0);
    let mut original: serde_json::Value =
        serde_json::from_str(old["stats"].as_str().unwrap()).unwrap();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .build()?;
    let mut inputs = Vec::new();
    for batch in scan.scan_metadata(&engine)? {
        inputs.push(PlanBuilder::relation_source(retain_scan_files(
            &executor, batch?,
        )?));
    }
    let mut files = PlanBuilder::union_all(inputs)?;
    if extended_stats {
        files = files.project_patch(|p| {
            p.drop("stats")
                .drop_at([STATS_PARSED_NAME], "maxValues")
                .drop_at([STATS_PARSED_NAME], TIGHT_BOUNDS)
                .append_at(
                    [STATS_PARSED_NAME],
                    StructField::not_null("extension", DataType::STRING),
                    lit("custom"),
                )
                .append_at(
                    [STATS_PARSED_NAME, "minValues"],
                    StructField::nullable("historical", DataType::LONG),
                    lit(17i64),
                )
        })?;
        original.as_object_mut().unwrap().remove("maxValues");
        original.as_object_mut().unwrap().remove(TIGHT_BOUNDS);
        original["extension"] = json!("custom");
        original["minValues"]["historical"] = json!(17);
    }
    let files = executor.execute_and_retain("files", files.build()?)?;
    let new_dv = json!({"storageType": "i", "pathOrInlineDv": "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L", "sizeInBytes": 44, "cardinality": 6});
    let mut requests = vec![json!({"path":old["path"],"deletionVector":new_dv})];
    if include_unmatched {
        requests.push(json!({"path":"missing.parquet","deletionVector":new_dv}));
    }
    let descriptors = stage_descriptors(&executor, requests)?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    txn.commit_timestamp = 1234;
    let fresh = make_ref(
        &executor,
        &[add_with_stats("fresh", Stats::with_num_records(3))
            .with_stats_schema(txn.stats_schema()?)],
    )?;
    // WHEN: commit the DV update and an ordinary Add with the transaction's write stats schema.
    if version == 0 {
        txn.stage_file_additions_ref(fresh)?;
        txn.stage_deletion_vector_updates_ref(descriptors, files)?;
    } else {
        txn.stage_deletion_vector_updates_ref(descriptors, files)?;
        txn.stage_file_additions_ref(fresh)?;
    }
    txn.commit_declarative(&engine, &FileSystemCommitter)?
        .unwrap_committed();
    // THEN: only the replacement Add is widened, and both DV actions preserve the scan fields.
    let committed = crate::Snapshot::builder_for(url.clone()).build(&engine)?;
    let adds = test_utils::read_actions_from_commit(&url, committed.version(), "add").unwrap();
    let removes =
        test_utils::read_actions_from_commit(&url, committed.version(), "remove").unwrap();
    assert_eq!((adds.len(), removes.len()), (2, 1));
    let fresh = adds.iter().find(|add| add["path"] == "fresh").unwrap();
    let fresh_stats: serde_json::Value =
        serde_json::from_str(fresh["stats"].as_str().unwrap()).unwrap();
    assert_eq!(fresh_stats["numRecords"], 3);
    assert!(fresh_stats.get("extension").is_none());
    assert!(fresh_stats["minValues"].get("historical").is_none());
    let replacement = adds.iter().find(|add| add["path"] == old["path"]).unwrap();
    assert_eq!(replacement["deletionVector"], new_dv);
    assert_eq!(replacement["dataChange"], true);
    assert_eq!(removes[0]["dataChange"], true);
    assert_eq!(removes[0]["deletionTimestamp"], 1234);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(removes[0]["stats"].as_str().unwrap()).unwrap(),
        original
    );
    assert_eq!(removes[0]["deletionVector"], old["deletionVector"]);
    for field in [
        "path",
        "size",
        "modificationTime",
        "tags",
        "partitionValues",
    ] {
        assert_eq!(replacement[field], old[field]);
    }
    let mut active = Vec::new();
    for batch in committed.scan_builder().build()?.scan_metadata(&engine)? {
        active = batch?.visit_scan_files(active, |files, file| files.push(file))?;
    }
    assert_eq!(active.len(), 2);
    assert_eq!(
        active
            .iter()
            .find(|file| file.path != "fresh")
            .unwrap()
            .dv_info
            .cardinality()?,
        Some(6)
    );
    original["tightBounds"] = json!(false);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(replacement["stats"].as_str().unwrap()).unwrap(),
        original,
    );
    Ok(())
}

#[rstest]
#[case::partial_match(&["a", "b"], &["a"], &["a"])]
#[case::multiple_matches(&["a", "c"], &["c", "a"], &["a", "c"])]
#[case::unmatched(&["a"], &["b"], &[])]
#[case::unrelated_files(&["a"], &["a", "b"], &["a"])]
#[case::empty(&[], &["b"], &[])]
fn only_matching_paths_produce_dv_updates(
    #[case] requests: &[&str],
    #[case] files: &[&str],
    #[case] expected_paths: &[&str],
    #[values(("i","00000"), ("u","ab^-aqEH.-t@S}K{vb[*k^"), ("p","s3://bucket/dv.bin"))] descriptor: (&str, &str),
) -> Result<()> {
    // GIVEN: a DV-enabled table with a regular Add that does not require statistics.
    let (engine, snapshot, _dir) = load_test_table("table-with-dv-small")?;
    let executor = SyncPlanExecutor::default();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Delete, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(engine.as_ref())?;
    let stats_schema = txn.stats_schema()?;
    txn.stage_file_additions_ref(make_ref(
        &executor,
        &[add(Some("fresh"), Some(1), Some(1)).with_stats_schema(stats_schema.clone())],
    )?)?;
    let descriptors = stage_descriptors(
        &executor,
        requests.iter().map(|path| {
            json!({"path":path, "deletionVector":{
                "storageType":descriptor.0,"pathOrInlineDv":descriptor.1,"sizeInBytes":4,"cardinality":1
            }})
        }),
    )?;
    let scan = stage_rows(
        &executor,
        scan_row_schema_with_parsed_columns(true, Some(stats_schema.clone()), None)?,
        files.iter().map(|path| {
            json!({
                "path":path, "size":10, "modificationTime":100,
                "stats_parsed": (*path != "b").then(|| json!({"numRecords":2, "tightBounds":true})),
                "fileConstantValues":{"partitionValues":{}}
            })
        }),
    )?;
    // WHEN: the transaction projects the matched paths before validation.
    txn.stage_deletion_vector_updates_ref(descriptors, scan)?;
    let dv_updates = txn.prepare_dv_updates(&executor)?.unwrap();
    let plan = PlanBuilder::relation_source(dv_updates.clone()).build()?;

    // THEN: each matched path has one Add and one Remove in separate retained rows.
    let mut add_paths = Vec::new();
    let mut remove_paths = Vec::new();
    for batch in executor.execute_plan(plan)?.into_data()? {
        let batch = batch?.try_into_record_batch()?;
        let add = batch[ADD_NAME].as_struct();
        let remove = batch[REMOVE_NAME].as_struct();
        for row in 0..batch.num_rows() {
            assert_ne!(add.is_valid(row), remove.is_valid(row));
            let (action, paths) = if add.is_valid(row) {
                (add, &mut add_paths)
            } else {
                (remove, &mut remove_paths)
            };
            let path = action["path"].as_string::<i32>().value(row);
            let bounds = action["stats"].as_struct()["tightBounds"].as_boolean();
            assert!(bounds.is_valid(row) && bounds.value(row));
            assert!(batch["replacedDv"].as_struct().is_valid(row));
            assert_eq!(batch["path"].as_string::<i32>().value(row), path);
            paths.push(path.to_owned());
        }
    }
    for mut paths in [add_paths, remove_paths] {
        paths.sort_unstable();
        assert_eq!(paths, expected_paths);
    }
    assert_eq!(
        txn.validate_file_actions(engine.as_ref(), &executor, Some(dv_updates))?
            .num_dv_updates,
        expected_paths.len() as u64
    );
    Ok(())
}

#[rstest]
#[case::preserve(None)]
#[case::missing_base_id(Some(("baseRowId", json!(null))))]
#[case::negative_base_id(Some(("baseRowId", json!(-1))))]
#[case::missing_commit_version(Some(("defaultRowCommitVersion", json!(null))))]
#[case::negative_commit_version(Some(("defaultRowCommitVersion", json!(-1))))]
fn dv_replacements_validate_and_preserve_row_ids(
    #[case] invalid_field: Option<(&str, serde_json::Value)>,
    #[values(false, true)] row_tracking_enabled: bool,
    #[values(false, true)] connector_assigned: bool,
) -> Result<()> {
    // GIVEN: even before enablement, row tracking support assigns IDs to the original Adds.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    let mut create = create_table(
        dir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true, // data_change
    )
    .with_table_properties([
        ("delta.feature.rowTracking", "supported"),
        (
            "delta.enableRowTracking",
            if row_tracking_enabled {
                "true"
            } else {
                "false"
            },
        ),
        ("delta.enableDeletionVectors", "true"),
    ])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let stats_schema = create.stats_schema()?;
    create.stage_file_additions_ref(make_ref(
        &executor,
        &["a", "b"].map(|path| {
            add_with_stats(path, Stats::with_num_records(5)).with_stats_schema(stats_schema.clone())
        }),
    )?)?;
    create
        .commit_declarative(&engine, &FileSystemCommitter)?
        .unwrap_committed();
    let url = url::Url::from_directory_path(dir.path()).unwrap();
    let old = test_utils::read_actions_from_commit(&url, 0, ADD_NAME).unwrap();
    let snapshot = crate::Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut txn = snapshot
        .update_table(
            UpdateTableOperation::Update,
            "test-engine",
            true, /* data_change */
        )
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    if row_tracking_enabled {
        txn.ack_row_tracking_preservation();
    }
    let fresh_base = if connector_assigned { 20 } else { 10 };
    let fresh = if connector_assigned {
        stage_rows(
            &executor,
            tracked_add_schema(stats_schema),
            [tracked_add(
                "fresh",
                Some(fresh_base),
                Some(1), /* version */
                2,       /* records */
            )],
        )?
    } else {
        make_ref(
            &executor,
            &[add_with_stats("fresh", Stats::with_num_records(2)).with_stats_schema(stats_schema)],
        )?
    };
    txn.stage_file_additions_ref(fresh)?;
    let stats = txn.stats_schema()?;
    for (index, file) in old.iter().enumerate() {
        let stats = if index == 0 {
            stats.clone()
        } else {
            Arc::new(StructType::try_new(stats.fields().rev().cloned())?)
        };
        let mut constants = json!({"partitionValues":{}, "baseRowId":file["baseRowId"],
            "defaultRowCommitVersion":file["defaultRowCommitVersion"]});
        if let Some((name, value)) = &invalid_field {
            constants[*name] = value.clone();
        }
        let scan = stage_rows(
            &executor,
            scan_row_schema_with_parsed_columns(true, Some(stats), None)?,
            [json!({
                "path":file["path"], "modificationTime":file["modificationTime"], "size":file["size"],
                "stats": r#"{"legacy":true}"#,
                "stats_parsed":{"numRecords":5, "minValues":{"id":index}},
                "fileConstantValues":constants
            })],
        )?;
        let descriptors = stage_descriptors(
            &executor,
            [
                json!({"path":file["path"],"deletionVector":{"storageType":"i","pathOrInlineDv":"00000","sizeInBytes":4,"cardinality":1}}),
            ],
        )?;
        txn.stage_deletion_vector_updates_ref(descriptors, scan)?;
    }

    // WHEN: the transaction commits both DV updates and the fresh Add.
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);
    // THEN: invalid IDs leave the table at version 0. Otherwise, only the fresh Add gets new IDs.
    if invalid_field.is_some() {
        assert_result_error_with_message(
            result,
            "requires preserving pre-existing baseRowId and defaultRowCommitVersion",
        );
        assert_eq!(
            crate::Snapshot::builder_for(url).build(&engine)?.version(),
            0
        );
        return Ok(());
    }
    result?.unwrap_committed();
    let adds = test_utils::read_actions_from_commit(&url, 1, ADD_NAME).unwrap();
    let removes = test_utils::read_actions_from_commit(&url, 1, REMOVE_NAME).unwrap();
    assert_eq!(adds.len(), old.len() + 1);
    assert_eq!(removes.len(), old.len());
    for (index, file) in old.into_iter().enumerate() {
        assert!(removes.iter().any(|remove| remove["path"] == file["path"]));
        let replacement = adds.iter().find(|add| add["path"] == file["path"]).unwrap();
        let stats: serde_json::Value =
            serde_json::from_str(replacement["stats"].as_str().unwrap()).unwrap();
        assert_eq!(
            stats,
            json!({"numRecords":5, "tightBounds":false, "minValues":{"id":index}})
        );
        assert_eq!(replacement["baseRowId"], file["baseRowId"]);
        assert_eq!(
            replacement["defaultRowCommitVersion"],
            file["defaultRowCommitVersion"]
        );
    }
    let fresh = adds.iter().find(|add| add["path"] == "fresh").unwrap();
    assert_eq!(fresh["baseRowId"], fresh_base);
    assert_eq!(fresh["defaultRowCommitVersion"], 1);
    let domains = test_utils::read_actions_from_commit(&url, 1, DOMAIN_METADATA_NAME).unwrap();
    let tracking = domains
        .iter()
        .find(|domain| domain["domain"] == ROW_TRACKING_DOMAIN_NAME)
        .unwrap();
    assert_eq!(
        parse_row_tracking_high_water_mark(tracking["configuration"].as_str().unwrap())?,
        fresh_base + 1
    );
    Ok(())
}

fn stage_descriptors(
    executor: &SyncPlanExecutor,
    rows: impl IntoIterator<Item = serde_json::Value>,
) -> KernelResult<RelationRef> {
    // Keep the file path when parsing a test descriptor with a missing required field.
    let descriptor = schema_with_all_fields_nullable(DeletionVectorDescriptor::schema_ref());
    stage_rows(
        executor,
        schema_ref! {
            nullable "path": STRING,
            nullable "deletionVector": (descriptor),
        },
        rows,
    )
}

fn retain_scan_files(
    executor: &SyncPlanExecutor,
    metadata: ScanMetadata,
) -> KernelResult<RelationRef> {
    let batch = metadata
        .scan_files
        .apply_selection_vector()?
        .try_into_record_batch()?;
    let schema: StructType = batch
        .schema()
        .try_into_kernel()
        .map_err(KernelError::from)?;
    executor.create_ref("scan", Arc::new(schema), batch)
}

#[rstest]
#[case::same_dv_id("sameDvId", "same DV identity")]
#[case::decreasing_cardinality("smallerDv", "cardinality must not decrease")]
#[case::null_descriptor("nullDv", "storageType")]
#[case::invalid_new_descriptor("newOffset", "inline deletion vectors must not carry an offset")]
#[case::invalid_old_descriptor("oldOffset", "inline deletion vectors must not carry an offset")]
#[case::bad_partitions("badPartitions", "partitionValues")]
#[case::missing_stats("badStats", "numRecords")]
#[case::negative_count("negativeCount", "numRecords")]
#[case::duplicate_add("extraAdd", "multiple AddFile actions")]
#[case::duplicate_remove("extraRemove", "multiple RemoveFile actions")]
#[case::duplicate_update("extraUpdate", "multiple AddFile actions")]
fn invalid_deletion_vector_transaction_leaves_log_unchanged(
    #[case] scenario: &str,
    #[case] expected: &str,
) -> Result<()> {
    // GIVEN: a matched update with invalid metadata or a conflicting staged action.
    let (url, _dir) = crate::unit_test_utils::copy_test_table("table-with-dv-small")?;
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    let snapshot = crate::Snapshot::builder_for(url.clone()).build(&engine)?;
    let version = snapshot.version();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Delete, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    let dv = json!({"storageType":"i","pathOrInlineDv":"00000","sizeInBytes":4,"cardinality":1});
    let mut old_dv = serde_json::Value::Null;
    let mut new_dv = dv.clone();
    match scenario {
        "sameDvId" => {
            old_dv = dv;
            new_dv["cardinality"] = json!(2);
        }
        "smallerDv" => {
            old_dv = dv;
            old_dv["cardinality"] = json!(2);
            old_dv["pathOrInlineDv"] = json!("11111");
        }
        "nullDv" => new_dv = serde_json::Value::Null,
        "newOffset" => new_dv["offset"] = json!(0),
        "oldOffset" => {
            old_dv = dv;
            old_dv["offset"] = json!(0);
        }
        _ => (),
    }
    let descriptors =
        stage_descriptors(&executor, [json!({"path":"file","deletionVector":new_dv})])?;
    let stats = match scenario {
        "badStats" => json!(null),
        "negativeCount" => json!({"numRecords":-1}),
        _ => json!({"numRecords":5}),
    };
    let scan = stage_rows(
        &executor,
        scan_row_schema_with_parsed_columns(true, Some(txn.stats_schema()?), None)?,
        [json!({
            "path":"file", "size":10, "modificationTime":100, "stats_parsed":stats,
            "deletionVector":old_dv,
            "fileConstantValues":{"partitionValues":if scenario=="badPartitions" { json!({"extra":"x"}) } else { json!({}) }}
        })],
    )?;
    match scenario {
        "extraAdd" => txn.stage_file_additions_ref(make_ref(
            &executor,
            &[add_with_stats("file", Stats::with_num_records(5))
                .with_stats_schema(txn.stats_schema()?)],
        )?)?,
        "extraRemove" => txn.stage_file_removals_ref(scan.clone())?,
        "extraUpdate" => {
            txn.stage_deletion_vector_updates_ref(descriptors.clone(), scan.clone())?
        }
        _ => (),
    }
    // WHEN: commit validates both sides of the update together with the staged actions.
    txn.stage_deletion_vector_updates_ref(descriptors, scan)?;
    // THEN: validation identifies the failure before a log version is published.
    assert_result_error_with_message(
        txn.commit_declarative(&engine, &FileSystemCommitter),
        expected,
    );
    assert_eq!(
        crate::Snapshot::builder_for(url).build(&engine)?.version(),
        version
    );
    Ok(())
}

#[rstest]
#[case::empty_requests(false, false, None)]
#[case::matched_without_ack(true, false, Some("ack_row_tracking_preservation"))]
#[case::matched_with_ack(true, true, Some("Cannot add and remove data in the same transaction"))]
fn append_with_dv_requests_validates_only_matched_updates(
    #[case] request_update: bool,
    #[case] acknowledge_row_tracking: bool,
    #[case] expected_error: Option<&str>,
) -> Result<()> {
    // GIVEN: one active file on a table with DVs, row tracking and CDF enabled.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    let mut create = create_table(
        dir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([
        ("delta.enableDeletionVectors", "true"),
        ("delta.enableChangeDataFeed", "true"),
        ("delta.enableRowTracking", "true"),
    ])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let stats = create.stats_schema()?;
    let file =
        |path| add_with_stats(path, Stats::with_num_records(5)).with_stats_schema(stats.clone());
    create.stage_file_additions_ref(make_ref(&executor, &[file("existing")])?)?;
    let snapshot = create
        .commit_declarative(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .build()?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_execution_mode::<Declarative>()
        .build(&engine)?;

    // WHEN: append a fresh file and stage an empty request relation or a DV for the existing file.
    txn.stage_file_additions_ref(make_ref(&executor, &[file("fresh")])?)?;
    if acknowledge_row_tracking {
        txn.ack_row_tracking_preservation();
    }
    let request = json!({
        "path": "existing",
        "deletionVector": {
            "storageType": "i", "pathOrInlineDv": "00000", "sizeInBytes": 4, "cardinality": 1
        }
    });
    let descriptors = stage_descriptors(&executor, request_update.then_some(request))?;
    for batch in scan.scan_metadata(&engine)? {
        txn.stage_deletion_vector_updates_ref(
            descriptors.clone(),
            retain_scan_files(&executor, batch?)?,
        )?;
    }

    // THEN: the append succeeds with empty requests. A match triggers the row-tracking and CDF
    // guards.
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);
    if let Some(error) = expected_error {
        assert_result_error_with_message(result, error);
    } else {
        assert_eq!(result?.unwrap_post_commit_snapshot().version(), 1);
    }
    Ok(())
}

#[rstest]
#[case::disabled_with_no_rows(false, false, true, false, Some("deletionVectors"))]
#[case::append_only_with_rows(true, true, true, true, Some("Append-only"))]
#[case::append_only_without_rows(true, true, true, false, None)]
#[case::append_only_reorganization(true, true, false, true, None)]
fn dv_commit_checks_effective_table_features(
    #[case] dv_enabled: bool,
    #[case] append_only: bool,
    #[case] data_change: bool,
    #[case] has_update: bool,
    #[case] expected: Option<&str>,
) -> Result<()> {
    // GIVEN: a table with five visible rows in one file.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    let mut create = create_table(
        dir.path().to_string_lossy(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true,
    )
    .with_table_properties([
        ("delta.enableDeletionVectors", dv_enabled.to_string()),
        ("delta.appendOnly", append_only.to_string()),
    ])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let add_schema = schema_ref! {
        ..(crate::transaction::mandatory_add_file_schema().fields().cloned()),
        nullable "stats": (create.stats_schema()?),
    };
    let write_file = |path: &str, rows: &RecordBatch| -> KernelResult<RelationRef> {
        let bytes = record_batch_to_bytes(rows);
        let size = bytes.len();
        std::fs::write(dir.path().join(path), bytes)?;
        stage_rows(
            &executor,
            add_schema.clone(),
            [json!({
                "path": path, "size": size, "modificationTime": 100, "partitionValues": {},
                "stats": {"numRecords": rows.num_rows()}
            })],
        )
    };
    let rows = RecordBatch::try_from_iter([("id", vec![10i64, 20, 30, 40, 50].into_arrow_array())])
        .map_err(KernelError::from)?;
    let source = "source.parquet";
    create.stage_file_additions_ref(write_file(source, &rows)?)?;
    let snapshot = create
        .commit_declarative(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    let table_root = snapshot.table_root().clone();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .build()?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", data_change)
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    // WHEN: mask the middle row, copying it into a second file in the same commit for a reorg.
    let row_index = 2;
    let request = if has_update {
        let path = DeletionVectorPath::new(table_root, String::new());
        let mut file = std::fs::File::create(path.absolute_path()?.to_file_path().unwrap())
            .map_err(KernelError::from)?;
        let mut writer = StreamingDeletionVectorWriter::new(&mut file);
        let mut dv = KernelDeletionVector::new();
        dv.add_deleted_row_indexes([row_index as u64]);
        let descriptor = writer.write_deletion_vector(dv)?.to_descriptor(&path);
        writer.finalize()?;
        if !data_change {
            txn.stage_file_additions_ref(write_file("copied.parquet", &rows.slice(row_index, 1))?)?;
        }
        Some(json!({"path": source, "deletionVector": descriptor}))
    } else {
        None
    };
    let descriptors = stage_descriptors(&executor, request)?;
    for batch in scan.scan_metadata(&engine)? {
        let files = retain_scan_files(&executor, batch?)?;
        let staged = txn.stage_deletion_vector_updates_ref(descriptors.clone(), files);
        if !dv_enabled {
            assert_result_error_with_message(staged, expected.unwrap());
            assert!(txn.staged_data_changes.dv_updates.is_empty());
            return Ok(());
        }
        staged?;
    }
    // THEN: append-only rejects a deletion. Both a no-op and a reorg preserve every visible row.
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);
    if let Some(expected) = expected {
        assert_result_error_with_message(result, expected);
    } else {
        let snapshot = result?.unwrap_post_commit_snapshot();
        let mut ids = Vec::new();
        for batch in snapshot.scan_builder().build()?.execute(Arc::new(engine))? {
            let batch = batch?.try_into_record_batch()?;
            ids.extend_from_slice(batch["id"].as_primitive::<Int64Type>().values());
        }
        ids.sort_unstable();
        assert_eq!(ids, [10, 20, 30, 40, 50]);
    }
    Ok(())
}

fn tracked_add(
    path: &str,
    base: Option<i64>,
    version: Option<i64>,
    records: i64,
) -> serde_json::Value {
    json!({
        "path": path, "partitionValues": {}, "size": 10, "modificationTime": 100,
        "tags": {"source": path}, "baseRowId": base, "defaultRowCommitVersion": version,
        "stats": {"numRecords": records},
    })
}

fn tracked_add_schema(stats: SchemaRef) -> SchemaRef {
    schema_ref! {
        ..(crate::transaction::mandatory_add_file_schema().fields()),
        nullable "stats": (stats),
        nullable "tags": { STRING => nullable STRING },
        nullable "baseRowId": LONG,
        nullable "defaultRowCommitVersion": LONG,
    }
}

fn active_files(
    snapshot: crate::SnapshotRef,
    engine: &dyn Engine,
) -> Result<Vec<serde_json::Value>> {
    let mut batches = Vec::new();
    for batch in snapshot.scan_builder().build()?.scan_metadata(engine)? {
        batches.push(
            batch?
                .scan_files
                .apply_selection_vector()?
                .try_into_record_batch()?,
        );
    }
    Ok(json_rows(&batches, false /* explicit_nulls */)?)
}

fn create_tracked_files(
    url: &url::Url,
    enabled: bool,
    base: i64,
) -> Result<(crate::SnapshotRef, DelegatingEngine, Arc<SyncPlanExecutor>)> {
    let executor = Arc::new(SyncPlanExecutor::default());
    let engine =
        DelegatingEngine::new(Arc::new(SyncEngine::new())).with_plan_executor(executor.clone());
    let mut create = create_table(
        url.as_str(),
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true, // data_change
    )
    .with_table_properties([
        ("delta.feature.rowTracking", "supported"),
        (
            "delta.enableRowTracking",
            if enabled { "true" } else { "false" },
        ),
    ])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let schema = tracked_add_schema(create.stats_schema()?);
    let mut old = tracked_add(
        "old",
        Some(base),
        Some(0), /* version */
        3,       /* records */
    );
    old["tags"] = json!({"source": "original"});
    create.stage_file_additions_ref(stage_rows(
        &executor,
        schema,
        [
            tracked_add(
                "earlier",
                Some(0), /* base */
                Some(0), /* version */
                3,       /* records */
            ),
            old,
            tracked_add(
                "empty",
                Some(13), /* base */
                Some(0),  /* version */
                0,        /* records */
            ),
        ],
    )?)?;
    let snapshot = create
        .commit_declarative(&engine, &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    Ok((snapshot, engine, executor))
}

#[rstest]
#[case::preserve("old", Some(10), Some(0), 3, None)]
#[case::null_base("old", None, Some(0), 3, Some("non-negative baseRowId"))]
#[case::null_version("old", Some(10), None, 3, Some("non-negative defaultRowCommitVersion"))]
#[case::null_both("old", None, None, 3, Some("non-negative baseRowId"))]
#[case::old_above_mark("old", Some(50), Some(0), 3, Some("implies a recommit"))]
#[case::changed_version("old", Some(10), Some(1), 3, Some("fresh baseRowId above"))]
#[case::crosses_mark("old", Some(10), Some(0), 4, Some("implies a recommit"))]
#[case::stale_version("other", Some(13), Some(0), 3, Some("implies a recommit"))]
#[case::reused_ids("other", Some(12), Some(1), 3, Some("fresh baseRowId above"))]
#[case::same_base("other", Some(25), Some(1), 1, Some("overlapping fresh row ID ranges"))]
#[case::shared_endpoint("other", Some(18), Some(1), 3, Some("overlapping fresh row ID ranges"))]
#[case::nested_range(
    "other",
    Some(22),
    Some(1),
    1,
    Some("overlapping fresh row ID ranges [20..=24] for 'new' and [22..=22] for 'other'")
)]
fn staged_row_tracking_on_active_and_fresh_paths(
    #[case] path: &str,
    #[case] base: Option<i64>,
    #[case] version: Option<i64>,
    #[case] records: i64,
    #[case] error: Option<&str>,
    #[values(false, true)] enabled: bool,
) -> Result<()> {
    // GIVEN: An active file uses IDs 10 through 12 from its first commit.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = url::Url::from_directory_path(dir.path()).unwrap();
    let (snapshot, engine, executor) = create_tracked_files(&url, enabled, 10 /* base */)?;
    assert_eq!(
        snapshot
            .reader()
            .get_row_tracking_high_water_mark(&engine)?,
        Some(12)
    );

    // WHEN: Stage the candidate and fresh ranges out of order. A gap before IDs 20-26
    // can hide an overlap from a check that compares the total row count to the ID span.
    let mut txn = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    let schema = tracked_add_schema(txn.stats_schema()?);
    txn.stage_file_additions_ref(stage_rows(
        &executor,
        schema.clone(),
        [
            tracked_add(path, base, version, records),
            tracked_add(
                "first",
                Some(13), /* base */
                Some(1),  /* version */
                1,        /* records */
            ),
            tracked_add(
                "last",
                Some(25), /* base */
                Some(1),  /* version */
                2,        /* records */
            ),
        ],
    )?)?;
    txn.stage_file_additions_ref(stage_rows(
        &executor,
        schema,
        [tracked_add(
            "new",
            Some(20), /* base */
            Some(1),  /* version */
            5,        /* records */
        )],
    )?)?;
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);

    // THEN: Invalid assignments prevent publication. Valid ranges advance the mark to 26.
    if let Some(message) = error {
        assert_result_error_with_message(result, message);
        assert_eq!(
            crate::Snapshot::builder_for(url).build(&engine)?.version(),
            0
        );
        return Ok(());
    }
    let snapshot = result?.unwrap_post_commit_snapshot();
    assert_eq!(
        snapshot
            .reader()
            .get_row_tracking_high_water_mark(&engine)?,
        Some(26)
    );
    let files = active_files(snapshot, &engine)?;
    assert_eq!(files.len(), 6);
    for (path, base, version) in [
        ("first", 13, 1),
        ("earlier", 0, 0),
        ("empty", 13, 0),
        ("old", 10, 0),
        ("last", 25, 1),
        ("new", 20, 1),
    ] {
        let file = files.iter().find(|file| file["path"] == path).unwrap();
        let add = &file["fileConstantValues"];
        assert_eq!(add["baseRowId"], base);
        assert_eq!(add["defaultRowCommitVersion"], version);
        assert_eq!(add["tags"], json!({"source": path}));
    }
    Ok(())
}

#[rstest]
#[case::negative_base(Some(-1), Some(0), 2, "non-negative baseRowId")]
#[case::negative_version(Some(0), Some(-1), 2, "non-negative defaultRowCommitVersion")]
#[case::future_version(
    Some(0),
    Some(1),
    2,
    "above the commit version (baseRowId=0, defaultRowCommitVersion=1, numRecords=2, \
     commitVersion=0, rowIdHighWaterMark=-1)"
)]
#[case::overflow(Some(i64::MAX), Some(0), 2, "overflow")]
#[case::negative_records(Some(10), Some(0), i64::MIN, "numRecords")]
fn rejects_invalid_staged_row_tracking(
    #[case] base: Option<i64>,
    #[case] version: Option<i64>,
    #[case] records: i64,
    #[case] error: &str,
) -> Result<()> {
    // GIVEN: A connector supplies invalid row tracking metadata for a new file.
    let engine = SyncEngine::in_memory();
    let executor = SyncPlanExecutor::default();
    let mut txn = create_table(
        "memory:///tracked",
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true, // data_change
    )
    .with_table_properties([("delta.enableRowTracking", "true")])
    .with_execution_mode::<Declarative>()
    .build(&engine)?;
    let schema = tracked_add_schema(txn.stats_schema()?);
    txn.stage_file_additions_ref(stage_rows(
        &executor,
        schema,
        [tracked_add("new", base, version, records)],
    )?)?;

    // WHEN/THEN: The shared pre-commit plan rejects the input before action preparation.
    assert_result_error_with_message(txn.validate_file_actions(&engine, &executor, None), error);
    Ok(())
}

#[rstest]
fn staging_rejects_row_tracking_when_unsupported_or_suspended(
    #[values(false, true)] suspended: bool,
) -> Result<()> {
    // GIVEN: A table without row tracking support or with assignment suspended.
    let mut txn = create_table(
        "memory:///untracked",
        schema_ref! { not_null "id": LONG },
        "test-engine",
        true, // data_change
    )
    .with_table_properties(suspended.then_some(("delta.feature.rowTracking", "supported")))
    .with_execution_mode::<Declarative>()
    .build(&SyncEngine::in_memory())?;
    if suspended {
        let config = &txn.effective_table_config;
        let metadata = config
            .metadata()
            .clone()
            .with_configuration_entry("delta.rowTrackingSuspended", "true");
        txn.replace_effective_table_config(TableConfiguration::try_new_with_schema(
            config,
            metadata,
            config.logical_schema(),
        )?);
    }
    // WHEN: An unevaluated relation declares the tracking columns.
    let adds = RelationRef::new("unmaterialized", tracked_add_schema(txn.stats_schema()?));
    let result = txn.stage_file_additions_ref(adds);

    // THEN: Staging rejects the schema before retaining the relation or inspecting values.
    let cause = if suspended {
        "delta.rowTrackingSuspended is true"
    } else {
        "protocol does not support row tracking"
    };
    assert_result_error_with_message(result, cause);
    assert!(txn.staged_data_changes.add_files.is_empty());
    Ok(())
}

#[rstest]
#[case::recommit(false, 0, 0, 3, None, Ok(12))]
#[case::empty_fresh(false, 100, 1, 0, None, Ok(12))]
#[case::empty_recommit(false, 13, 0, 0, None, Ok(12))]
#[case::last_id(false, i64::MAX, 1, 1, None, Ok(i64::MAX))]
#[case::blind_append(true, 13, 1, 1, None, Ok(13))]
#[case::blind_recommit(true, 0, 0, 3, None, Err("blind append"))]
#[case::below_fresh_range(false, 20, 1, 5, Some(23), Err("calculated value 24"))]
#[case::at_fresh_end(false, 20, 1, 5, Some(24), Ok(24))]
#[case::reserve_above_fresh(false, 20, 1, 5, Some(40), Ok(40))]
#[case::below_snapshot(false, 0, 0, 3, Some(11), Err("calculated value 12"))]
#[case::reserve_on_recommit(false, 0, 0, 3, Some(15), Ok(15))]
fn connector_assignments_respect_the_row_id_high_water_mark(
    #[case] blind: bool,
    #[case] base: i64,
    #[case] version: i64,
    #[case] records: i64,
    #[case] provided: Option<i64>,
    #[case] expected: std::result::Result<i64, &str>,
) -> Result<()> {
    // GIVEN: The earlier file uses IDs 0 through 2 and a second file uses IDs 10 through 12.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = url::Url::from_directory_path(dir.path()).unwrap();
    let (snapshot, engine, executor) =
        create_tracked_files(&url, true /* enabled */, 10 /* base */)?;
    let mut builder = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .with_execution_mode::<Declarative>();
    if blind {
        builder = builder.with_blind_append();
    }
    let mut txn = builder.build(&engine)?;
    if let Some(mark) = provided {
        txn = txn.with_row_tracking_high_water_mark(mark)?;
    }
    let path = match (version, records) {
        (0, 0) => "empty",
        (0, _) => "earlier",
        _ => "fresh",
    };
    // A distinct tag proves the scan sees this Add even when its row IDs are unchanged.
    let mut add = tracked_add(path, Some(base), Some(version), records);
    add["tags"] = json!({"source": "update"});
    txn.stage_file_additions_ref(stage_rows(
        &executor,
        tracked_add_schema(txn.stats_schema()?),
        [add],
    )?)?;

    // WHEN: Commit the supplied assignment without allocating any IDs in Kernel.
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);

    // THEN: An explicit mark must cover the previous mark and every fresh ID.
    let expected_mark = match expected {
        Ok(mark) => mark,
        Err(message) => {
            assert_result_error_with_message(result, message);
            assert_eq!(
                crate::Snapshot::builder_for(url).build(&engine)?.version(),
                0
            );
            return Ok(());
        }
    };
    let snapshot = result?.unwrap_post_commit_snapshot();
    assert_eq!(
        snapshot
            .reader()
            .get_row_tracking_high_water_mark(&engine)?,
        Some(expected_mark)
    );
    let files = active_files(snapshot, &engine)?;
    let file = files.iter().find(|file| file["path"] == path).unwrap();
    let values = &file["fileConstantValues"];
    assert_eq!(values["tags"], json!({"source": "update"}));
    assert_eq!(values["baseRowId"], base);
    assert_eq!(values["defaultRowCommitVersion"], version);
    if provided.is_none() && (version == 0 || records == 0) {
        let domains = test_utils::read_actions_from_commit(&url, 1, DOMAIN_METADATA_NAME).unwrap();
        assert!(
            domains
                .iter()
                .all(|domain| domain["domain"] != ROW_TRACKING_DOMAIN_NAME)
        );
    }
    Ok(())
}

#[rstest]
#[case::last_two_ids(i64::MAX - 4, 1, None)]
#[case::first_id_overflows(i64::MAX - 2, 1, Some("overflow LONG"))]
#[case::last_id_overflows(i64::MAX - 3, 1, Some("overflow LONG"))]
#[case::count_overflows(10, i64::MAX, Some("overflowed"))]
fn kernel_assignment_after_connector_ids_reaches_long_max_and_rejects_overflow(
    #[case] base: i64,
    #[case] records: i64,
    #[case] error: Option<&str>,
) -> Result<()> {
    // GIVEN: The connector assigned three IDs starting at base in the previous commit.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = url::Url::from_directory_path(dir.path()).unwrap();
    let (snapshot, engine, executor) = create_tracked_files(&url, true /* enabled */, base)?;

    // WHEN: Kernel assigns IDs for two new files without connector-supplied tracking fields.
    let mut txn = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    let stats = txn.stats_schema()?;
    txn.stage_file_additions_ref(make_ref(
        &executor,
        &[
            add_with_stats("a", Stats::with_num_records(records)).with_stats_schema(stats.clone()),
            add_with_stats("b", Stats::with_num_records(1)).with_stats_schema(stats),
        ],
    )?)?;
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);

    // THEN: Kernel can allocate through LONG_MAX but cannot publish an overflowing range.
    if let Some(message) = error {
        assert_result_error_with_message(result, message);
        assert_eq!(
            crate::Snapshot::builder_for(url).build(&engine)?.version(),
            0
        );
    } else {
        let snapshot = result?.unwrap_post_commit_snapshot();
        assert_eq!(
            snapshot
                .reader()
                .get_row_tracking_high_water_mark(&engine)?,
            Some(i64::MAX)
        );
        let files = active_files(snapshot, &engine)?;
        let mut bases: Vec<_> = files
            .iter()
            .filter(|file| file["path"] == "a" || file["path"] == "b")
            .map(|file| file["fileConstantValues"]["baseRowId"].as_i64().unwrap())
            .collect();
        bases.sort_unstable();
        assert_eq!(bases, [i64::MAX - 1, i64::MAX]);
    }
    Ok(())
}

#[rstest]
#[tokio::test]
async fn malformed_watermark_blocks_fresh_row_ids(
    #[values(false, true)] connector_assigned: bool,
) -> Result<()> {
    // GIVEN: A later commit replaces a valid row tracking domain with a missing high-water mark.
    let dir = tempfile::tempdir().map_err(KernelError::from)?;
    let url = url::Url::from_directory_path(dir.path()).unwrap();
    let (_, engine, executor) =
        create_tracked_files(&url, true /* enabled */, 10 /* base */)?;
    let domain = json!({"domainMetadata": {
        "domain": ROW_TRACKING_DOMAIN_NAME, "configuration": "{}", "removed": false,
    }});
    add_commit(url.as_str(), &LocalFileSystem::new(), 1, domain.to_string())
        .await
        .unwrap();
    let snapshot = crate::Snapshot::builder_for(&url).build(&engine)?;

    // WHEN: A new file needs fresh IDs, either supplied by the connector or assigned by Kernel.
    let mut txn = snapshot
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .with_execution_mode::<Declarative>()
        .build(&engine)?;
    let stats = txn.stats_schema()?;
    let adds = if connector_assigned {
        stage_rows(
            &executor,
            tracked_add_schema(stats),
            [tracked_add(
                "new",
                Some(13), /* base */
                Some(2),  /* version */
                1,        /* records */
            )],
        )?
    } else {
        make_ref(
            &executor,
            &[add_with_stats("new", Stats::with_num_records(1)).with_stats_schema(stats)],
        )?
    };
    txn.stage_file_additions_ref(adds)?;
    let result = txn.commit_declarative(&engine, &FileSystemCommitter);

    // THEN: Neither mode can assume that the prior ID range is empty and publish a commit.
    assert_result_error_with_message(result, "rowIdHighWaterMark");
    assert_eq!(
        crate::Snapshot::builder_for(url).build(&engine)?.version(),
        1
    );
    Ok(())
}
