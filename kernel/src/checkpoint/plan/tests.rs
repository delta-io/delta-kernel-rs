use std::sync::Arc;

use ::test_utils::add_commit;
use ::test_utils::table_builder::{
    FeatureSet, TableConfig, TestTable, TestTableBuilder, partitioned_schema,
};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::action_reconciliation::file_metadata::build_checkpoint_read_schema;
use crate::action_reconciliation::plan::VERSION;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata, Metadata, Protocol,
};
use crate::arrow::array::{Array as _, AsArray as _, Int64Array, StringArray};
use crate::arrow::compute::{cast, filter, filter_record_batch, is_not_null, or};
use crate::arrow::datatypes::Int64Type;
use crate::arrow::record_batch::RecordBatch;
use crate::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_conversion::TryFromArrow as _;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::{DelegatingEngine, PanicEngine};
use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use crate::plans::ir::nodes::WriteParquet;
use crate::schema::{SchemaStructPatchBuilder, StructType, schema};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::transaction::UpdateTableOperation;
use crate::unit_test_utils::copy_test_table;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{FilteredEngineData, Snapshot, SnapshotRef};

fn selected_batch(data: FilteredEngineData) -> KernelResult<RecordBatch> {
    data.apply_selection_vector()?.try_into_record_batch()
}

fn select_checkpoint_actions(
    batches: &[RecordBatch],
    actions: ActionSet,
) -> KernelResult<Vec<RecordBatch>> {
    batches
        .iter()
        .map(|batch| {
            let include_metadata = actions == ActionSet::ALL
                && batch.column_by_name(CHECKPOINT_METADATA_NAME).is_some();
            let selected = batch.project(
                &actions
                    .output_action_names()
                    .chain(include_metadata.then_some(CHECKPOINT_METADATA_NAME))
                    .map(|name| batch.schema().index_of(name).unwrap())
                    .collect::<Vec<_>>(),
            )?;
            let keep = selected
                .columns()
                .iter()
                .map(|column| is_not_null(column.as_ref()).unwrap())
                .reduce(|left, right| or(&left, &right).unwrap())
                .unwrap();
            Ok(filter_record_batch(&selected, &keep)?)
        })
        .collect()
}

// Apply checkpoint-only payload rules to the imperative reference.
fn checkpoint_reference_batches(
    engine: &dyn Engine,
    batches: &[RecordBatch],
    actions: ActionSet,
    is_v2: bool,
) -> KernelResult<Vec<RecordBatch>> {
    select_checkpoint_actions(batches, actions)?
        .into_iter()
        .map(|batch| {
            let input = Arc::new(StructType::try_from_arrow(batch.schema())?);
            let mut patch = ProjectionStructPatchBuilder::new(&input);
            if actions.live_adds {
                patch = patch.replace_expr_at(["add"], "dataChange", lit(false));
                if !is_v2
                    && input
                        .field_at(&crate::expressions::column_name!("add.stats_parsed"))
                        .is_ok()
                {
                    patch = patch.drop_at(["add"], "stats_parsed");
                }
            }
            if actions.include_tombstones {
                patch = patch
                    .replace_expr_at(["remove"], "dataChange", lit(false))
                    .drop_at(["remove"], "stats")
                    .drop_at(["remove"], "tags");
            }
            let (output, expression) = patch.build()?;
            engine
                .evaluation_handler()
                .new_expression_evaluator(input, expression, output.into())?
                .evaluate(&ArrowEngineData::new(batch))?
                .try_into_record_batch()
        })
        .collect()
}

#[rstest]
#[case("partition_cm/name")]
#[case("app-txn-no-checkpoint")]
#[case("app-txn-checkpoint")]
#[case("v2-checkpoints-parquet-with-sidecars")]
#[case("v2-checkpoints-json-with-sidecars")]
#[case("v2-checkpoints-parquet-without-sidecars")]
#[case("v2-checkpoints-json-without-sidecars")]
#[case("v1-single-part-struct-stats-only")]
#[case("v1-multi-part-struct-stats-only")]
#[case("v1-multi-part-partitioned-struct-stats-only")]
#[case("v2-json-sidecars-struct-stats-only")]
#[case("v2-parquet-sidecars-struct-stats-only")]
fn checkpoint_writes_match_imperative_contents(
    #[case] table: &str,
    #[values(false, true)] with_tail: bool,
    #[values(false, true)] json_stats: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let (table_root, _tempdir) = copy_test_table(table)?;
    let engine = Arc::new(SyncEngine::new());
    let mut snapshot = Snapshot::builder_for(table_root)
        .build(engine.as_ref())
        .unwrap();
    if with_tail {
        let mut action = add("tail.parquet", None);
        if table == "partition_cm/name" {
            let partitions = snapshot
                .table_configuration()
                .build_partition_values_parsed_schema()
                .unwrap();
            let physical_name = partitions.fields().next().unwrap().name();
            assert_ne!(physical_name, "category");
            action["add"]["partitionValues"] = json!({physical_name: "US"});
        }
        let version = snapshot.version() + 1;
        let path = snapshot
            .log_segment()
            .log_root
            .join(&format!("{version:020}.json"))?;
        std::fs::write(path.to_file_path().unwrap(), action.to_string())?;
        snapshot = Snapshot::builder_for(snapshot.table_root().clone())
            .build(engine.as_ref())
            .unwrap();
        assert_eq!(snapshot.version(), version);
    }
    let mut writer = snapshot.create_checkpoint_writer(engine.as_ref())?;
    if !writer.schema_context.is_v2
        && writer
            .snapshot
            .table_properties()
            .checkpoint_write_stats_as_struct
            == Some(true)
    {
        ::test_utils::assert_result_error_with_message(
            writer.declarative_checkpoint_data_plan(&PanicEngine),
            "V1 checkpoint plans require JSON-only statistics",
        );
        let snapshot = writer
            .snapshot
            .clone()
            .update_table(UpdateTableOperation::AlterTable, "test", false)
            .with_table_properties_added([("delta.checkpoint.writeStatsAsStruct", "false")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();
        writer = snapshot.create_checkpoint_writer(engine.as_ref())?;
    }
    writer.schema_context.stats_config.write_stats_as_json = json_stats;
    writer.schema_context.stats_config.write_stats_as_struct = writer
        .snapshot
        .table_properties()
        .checkpoint_write_stats_as_struct
        .unwrap_or(true);
    let expected_path = writer
        .snapshot
        .table_root()
        .join("imperative.checkpoint.parquet")?;
    engine.parquet_handler().write_parquet_file(
        expected_path.clone(),
        Box::new(
            writer
                .checkpoint_data(engine.as_ref())?
                .map(|data| data?.apply_selection_vector()),
        ),
    )?;
    let bytes = engine
        .storage_handler()
        .read_files(vec![(expected_path, None)])?
        .next()
        .unwrap()?;
    let expected = ParquetRecordBatchReaderBuilder::try_new(bytes)?
        .build()?
        .collect::<Result<Vec<_>, _>>()?;
    let actions = writer.checkpoint_actions(engine.as_ref())?;
    let schema = actions.schema().clone();
    let actual_path = writer
        .snapshot
        .table_root()
        .join("declarative.checkpoint.parquet")?;
    let plan = PlanBuilder::write_parquet(
        [actions],
        WriteParquet::new(schema.clone(), actual_path.clone()),
    )?
    .build()?;
    execute(engine.as_ref(), plan)?;
    let bytes = engine
        .storage_handler()
        .read_files(vec![(actual_path, None)])?
        .next()
        .unwrap()?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    assert_eq!(
        &StructType::try_from_arrow(reader.schema().clone())?,
        schema.as_ref()
    );
    let actual = reader.build()?.collect::<Result<Vec<_>, _>>()?;
    let mut outputs = vec![(actual, ActionSet::ALL)];
    if writer.schema_context.is_v2 {
        let (content, non_content) =
            writer.declarative_v2_checkpoint_data_plans(engine.as_ref())?;
        outputs.push((
            execute(engine.as_ref(), content)?,
            ActionSet::live_adds_with_tombstones(),
        ));
        let sidecars = writer
            .snapshot
            .table_root()
            .join("_delta_log/_sidecars/")?
            .to_file_path()
            .unwrap();
        if sidecars.exists() {
            std::fs::remove_dir_all(sidecars)?;
        }
        outputs.push((
            execute(engine.as_ref(), non_content)?,
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
        ));
    }
    for (actual, actions) in outputs {
        let expected = checkpoint_reference_batches(
            engine.as_ref(),
            &expected,
            actions,
            writer.schema_context.is_v2,
        )?;
        assert_eq!(
            StructType::try_from_arrow(actual[0].schema())?,
            StructType::try_from_arrow(expected[0].schema())?
        );
        let mut actual_rows = json_rows(&actual, true)?;
        let mut expected_rows = json_rows(&expected, true)?;
        for rows in [&mut actual_rows, &mut expected_rows] {
            for row in rows.iter_mut() {
                if let Some(stats) = row["add"]["stats"].as_str() {
                    row["add"]["stats"] = serde_json::from_str(stats)?;
                }
                row.sort_all_objects();
            }
            rows.sort_by_cached_key(Value::to_string);
        }
        assert_eq!(actual_rows, expected_rows);
    }
    Ok(())
}

fn add(path: &str, dv_offset: Option<i32>) -> Value {
    let mut add = json!({"path":path,"size":10,"modificationTime":1,"dataChange":true,
        "partitionValues":{},"stats":"{\"numRecords\":2}"});
    if let Some(offset) = dv_offset {
        add["deletionVector"] = json!({"storageType":"p","pathOrInlineDv":"file:///dv.bin",
            "offset":offset,"sizeInBytes":1,"cardinality":1});
    }
    json!({"add":add})
}

#[rstest]
#[case::v1(false, false, 32, false)]
#[case::v2_inline(true, false, 32, false)]
#[case::v2_sidecars(true, true, 32, false)]
#[case::no_indexed_columns(false, false, 0, false)]
#[case::clustering_not_indexed(false, false, 0, true)]
#[tokio::test]
async fn checkpoint_plan_reconciles_all_groups_and_retains_after_replay(
    #[case] v2: bool,
    #[case] sidecars: bool,
    #[case] indexed_columns: i32,
    #[case] clustered: bool,
    #[values(false, true)] structured_stats: bool,
    #[values(None, Some(100i64))] txn_cutoff: Option<i64>,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let mut features = FeatureSet::new().deletion_vectors().domain_metadata();
    if v2 {
        features = features.v2_checkpoint();
    }
    let builder = TestTableBuilder::new()
        .with_features(features)
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(structured_stats)
                .num_data_skipping_indexed_cols(indexed_columns.into()),
        );
    let table = if clustered {
        builder.with_clustering_columns(["long_col"])
    } else {
        builder
    }
    .build()
    .unwrap();
    let store = table.store();
    let engine = SyncEngine::new_with_store(store.clone());
    let initial = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    let mut metadata = serde_json::to_value(initial.table_configuration().metadata())?;
    let mut protocol = json!({"protocol": initial.table_configuration().protocol()});
    let mut keep = add("keep.parquet", None);
    keep["add"]["stats"] = json!(
        json!({"numRecords":2,"minValues":{"long_col":7},
        "maxValues":{"long_col":7},"nullCount":{"long_col":0}})
        .to_string()
    );
    let tombstone = json!({"path":"same-path.parquet","deletionTimestamp":101,
        "dataChange":true,"extendedFileMetadata":true,"partitionValues":{"part":"US"},
        "size":10,"baseRowId":40,"defaultRowCommitVersion":1,
        "stats":"{\"numRecords\":2}","tags":{"source":"commit"},
        "deletionVector":{"storageType":"p","pathOrInlineDv":"file:///dv.bin","offset":0,
            "sizeInBytes":1,"cardinality":1}});
    let keep_stats: Value = serde_json::from_str(keep["add"]["stats"].as_str().unwrap())?;
    let file_stats: Value = serde_json::from_str(
        add("same-path.parquet", Some(10))["add"]["stats"]
            .as_str()
            .unwrap(),
    )?;
    let spec = if sidecars {
        CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
            file_actions_per_sidecar_hint: Some(1),
        })
    } else if v2 {
        CheckpointSpec::V2(V2CheckpointConfig::NoSidecar)
    } else {
        CheckpointSpec::V1
    };

    metadata["id"] = json!("new");
    protocol["protocol"]["writerFeatures"]
        .as_array_mut()
        .unwrap()
        .push(json!("appendOnly"));
    let expected_metadata: Metadata = serde_json::from_value(metadata.clone())?;
    let expected_protocol: Protocol = serde_json::from_value(protocol["protocol"].clone())?;
    for (version, actions) in [
        vec![
            add("expired.parquet", None),
            add("recent.parquet", None),
            keep,
            add("same-path.parquet", Some(0)),
            add("same-path.parquet", Some(10)),
            json!({"txn":{"appId":"app","version":50,"lastUpdated":999}}),
            json!({"txn":{"appId":"legacy","version":50,"lastUpdated":999}}),
            json!({"domainMetadata":{"domain":"deleted","configuration":"old","removed":false}}),
            json!({"domainMetadata":{"domain":"updated","configuration":"old","removed":false}}),
        ],
        vec![
            protocol,
            json!({"metaData":metadata}),
            json!({"remove":{"path":"expired.parquet","deletionTimestamp":100,"dataChange":true}}),
            json!({"remove":{"path":"recent.parquet","deletionTimestamp":101,"dataChange":true}}),
            json!({"remove":tombstone}),
            json!({"txn":{"appId":"app","version":1,"lastUpdated":100}}),
            json!({"txn":{"appId":"legacy","version":1}}),
            json!({"txn":{"appId":"recent","version":1,"lastUpdated":101}}),
            json!({"domainMetadata":{"domain":"deleted","configuration":"","removed":true}}),
            json!({"domainMetadata":{"domain":"updated","configuration":"new","removed":false}}),
        ],
        vec![
            json!({"remove":{"path":"recent.parquet","deletionTimestamp":100,"dataChange":true}}),
            json!({"remove":{"path":"missing-timestamp.parquet","dataChange":true}}),
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let version = version as u64 + 1;
        add_commit(
            table.table_root(),
            store.as_ref(),
            version,
            actions.iter().join("\n"),
        )
        .await
        .unwrap();
        if version == 1 {
            // Preserve inline and sidecar source fixtures independently of the executor route.
            let checkpoint_engine =
                DelegatingEngine::new(Arc::new(SyncEngine::new_with_store(store.clone())))
                    .without_plan_executor();
            Snapshot::builder_for(table.table_root())
                .build(&engine)
                .unwrap()
                .checkpoint(&checkpoint_engine, Some(&spec))?;
        }
    }
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(1));
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    if !v2 && structured_stats {
        ::test_utils::assert_result_error_with_message(
            writer.declarative_checkpoint_data_plan(&PanicEngine),
            "V1 checkpoint plans require JSON-only statistics",
        );
        return Ok(());
    }
    let actions = writer
        .metadata_planner(&engine, ActionSet::ALL)?
        .replay()?
        .filter(Predicate::and(
            file_retention_predicate(100),
            non_content_retention_predicate(txn_cutoff),
        ))?
        .project_patch(|patch| {
            let patch = checkpoint_file_projection(patch);
            if v2 {
                patch.append(
                    CHECKPOINT_METADATA_FIELD.clone(),
                    null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
                )
            } else {
                patch
            }
        })?;
    let checkpoint_metadata = if v2 {
        let metadata: Scalar = CheckpointMetadata {
            version: 3,
            tags: None,
        }
        .into();
        let row = actions
            .schema()
            .fields()
            .map(|field| {
                if field.name() == CHECKPOINT_METADATA_NAME {
                    metadata.clone()
                } else {
                    Scalar::null(field.data_type().clone())
                }
            })
            .collect();
        Some(PlanBuilder::values(actions.schema().clone(), vec![row])?)
    } else {
        None
    };
    let actions = if let Some(metadata) = &checkpoint_metadata {
        PlanBuilder::union_all([actions, metadata.clone()])?
    } else {
        actions
    };
    let schema = actions.schema().clone();
    let path = writer.checkpoint_path()?;
    execute(
        &engine,
        PlanBuilder::write_parquet([actions], WriteParquet::new(schema.clone(), path.clone()))?
            .build()?,
    )?;
    let bytes = engine
        .storage_handler()
        .read_files(vec![(path, None)])?
        .next()
        .unwrap()?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    assert_eq!(
        &StructType::try_from_arrow(reader.schema().clone())?,
        schema.as_ref()
    );
    let persisted = reader.build()?.collect::<Result<Vec<_>, _>>()?;
    let reloaded = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    assert_eq!(reloaded.log_segment().checkpoint_version, Some(3));
    let reloaded_writer = reloaded.create_checkpoint_writer(&engine)?;
    let replay = reloaded_writer
        .metadata_planner(&engine, ActionSet::ALL)?
        .replay()?
        .filter(Predicate::and(
            file_retention_predicate(100),
            non_content_retention_predicate(txn_cutoff),
        ))?
        .project_patch(|patch| {
            let patch = checkpoint_file_projection(patch);
            if v2 {
                patch.append(
                    CHECKPOINT_METADATA_FIELD.clone(),
                    null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
                )
            } else {
                patch
            }
        })?;
    let replay = if let Some(metadata) = &checkpoint_metadata {
        PlanBuilder::union_all([replay, metadata.clone()])?
    } else {
        replay
    };
    let reloaded = execute(&engine, replay.build()?)?;
    #[rustfmt::skip]
    let domain_contents = if clustered { r#"+------------------+--------------------------------------+---------+
| domain           | configuration                        | removed |
+------------------+--------------------------------------+---------+
| delta.clustering | {"clusteringColumns":[["long_col"]]} | false   |
| updated          | new                                  | false   |
+------------------+--------------------------------------+---------+"# } else { r#"+---------+---------------+---------+
| domain  | configuration | removed |
+---------+---------------+---------+
| updated | new           | false   |
+---------+---------------+---------+"# };
    #[rustfmt::skip]
    let expected_contents = [
        ("add", &["path", "partitionValues", "size", "modificationTime", "dataChange", "deletionVector"][..], r#"+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+
| path              | partitionValues | size | modificationTime | dataChange | deletionVector                                                                               |
+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+
| keep.parquet      | {}              | 10   | 1                | false      |                                                                                              |
| same-path.parquet | {}              | 10   | 1                | false      | {storageType: p, pathOrInlineDv: file:///dv.bin, offset: 10, sizeInBytes: 1, cardinality: 1} |
+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+"#),
        ("remove", &["path", "deletionTimestamp", "dataChange", "extendedFileMetadata", "partitionValues", "size", "deletionVector", "baseRowId", "defaultRowCommitVersion"][..], r#"+-------------------+-------------------+------------+----------------------+-----------------+------+---------------------------------------------------------------------------------------------+-----------+-------------------------+
| path              | deletionTimestamp | dataChange | extendedFileMetadata | partitionValues | size | deletionVector                                                                              | baseRowId | defaultRowCommitVersion |
+-------------------+-------------------+------------+----------------------+-----------------+------+---------------------------------------------------------------------------------------------+-----------+-------------------------+
| same-path.parquet | 101               | false      | true                 | {part: US}      | 10   | {storageType: p, pathOrInlineDv: file:///dv.bin, offset: 0, sizeInBytes: 1, cardinality: 1} | 40        | 1                       |
+-------------------+-------------------+------------+----------------------+-----------------+------+---------------------------------------------------------------------------------------------+-----------+-------------------------+"#),
        ("txn", &["appId", "version", "lastUpdated"][..], r#"+--------+---------+-------------+
| appId  | version | lastUpdated |
+--------+---------+-------------+
| app    | 1       | 100         |
| legacy | 1       |             |
| recent | 1       | 101         |
+--------+---------+-------------+"#),
        ("domainMetadata", &["domain", "configuration", "removed"][..], domain_contents),
    ];
    #[rustfmt::skip]
    let structured_contents = r#"+-------------------+------------+-----+-----+-----------+
| path              | numRecords | min | max | nullCount |
+-------------------+------------+-----+-----+-----------+
| keep.parquet      | 2          | 7   | 7   | 0         |
| same-path.parquet | 2          |     |     |           |
+-------------------+------------+-----+-----+-----------+"#;
    for batches in [&persisted, &reloaded] {
        assert_eq!(
            &StructType::try_from_arrow(batches[0].schema())?,
            schema.as_ref()
        );
        for (name, fields, contents) in expected_contents {
            let actual = batches
                .iter()
                .map(|batch| {
                    let action = batch[name].as_struct();
                    let action = filter(action, &is_not_null(action)?)?;
                    let payload = RecordBatch::from(action.as_struct().clone());
                    for (field, values) in payload.schema().fields().iter().zip(payload.columns()) {
                        if !fields.contains(&field.name().as_str())
                            && !(name == "add"
                                && (field.name() == "stats"
                                    || (v2 && structured_stats && field.name() == "stats_parsed")))
                        {
                            assert_eq!(
                                values.null_count(),
                                values.len(),
                                "{name}.{}",
                                field.name()
                            );
                        }
                    }
                    payload.project(
                        &fields
                            .iter()
                            .map(|name| payload.schema().index_of(name))
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            if name == "txn" && txn_cutoff.is_some() {
                #[rustfmt::skip]
                let expected = r#"+--------+---------+-------------+
| appId  | version | lastUpdated |
+--------+---------+-------------+
| recent | 1       | 101         |
+--------+---------+-------------+"#;
                ::test_utils::assert_batches_sorted_eq!(
                    expected.lines().collect::<Vec<_>>(),
                    &actual
                );
            } else {
                let mut expected = contents.lines().collect::<Vec<_>>();
                ::test_utils::sort_lines!(expected);
                ::test_utils::assert_batches_sorted_eq!(expected, &actual);
            }
        }
        if v2 && structured_stats {
            let actual = batches
                .iter()
                .map(|batch| {
                    let action = batch["add"].as_struct();
                    let action = filter(action, &is_not_null(action)?)?;
                    let payload = RecordBatch::from(action.as_struct().clone());
                    let stats = payload["stats_parsed"].as_struct();
                    assert_eq!(stats["tightBounds"].null_count(), payload.num_rows());
                    for name in ["minValues", "maxValues", "nullCount"] {
                        let bounds = stats[name].as_struct();
                        for (field, values) in bounds.fields().iter().zip(bounds.columns()) {
                            if field.name() != "long_col" {
                                assert_eq!(values.null_count(), values.len());
                            }
                        }
                    }
                    RecordBatch::try_from_iter([
                        ("path", payload["path"].clone()),
                        ("numRecords", stats["numRecords"].clone()),
                        ("min", stats["minValues"].as_struct()["long_col"].clone()),
                        ("max", stats["maxValues"].as_struct()["long_col"].clone()),
                        (
                            "nullCount",
                            stats["nullCount"].as_struct()["long_col"].clone(),
                        ),
                    ])
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut expected = structured_contents.lines().collect::<Vec<_>>();
            ::test_utils::sort_lines!(expected);
            ::test_utils::assert_batches_sorted_eq!(expected, &actual);
        }
        for batch in batches {
            let remove = batch.column_by_name("remove").unwrap().as_struct();
            for field in ["stats", "tags"] {
                assert!(remove.column_by_name(field).is_none());
            }
            for action in ["add", "remove"] {
                let files = batch.column_by_name(action).unwrap().as_struct();
                let paths = files.column_by_name("path").unwrap();
                let changes = files.column_by_name("dataChange").unwrap().as_boolean();
                for row in 0..batch.num_rows() {
                    if files.is_valid(row) {
                        assert!(paths.is_valid(row));
                        assert!(!changes.value(row));
                    }
                }
            }
        }
        let rows = json_rows(batches, true)?;
        assert_eq!(
            rows.len(),
            6 + usize::from(clustered) + usize::from(v2) + if txn_cutoff.is_none() { 3 } else { 1 }
        );
        for name in ["protocol", "metaData"]
            .into_iter()
            .chain(v2.then_some(CHECKPOINT_METADATA_NAME))
        {
            assert_eq!(rows.iter().filter(|row| !row[name].is_null()).count(), 1);
        }
        let remove = &rows
            .iter()
            .find(|row| row["remove"]["path"] == "same-path.parquet")
            .unwrap()["remove"];
        for field in [
            "deletionVector",
            "baseRowId",
            "defaultRowCommitVersion",
            "partitionValues",
            "size",
            "extendedFileMetadata",
        ] {
            assert_eq!(remove[field], tombstone[field]);
        }
        for row in rows {
            assert_eq!(
                ActionSet::ALL
                    .output_action_names()
                    .chain(v2.then_some(CHECKPOINT_METADATA_NAME))
                    .filter(|name| !row[*name].is_null())
                    .count(),
                1
            );
            if !row["protocol"].is_null() {
                assert_eq!(
                    serde_json::from_value::<Protocol>(row["protocol"].clone())?,
                    expected_protocol
                );
            } else if !row["metaData"].is_null() {
                assert_eq!(
                    serde_json::from_value::<Metadata>(row["metaData"].clone())?,
                    expected_metadata
                );
            } else if v2 && !row[CHECKPOINT_METADATA_NAME].is_null() {
                assert_eq!(row[CHECKPOINT_METADATA_NAME]["version"], 3);
                assert!(row[CHECKPOINT_METADATA_NAME]["tags"].is_null());
            } else if !row["add"].is_null() {
                let stats: Value = serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
                assert_eq!(
                    stats,
                    if row["add"]["path"] == "keep.parquet" {
                        keep_stats.clone()
                    } else {
                        file_stats.clone()
                    }
                );
            }
        }
    }
    Ok(())
}

pub(super) async fn checkpoint_representation_table(
    v2: bool,
    compatible: bool,
    write_struct: bool,
    partial_native: bool,
    source_json: bool,
    with_variant: bool,
) -> KernelResult<(TestTable, SnapshotRef, SyncEngine), Box<dyn std::error::Error>> {
    let schema = partitioned_schema().project(&["value", "part_long", "part_int"])?;
    let schema = if with_variant {
        schema
            .add([::test_utils::top_level_variant_schema()
                .field("col")
                .unwrap()
                .clone()])?
            .project(&["value", "part_long", "part_int", "col"])?
    } else {
        schema
    };
    let features = FeatureSet::new().deletion_vectors();
    let table = TestTableBuilder::new()
        .with_features(if v2 {
            features.v2_checkpoint()
        } else {
            features
        })
        .with_schema(schema)
        .with_partition_columns(["part_long"])
        .with_table_config(
            TableConfig::new()
                .write_stats_as_json(true)
                .write_stats_as_struct(write_struct)
                .data_skipping_stats_columns(
                    ["value", "col"]
                        .into_iter()
                        .filter(|name| with_variant || *name == "value"),
                ),
        )
        .build()
        .unwrap();
    let store = table.store();
    let engine = SyncEngine::new_with_store(store.clone());
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let stats = |id: i64| {
        let mut stats = json!({"numRecords":10,"minValues":{"value":id},
            "maxValues":{"value":id},"nullCount":{"value":0}});
        if with_variant {
            stats["nullCount"]["col"] = json!(2);
            for bound in ["minValues", "maxValues"] {
                stats[bound]["col"] = json!({"metadata":"010000", "value":"0c0a"});
            }
        }
        stats
    };
    let file = |path: &str, id: i64| {
        let mut row = add(
            path,
            matches!(path, "native.parquet" | "json.parquet" | "sparse.parquet").then_some(0),
        );
        row["add"]["partitionValues"] = json!({"part_long":id.to_string()});
        let mut json_stats = stats(id);
        for field in ["minValues", "maxValues"] {
            json_stats[field]["part_int"] = json!(id + 100);
        }
        json_stats["nullCount"]["part_int"] = json!(0);
        if with_variant {
            // Existing Z85 bounds make native versus JSON source selection observable.
            json_stats["minValues"]["col"] =
                json!("0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu");
            json_stats["maxValues"]["col"] =
                json!("0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K");
        }
        row["add"]["stats"] = json!(format!(" {json_stats} "));
        row
    };
    let available = if with_variant {
        let bounds = schema! {
            nullable "value": INTEGER,
            nullable "col": { not_null "metadata": BINARY, not_null "value": BINARY },
        };
        build_checkpoint_read_schema(
            &writer.schema_context.checkpoint_base_schema,
            &schema! {
                nullable "numRecords": LONG,
                nullable "minValues": (bounds.clone()),
                nullable "maxValues": (bounds),
                nullable "nullCount": { nullable "value": LONG, nullable "col": LONG },
            },
            writer.schema_context.partition_schema.as_deref(),
        )?
    } else if partial_native {
        build_checkpoint_read_schema(
            &writer.schema_context.checkpoint_base_schema,
            &schema! { nullable "numRecords": LONG },
            writer.schema_context.partition_schema.as_deref(),
        )?
    } else if compatible {
        writer.read_schema.clone()
    } else {
        build_checkpoint_read_schema(
            &writer.schema_context.checkpoint_base_schema,
            &schema! { nullable "minValues": { nullable "value": STRING } },
            Some(&schema! { nullable "part_long": STRING }),
        )?
    };
    let available = if source_json {
        available
    } else {
        Arc::new(
            SchemaStructPatchBuilder::new()
                .drop_at(["add"], "stats")
                .build(&available)?,
        )
    };
    let mut input = Vec::new();
    if v2 {
        input.push(json!({"checkpointMetadata":{"version":0}}).to_string());
    }
    for (path, id) in [
        ("native.parquet", 10),
        ("base.parquet", 20),
        ("json.parquet", 40),
        ("sparse.parquet", 50),
    ]
    .into_iter()
    .filter(|(path, _)| source_json || !matches!(*path, "json.parquet" | "sparse.parquet"))
    {
        let mut row = file(path, id);
        row["add"]["stats_parsed"] = if path == "json.parquet" {
            Value::Null
        } else if compatible && path == "sparse.parquet" {
            let mut native = stats(500);
            native["numRecords"] = Value::Null;
            native
        } else if compatible {
            stats(if path == "base.parquet" { 200 } else { id })
        } else {
            json!({"minValues":{"value":"incompatible"}})
        };
        if compatible && !partial_native && path == "native.parquet" {
            row["add"]["stats"] = Value::Null;
        }
        row["add"]["partitionValues_parsed"] = if compatible {
            json!({"part_long":id})
        } else {
            json!({"part_long":"incompatible"})
        };
        input.push(row.to_string());
    }
    let batch = parse_json_impl(&StringArray::from(input), available)?;
    table.write_checkpoint(0, batch)?;
    add_commit(
        table.table_root(),
        store.as_ref(),
        1,
        file("tail.parquet", 30).to_string(),
    )
    .await
    .unwrap();
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(0));
    if with_variant {
        let shape = snapshot.checkpoint_info(&engine)?.unwrap();
        for bound in ["minValues", "maxValues"] {
            let field =
                shape
                    .leaf_checkpoint_schema
                    .field_at(&crate::expressions::ColumnName::new([
                        "add",
                        "stats_parsed",
                        bound,
                        "col",
                    ]))?;
            let crate::schema::DataType::Struct(variant) = field.data_type() else {
                panic!("native VARIANT bounds must have a physical struct");
            };
            assert_eq!(
                variant.field("metadata").unwrap().data_type(),
                &crate::schema::DataType::BINARY
            );
            assert_eq!(
                variant.field("value").unwrap().data_type(),
                &crate::schema::DataType::BINARY
            );
        }
    }
    Ok((table, snapshot, engine))
}

#[rstest]
#[case::complete(true, false, true)]
#[case::incompatible(false, false, true)]
#[case::partial_with_json(true, true, true)]
#[case::partial_native_only(true, true, false)]
#[tokio::test]
async fn checkpoint_uses_declared_metadata_representations(
    #[values(false, true)] v2: bool,
    #[case] compatible: bool,
    #[case] partial_native: bool,
    #[case] source_json: bool,
    #[values(false, true)] write_json: bool,
    #[values(false, true)] write_struct: bool,
    #[values(false, true)] parsed_partitions: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = checkpoint_representation_table(
        v2,
        compatible,
        write_struct,
        partial_native,
        source_json,
        false,
    )
    .await?;
    let has_bounds = |id| !partial_native || matches!(id, 50 | 30 | 40);
    let mut writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let shape = snapshot.checkpoint_info(&engine)?;
    let mut stats = if write_struct {
        StatsOptions::all_struct()
    } else {
        StatsOptions::none()
    };
    stats.synthesize_json = write_json;
    let context = &writer.schema_context;
    let mut planner = MetadataPlanner::new(snapshot.log_segment(), ActionSet::ALL, false)
        .with_checkpoint_info(shape)
        .with_stats(stats)
        .with_stats_schemas(
            (write_struct || write_json).then(|| context.stats_schema.clone()),
            write_struct.then(|| context.stats_schema.clone()),
        )
        .with_partition_values(
            PartitionValuesOptions {
                parsed_struct: parsed_partitions,
                ..Default::default()
            },
            context
                .partition_schema
                .clone()
                .filter(|_| parsed_partitions),
        );
    let plan = planner.replay()?.build()?;
    for row in json_rows(&execute(&engine, plan)?, true)? {
        let expected_version = i64::from(row["add"]["path"] == "tail.parquet");
        assert_eq!(row[VERSION], expected_version);
        if row["add"].is_null() {
            continue;
        }
        let id = match row["add"]["path"].as_str().unwrap() {
            "native.parquet" => 10,
            "base.parquet" => 20,
            "tail.parquet" => 30,
            "json.parquet" => 40,
            "sparse.parquet" => 50,
            path => panic!("unexpected add {path}"),
        };
        let expected_bound = if compatible && id == 20 { 200 } else { id };
        assert_eq!(row["add"].get("stats").is_some(), write_json);
        assert_eq!(row["add"].get("stats_parsed").is_some(), write_struct);
        assert_eq!(
            row["add"].get("partitionValues_parsed").is_some(),
            parsed_partitions
        );
        if write_json {
            let stats: Value = serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
            assert_eq!(stats["numRecords"], 10);
            assert_eq!(
                stats["minValues"]["value"].as_i64(),
                has_bounds(id).then_some(expected_bound)
            );
            if !compatible || matches!(id, 50 | 30 | 40) {
                assert_eq!(stats["minValues"]["part_int"], id + 100);
                assert!(row["add"]["stats"].as_str().unwrap().starts_with(' '));
                assert!(row["add"]["stats"].as_str().unwrap().ends_with(' '));
            }
        }
        if write_struct {
            assert_eq!(row["add"]["stats_parsed"]["numRecords"], 10);
            let expected = if compatible && !partial_native && id == 20 {
                200
            } else {
                id
            };
            assert_eq!(
                row["add"]["stats_parsed"]["minValues"]["value"].as_i64(),
                has_bounds(id).then_some(expected)
            );
        }
        if matches!(
            row["add"]["path"].as_str(),
            Some("native.parquet" | "json.parquet" | "sparse.parquet")
        ) {
            assert_eq!(row["add"]["deletionVector"]["cardinality"], 1);
        }
        if parsed_partitions {
            assert_eq!(row["add"]["partitionValues_parsed"]["part_long"], id);
        }
    }
    if compatible && !partial_native && write_json {
        let plan = planner
            .with_stats_filter(Some(
                col!("add.stats_parsed.minValues.value").lt(lit(25i32)),
            ))
            .replay()?
            .build()?;
        let rows = json_rows(&execute(&engine, plan)?, true)?;
        assert_eq!(
            rows.iter()
                .filter_map(|row| row["add"]["path"].as_str())
                .sorted()
                .collect::<Vec<_>>(),
            ["native.parquet"],
        );
        if write_struct {
            let native = rows
                .iter()
                .find(|row| row["add"]["path"] == "native.parquet")
                .unwrap();
            assert_eq!(native["add"]["stats_parsed"]["minValues"]["value"], 10);
        }
    }
    writer.schema_context.stats_config.write_stats_as_json = write_json;
    writer.schema_context.stats_config.write_stats_as_struct = write_struct;
    let expected = (compatible && !partial_native)
        .then(|| {
            writer
                .checkpoint_data(&engine)?
                .map(|data| selected_batch(data?))
                .collect::<KernelResult<Vec<_>>>()
        })
        .transpose()?;
    if let Some(expected) = &expected {
        for row in json_rows(expected, true)? {
            if row["add"].is_null() {
                continue;
            }
            assert_eq!(row["add"].get("stats").is_some(), write_json);
            assert_eq!(row["add"].get("stats_parsed").is_some(), write_struct);
            if write_struct {
                if row["add"]["path"] == "sparse.parquet" {
                    assert!(row["add"]["stats_parsed"]["numRecords"].is_null());
                    assert_eq!(row["add"]["stats_parsed"]["minValues"]["value"], 500);
                } else {
                    assert_eq!(row["add"]["stats_parsed"]["numRecords"], 10);
                }
                if row["add"]["path"] == "base.parquet" {
                    assert_eq!(row["add"]["stats_parsed"]["minValues"]["value"], 200);
                }
            }
        }
    }
    if !v2 && write_struct {
        ::test_utils::assert_result_error_with_message(
            writer.declarative_checkpoint_data_plan(&PanicEngine),
            "V1 checkpoint plans require JSON-only statistics",
        );
        return Ok(());
    }
    let plan = writer.declarative_checkpoint_data_plan(&engine)?;
    let actual = execute(&engine, plan)?;
    for batch in actual.iter().filter(|_| v2 && write_struct) {
        let batch = batch.normalize(".", None)?;
        let ids = batch["add.partitionValues_parsed.part_long"].as_primitive::<Int64Type>();
        let records = batch["add.stats_parsed.numRecords"].as_primitive::<Int64Type>();
        assert_eq!(
            records,
            &Int64Array::from_iter(ids.iter().map(|id| id.map(|_| 10)))
        );
        for field in ["minValues", "maxValues", "nullCount"] {
            let values = cast(
                &batch[format!("add.stats_parsed.{field}.value").as_str()],
                &crate::arrow::datatypes::DataType::Int64,
            )?;
            let values = values.as_primitive::<Int64Type>();
            let expected = Int64Array::from_iter(ids.iter().map(|id| {
                id.filter(|id| has_bounds(*id)).map(|id| {
                    if field == "nullCount" {
                        0
                    } else if compatible && !partial_native && id == 20 {
                        200
                    } else {
                        id
                    }
                })
            }));
            assert_eq!(values, &expected);
        }
    }
    if let Some(expected) = expected {
        let expected = checkpoint_reference_batches(&engine, &expected, ActionSet::ALL, v2)?;
        let expected = if write_struct {
            let schema = Arc::new(StructType::try_from_arrow(expected[0].schema())?);
            let rows = json_rows(&expected, true)?
                .into_iter()
                .map(|mut row| {
                    if row["add"]["path"] == "sparse.parquet" {
                        row["add"]["stats_parsed"]["numRecords"] = 10.into();
                        row["add"]["stats_parsed"]["minValues"]["value"] = 50.into();
                        row["add"]["stats_parsed"]["maxValues"]["value"] = 50.into();
                    }
                    row.to_string()
                })
                .collect::<Vec<_>>();
            vec![parse_json_impl(&StringArray::from(rows), schema)?]
        } else {
            expected
        };

        if write_json {
            let mut expected = json_rows(&expected, true)?;
            let mut actual = json_rows(&actual, true)?;
            for row in &mut expected {
                let bound = match row["add"]["path"].as_str() {
                    Some("native.parquet") => 10,
                    Some("base.parquet") => 200,
                    _ => continue,
                };
                row["add"]["stats"] = json!({"numRecords":10,"nullCount":{"value":0},
                    "minValues":{"value":bound},"maxValues":{"value":bound}});
            }
            for row in &mut actual {
                if matches!(
                    row["add"]["path"].as_str(),
                    Some("native.parquet" | "base.parquet")
                ) {
                    row["add"]["stats"] =
                        serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
                }
            }
            expected.sort_by_cached_key(Value::to_string);
            actual.sort_by_cached_key(Value::to_string);
            assert_eq!(actual, expected);
        } else {
            let formatted =
                crate::arrow::util::pretty::pretty_format_batches(&expected)?.to_string();
            let mut lines = formatted.lines().collect::<Vec<_>>();
            ::test_utils::sort_lines!(lines);
            ::test_utils::assert_batches_sorted_eq!(lines, &actual);
        }
    }
    let actual_rows = json_rows(&actual, true)?;
    for (path, id) in [
        ("native.parquet", 10),
        ("base.parquet", 20),
        ("tail.parquet", 30),
        ("json.parquet", 40),
        ("sparse.parquet", 50),
    ]
    .into_iter()
    .filter(|(path, _)| source_json || !matches!(*path, "json.parquet" | "sparse.parquet"))
    {
        let row = actual_rows
            .iter()
            .find(|row| row["add"]["path"] == path)
            .unwrap();
        assert_eq!(row["add"].get("stats_parsed").is_some(), v2 && write_struct);
        if v2 && write_struct {
            let expected = if compatible && !partial_native && id == 20 {
                200
            } else {
                id
            };
            assert_eq!(
                row["add"]["stats_parsed"]["minValues"]["value"].as_i64(),
                has_bounds(id).then_some(expected)
            );
            assert_eq!(row["add"]["partitionValues_parsed"]["part_long"], id);
        } else {
            assert!(row["add"].get("partitionValues_parsed").is_none());
        }
        if write_json {
            let stats: Value = serde_json::from_str(row["add"]["stats"].as_str().unwrap())?;
            assert_eq!(
                stats["minValues"]["value"].as_i64(),
                has_bounds(id).then_some(if compatible && id == 20 { 200 } else { id })
            );
        }
    }
    assert_eq!(
        ["add", "protocol", "metaData"].map(|kind| actual_rows
            .iter()
            .filter(|row| !row[kind].is_null())
            .count()),
        [3 + 2 * usize::from(source_json), 1, 1]
    );

    Ok(())
}

#[rstest]
#[case("v2-checkpoints-json-with-sidecars")]
#[case("v2-checkpoints-parquet-with-sidecars")]
#[case("v2-checkpoints-json-without-sidecars")]
#[case("v2-checkpoints-parquet-without-sidecars")]
#[case("app-txn-checkpoint")]
fn checkpoint_source_reads_requested_actions(
    #[case] table: &str,
    #[values(
        ActionSet { protocol: true, metadata: true, ..Default::default() },
        ActionSet { live_adds: false, include_tombstones: false, ..ActionSet::ALL },
        ActionSet::live_adds(),
        ActionSet::live_adds_with_tombstones(),
        ActionSet::ALL,
        ActionSet::default()
    )]
    actions: ActionSet,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let (table_root, _tempdir) = copy_test_table(table)?;
    let engine = SyncEngine::new();
    let latest = Snapshot::builder_for(table_root.clone())
        .build(&engine)
        .unwrap();
    let version = latest
        .log_segment()
        .checkpoint_version
        .expect("fixture checkpoint");
    let snapshot = Snapshot::builder_for(table_root.clone())
        .at_version(version)
        .build(&engine)
        .unwrap();
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let expected = snapshot
        .log_segment()
        .read_actions(&engine, writer.read_schema.clone())?
        .map(|batch| batch?.actions.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let names = actions.output_action_names().collect::<Vec<_>>();
    let mut expected: Vec<_> = json_rows(&expected, true)?
        .into_iter()
        .filter(|row| names.iter().any(|name| !row[name].is_null()))
        .map(|row| {
            let mut result = serde_json::Map::new();
            for name in &names {
                let mut value = row[*name].clone();
                if *name == "add"
                    && let Some(add) = value.as_object_mut()
                {
                    for field in ["stats", "stats_parsed", "partitionValues_parsed"] {
                        add.remove(field);
                    }
                }
                result.insert((*name).into(), value);
            }
            result.insert(VERSION.into(), json!(version));
            Value::Object(result)
        })
        .collect();
    expected.sort_by_cached_key(Value::to_string);
    assert_eq!(
        expected.is_empty(),
        actions.output_action_names().next().is_none()
    );
    let shape = actions
        .contains_content_actions()
        .then(|| snapshot.checkpoint_info(&engine))
        .transpose()?
        .flatten();
    // A non-content read must succeed without any sidecar files.
    let sidecars = table_root
        .join("_delta_log/_sidecars/")?
        .to_file_path()
        .unwrap();
    if !actions.contains_content_actions() && sidecars.exists() {
        std::fs::remove_dir_all(sidecars)?;
    }
    let plan = MetadataPlanner::new(snapshot.log_segment(), actions, false)
        .with_checkpoint_info(shape)
        .replay()?
        .build()?;
    assert_eq!(json_rows(&execute(&engine, plan)?, true)?, expected);
    Ok(())
}
