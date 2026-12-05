use std::sync::Arc;

use ::test_utils::table_builder::{FeatureSet, TableConfig, TestTableBuilder};
use ::test_utils::{add_commit, record_batch_to_bytes};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{ADD_SCHEMA, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol};
use crate::arrow::array::{AsArray as _, StringArray};
use crate::arrow::compute::{filter, is_not_null};
use crate::arrow::record_batch::RecordBatch;
use crate::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::path::Path;
use crate::schema::schema_ref;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};
use crate::{KernelResult, Snapshot};

pub(super) fn add(path: &str, dv_offset: Option<i32>) -> Value {
    let mut add = json!({"path":path,"size":10,"modificationTime":1,"dataChange":true,
        "partitionValues":{},"stats":"{\"numRecords\":2}"});
    if let Some(offset) = dv_offset {
        add["deletionVector"] = json!({"storageType":"p","pathOrInlineDv":"file:///dv.bin",
            "offset":offset,"sizeInBytes":1,"cardinality":1});
    }
    json!({"add":add})
}

#[rstest]
#[case::conflicting_stats(Some(json!({"numRecords":2,"minValues":{"long_col":7}})))]
#[case::null_json(Some(Value::Null))]
#[case::native_only(None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_prefers_source_json_for_structured_stats(
    #[case] source_json: Option<Value>,
    #[values(false, true)] write_json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint whose native statistics differ from its optional JSON column.
    let table = TestTableBuilder::new()
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(true)
                .write_stats_as_json(write_json),
        )
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let native = json!({"numRecords":1,"minValues":{"long_col":99}});
    let mut file = add("a.parquet", None);
    file["add"]["stats"] = source_json
        .as_ref()
        .filter(|stats| !stats.is_null())
        .map(|stats| json!(stats.to_string()))
        .unwrap_or(Value::Null);
    file["add"]["stats_parsed"] = native.clone();
    let file_schema = schema_ref! {
        nullable "add": {
            ..(ADD_SCHEMA.fields().filter(|field| field.name() != "stats" || source_json.is_some())),
            nullable "stats_parsed": {
                nullable "numRecords": LONG,
                nullable "minValues": { nullable "long_col": LONG },
            },
        },
        (&METADATA_FIELD),
        (&PROTOCOL_FIELD),
    };
    let config = snapshot.table_configuration();
    let rows = StringArray::from(vec![
        file.to_string(),
        json!({"metaData":config.metadata()}).to_string(),
        json!({"protocol":config.protocol()}).to_string(),
    ]);
    let batch = parse_json_impl(&rows, file_schema)?;
    table
        .store()
        .put(
            &Path::from("_delta_log/00000000000000000000.checkpoint.parquet"),
            record_batch_to_bytes(&batch).into(),
        )
        .await?;
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(0));

    // WHEN: checkpoint replay requests structured output, with or without JSON output.
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let actual = json_rows(
        &execute(&engine, writer.declarative_checkpoint_data_plan(&engine)?)?,
        false,
    )?;

    // THEN: the JSON column wins even when NULL; native-only sources still retain their stats.
    let add = &actual.iter().find(|row| row.get("add").is_some()).unwrap()["add"];
    let expected = source_json.as_ref().unwrap_or(&native);
    if expected.is_null() {
        assert!(add["stats_parsed"].is_null());
    } else {
        assert_eq!(add["stats_parsed"]["numRecords"], expected["numRecords"]);
        assert_eq!(
            add["stats_parsed"]["minValues"]["long_col"],
            expected["minValues"]["long_col"]
        );
    }
    assert_eq!(
        add.get("stats").is_some(),
        write_json && !expected.is_null()
    );
    if write_json && !expected.is_null() {
        assert_eq!(
            serde_json::from_str::<Value>(add["stats"].as_str().unwrap())?,
            *expected
        );
    }
    Ok(())
}

#[rstest]
#[case::v1(false, false, 32, false, false)]
#[case::v1_structured(false, false, 32, false, true)]
#[case::v2_inline(true, false, 32, false, false)]
#[case::v2_sidecars(true, true, 32, false, false)]
#[case::v2_inline_structured(true, false, 32, false, true)]
#[case::v2_sidecars_structured(true, true, 32, false, true)]
#[case::no_indexed_columns(false, false, 0, false, false)]
#[case::clustering_not_indexed(false, false, 0, true, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_reconciles_all_groups_and_retains_after_replay(
    #[case] v2: bool,
    #[case] sidecars: bool,
    #[case] indexed_columns: i32,
    #[case] clustered: bool,
    #[case] structured_stats: bool,
    #[values(false, true)] transaction_retention: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint and newer commits with superseded files, transactions, and domains.
    let features = FeatureSet::new().deletion_vectors().domain_metadata();
    let features = if v2 {
        features.v2_checkpoint()
    } else {
        features
    };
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
    if transaction_retention {
        metadata["configuration"]["delta.setTransactionRetentionDuration"] =
            json!("interval 1 day");
    }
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
            json!({"txn":{"appId":"app","version":50,"lastUpdated":i64::MAX}}),
            json!({"domainMetadata":{"domain":"deleted","configuration":"old","removed":false}}),
            json!({"domainMetadata":{"domain":"updated","configuration":"old","removed":false}}),
        ],
        vec![
            protocol,
            json!({"metaData":metadata}),
            json!({"remove":{"path":"expired.parquet","deletionTimestamp":0,"dataChange":true}}),
            json!({"remove":{"path":"recent.parquet","deletionTimestamp":i64::MAX,"dataChange":true}}),
            json!({"remove":{"path":"same-path.parquet","deletionTimestamp":i64::MAX,"dataChange":true,
            "deletionVector":{"storageType":"p","pathOrInlineDv":"file:///dv.bin","offset":0,
                "sizeInBytes":1,"cardinality":1}}}),
            json!({"txn":{"appId":"app","version":1,"lastUpdated":0}}),
            json!({"txn":{"appId":"legacy","version":1}}),
            json!({"txn":{"appId":"recent","version":1,"lastUpdated":i64::MAX}}),
            json!({"domainMetadata":{"domain":"deleted","configuration":"","removed":true}}),
            json!({"domainMetadata":{"domain":"updated","configuration":"new","removed":false}}),
        ],
        vec![
            json!({"remove":{"path":"recent.parquet","deletionTimestamp":0,"dataChange":true}}),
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
            Snapshot::builder_for(table.table_root())
                .build(&engine)
                .unwrap()
                .checkpoint(&engine, Some(&spec))?;
        }
    }
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(1));
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    // WHEN: the existing writer's plans reconstruct all actions through only the executor.
    let engine = DelegatingEngine::new(Arc::new(CountingEngine::new_no_io(Arc::new(
        SyncEngine::new(),
    ))))
    .with_plan_executor(Arc::new(SyncPlanExecutor::new(Some(store.clone()))));
    let plan = writer.declarative_checkpoint_data_plan(&engine)?;
    let actual = execute(&engine, plan)?;
    if v2 {
        let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
        let mut split = json_rows(&execute(&engine, content)?, false)?;
        assert!(
            split
                .iter()
                .all(|row| !row["add"].is_null() || !row["remove"].is_null())
        );
        assert!(split.iter().any(|row| !row["add"].is_null()));
        assert!(split.iter().any(|row| !row["remove"].is_null()));
        let non_content = json_rows(&execute(&engine, non_content)?, false)?;
        assert!(
            non_content
                .iter()
                .all(|row| row["add"].is_null() && row["remove"].is_null())
        );
        split.extend(non_content);
        split.sort_by_cached_key(Value::to_string);
        let mut combined = json_rows(&actual, false)?;
        combined.retain(|row| row.get("checkpointMetadata").is_none());
        assert_eq!(combined, split);
    }
    // THEN: current actions survive, while superseded and expired actions are omitted.
    #[rustfmt::skip]
    let domain_contents: &[&str] = if clustered { &[
            "+------------------+--------------------------------------+---------+",
            "| domain           | configuration                        | removed |",
            "+------------------+--------------------------------------+---------+",
            "| delta.clustering | {\"clusteringColumns\":[[\"long_col\"]]} | false   |",
            "| updated          | new                                  | false   |",
            "+------------------+--------------------------------------+---------+",
        ] } else { &[
            "+---------+---------------+---------+",
            "| domain  | configuration | removed |",
            "+---------+---------------+---------+",
            "| updated | new           | false   |",
            "+---------+---------------+---------+",
        ] };
    #[rustfmt::skip]
    let expected_contents: [(&str, &[&str], &[&str]); 4] = [
        ("add", &["path", "partitionValues", "size", "modificationTime", "dataChange", "deletionVector"][..], &[
            "+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+",
            "| path              | partitionValues | size | modificationTime | dataChange | deletionVector                                                                               |",
            "+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+",
            "| keep.parquet      | {}              | 10   | 1                | false      |                                                                                              |",
            "| same-path.parquet | {}              | 10   | 1                | false      | {storageType: p, pathOrInlineDv: file:///dv.bin, offset: 10, sizeInBytes: 1, cardinality: 1} |",
            "+-------------------+-----------------+------+------------------+------------+----------------------------------------------------------------------------------------------+",
        ]),
        ("remove", &["path", "deletionTimestamp", "dataChange", "deletionVector"][..], &[
            "+-------------------+---------------------+------------+---------------------------------------------------------------------------------------------+",
            "| path              | deletionTimestamp   | dataChange | deletionVector                                                                              |",
            "+-------------------+---------------------+------------+---------------------------------------------------------------------------------------------+",
            "| same-path.parquet | 9223372036854775807 | false      | {storageType: p, pathOrInlineDv: file:///dv.bin, offset: 0, sizeInBytes: 1, cardinality: 1} |",
            "+-------------------+---------------------+------------+---------------------------------------------------------------------------------------------+",
        ]),
        ("txn", &["appId", "version", "lastUpdated"][..], &[
            "+--------+---------+---------------------+",
            "| appId  | version | lastUpdated         |",
            "+--------+---------+---------------------+",
            "| app    | 1       | 0                   |",
            "| legacy | 1       |                     |",
            "| recent | 1       | 9223372036854775807 |",
            "+--------+---------+---------------------+",
        ]),
        ("domainMetadata", &["domain", "configuration", "removed"][..], domain_contents),
    ];
    for (name, fields, contents) in expected_contents {
        let actual = actual
            .iter()
            .map(|batch| {
                let action = batch[name].as_struct();
                let action = filter(action, &is_not_null(action)?)?;
                let payload = RecordBatch::from(action.as_struct().clone());
                payload.project(
                    &fields
                        .iter()
                        .map(|name| payload.schema().index_of(name))
                        .collect::<Result<Vec<_>, _>>()?,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if name == "txn" && transaction_retention {
            #[rustfmt::skip]
            let expected = [
                "+--------+---------+---------------------+",
                "| appId  | version | lastUpdated         |",
                "+--------+---------+---------------------+",
                "| recent | 1       | 9223372036854775807 |",
                "+--------+---------+---------------------+",
            ];
            ::test_utils::assert_batches_sorted_eq!(&expected[..], &actual);
        } else {
            let mut expected = contents.to_vec();
            ::test_utils::sort_lines!(expected);
            ::test_utils::assert_batches_sorted_eq!(expected, &actual);
        }
    }
    if structured_stats {
        let parsed = actual
            .iter()
            .map(|batch| {
                let adds = batch["add"].as_struct();
                let adds = filter(adds, &is_not_null(adds)?)?;
                let adds = adds.as_struct();
                let stats = adds["stats_parsed"].as_struct();
                RecordBatch::try_from_iter([
                    ("path", adds["path"].clone()),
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
        #[rustfmt::skip]
        let expected = [
            "+-------------------+------------+-----+-----+-----------+",
            "| path              | numRecords | min | max | nullCount |",
            "+-------------------+------------+-----+-----+-----------+",
            "| keep.parquet      | 2          | 7   | 7   | 0         |",
            "| same-path.parquet | 2          |     |     |           |",
            "+-------------------+------------+-----+-----+-----------+",
        ];
        ::test_utils::assert_batches_sorted_eq!(&expected[..], &parsed);
    }
    let rows = json_rows(&actual, true)?;
    assert_eq!(
        rows.len(),
        6 + usize::from(clustered) + usize::from(v2) + if transaction_retention { 1 } else { 3 }
    );
    for name in ["protocol", "metaData"] {
        assert_eq!(rows.iter().filter(|row| !row[name].is_null()).count(), 1);
    }
    assert_eq!(
        rows.iter()
            .filter(|row| !row["checkpointMetadata"].is_null())
            .count(),
        usize::from(v2),
    );
    for row in rows {
        if !row["checkpointMetadata"].is_null() {
            assert_eq!(row["checkpointMetadata"]["version"], snapshot.version());
            continue;
        }
        assert_eq!(
            ActionSet::ALL
                .output_action_names()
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
    Ok(())
}
