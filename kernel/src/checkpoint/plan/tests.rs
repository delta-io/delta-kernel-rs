use ::test_utils::add_commit;
use ::test_utils::table_builder::{FeatureSet, TableConfig, TestTableBuilder};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{Metadata, Protocol};
use crate::arrow::array::AsArray as _;
use crate::arrow::compute::{filter, is_not_null};
use crate::arrow::record_batch::RecordBatch;
use crate::checkpoint::CheckpointSpec;
use crate::engine::sync::SyncEngine;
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
#[case::v1(32, false)]
#[case::no_indexed_columns(0, false)]
#[case::clustering_not_indexed(0, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_plan_reconciles_all_groups_and_retains_after_replay(
    #[case] indexed_columns: i32,
    #[case] clustered: bool,
    #[values(false, true)] transaction_retention: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let features = FeatureSet::new().deletion_vectors().domain_metadata();
    let builder = TestTableBuilder::new()
        .with_features(features)
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(false)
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
    let spec = CheckpointSpec::V1;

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
    let plan = writer.declarative_checkpoint_data_plan(&engine)?;
    let actual = execute(&engine, plan)?;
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
    let rows = json_rows(&actual, true)?;
    assert_eq!(
        rows.len(),
        6 + usize::from(clustered) + if transaction_retention { 1 } else { 3 }
    );
    for name in ["protocol", "metaData"] {
        assert_eq!(rows.iter().filter(|row| !row[name].is_null()).count(), 1);
    }
    for row in rows {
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
