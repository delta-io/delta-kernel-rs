use std::sync::{Arc, Mutex};

use ::test_utils::table_builder::{
    FeatureSet, LastCheckpointHintState, LogState, TableConfig, TestTableBuilder,
};
use ::test_utils::{add_commit, record_batch_to_bytes};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{
    ADD_SCHEMA, DomainMetadata, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol,
};
use crate::arrow::array::{AsArray as _, StringArray};
use crate::arrow::compute::{filter, is_not_null};
use crate::arrow::record_batch::RecordBatch;
use crate::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use crate::crc::{Crc, DomainMetadataState};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::engine::{DelegatingEngine, PanicEngine};
use crate::expressions::column_name;
use crate::last_checkpoint_hint::{HintAction, LastCheckpointHint, LastCheckpointV2};
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::path::Path;
use crate::plans::{Operation, PlanExecutor, PlanResult};
use crate::schema::schema_ref;
use crate::unit_test_utils::load_test_table;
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
    // WHEN: replay reconstructs all actions and applies the configured retention.
    let engine = DelegatingEngine::new(Arc::new(PanicEngine))
        .with_plan_executor(Arc::new(SyncPlanExecutor::new(Some(store.clone()))));
    let writer = super::CheckpointWriter::try_new_declarative(snapshot.clone(), &engine)?;
    let plan = writer.declarative_checkpoint_data_plan(&engine)?;
    let actual = execute(&engine, plan)?;
    if v2 {
        let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
        let mut split = json_rows(&execute(&engine, content)?, false)?;
        split.extend(json_rows(&execute(&engine, non_content)?, false)?);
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declarative_preparation_discovers_physical_clustering(
    #[values("none", "name", "id")] mapping: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a cold clustered snapshot with no indexed columns or CRC metadata.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint().column_mapping(mapping))
        .with_clustering_columns(["long_col"])
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(true)
                .num_data_skipping_indexed_cols(0),
        )
        .with_data(0, 0)
        .build()?;
    let setup_engine = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    let config = initial.table_configuration();
    let physical = initial
        .schema()
        .field("long_col")
        .unwrap()
        .physical_name(config.column_mapping_mode())
        .to_owned();
    let stats = json!({"numRecords": 2, "minValues": {&physical: 7},
        "maxValues": {&physical: 9}, "nullCount": {&physical: 0}});
    let mut file = add("clustered.parquet", None);
    file["add"]["stats"] = json!(stats.to_string());
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        1,
        file.to_string(),
    )
    .await?;
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    let snapshot = Arc::new(Snapshot::new_with_crc(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
        None,
        true,
        false,
    )?);
    let engine = DelegatingEngine::new(Arc::new(PanicEngine))
        .with_plan_executor(Arc::new(SyncPlanExecutor::new(Some(table.store().clone()))));

    // WHEN: preparation and both reconstruction plans run with legacy handlers forbidden.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot, &engine)?;
    let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
    let rows = json_rows(&execute(&engine, content)?, false)?;
    let domains = json_rows(&execute(&engine, non_content)?, false)?;

    // THEN: physical clustering bounds survive despite the zero-column statistics limit.
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["add"]["stats_parsed"]["minValues"][&physical], 7);
    assert_eq!(rows[0]["add"]["stats_parsed"]["maxValues"][&physical], 9);
    assert_eq!(rows[0]["add"]["stats_parsed"]["nullCount"][&physical], 0);
    assert_eq!(rows[0]["add"]["dataChange"], false);
    let domain = domains
        .iter()
        .find(|row| row["domainMetadata"]["domain"] == "delta.clustering")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(domain["domainMetadata"]["configuration"].as_str().unwrap())?,
        json!({"clusteringColumns": [[physical]]})
    );
    Ok(())
}

#[rstest]
#[case::complete_hit(true, false, true, false)]
#[case::partial_hit(true, true, true, false)]
#[case::complete_miss(true, false, false, false)]
#[case::feature_absent(false, true, false, false)]
#[case::partial_tombstone(true, true, true, true)]
fn declarative_preparation_reuses_authoritative_metadata_without_io(
    #[case] clustered: bool,
    #[case] partial: bool,
    #[case] hit: bool,
    #[case] removed: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: suitable in-memory domain metadata, or a protocol without clustering.
    let builder = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(true)
                .num_data_skipping_indexed_cols(0),
        )
        .with_data(0, 0);
    let table = if clustered {
        builder.with_clustering_columns(["long_col"])
    } else {
        builder
    }
    .build()?;
    let setup_engine = SyncEngine::new_with_store(table.store().clone());
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    let domains = if hit {
        let domain_name = "delta.clustering".into();
        let configuration = r#"{"clusteringColumns":[["long_col"]]}"#.into();
        let domain = if removed {
            DomainMetadata::remove(domain_name, configuration)
        } else {
            DomainMetadata::new(domain_name, configuration)
        };
        [(domain.domain().to_owned(), domain)].into_iter().collect()
    } else {
        Default::default()
    };
    let crc = Crc {
        version: loaded.version(),
        metadata: loaded.table_configuration().metadata().clone(),
        protocol: loaded.table_configuration().protocol().clone(),
        domain_metadata_state: if partial {
            DomainMetadataState::Partial(domains)
        } else {
            DomainMetadataState::Complete(domains)
        },
        ..Default::default()
    };
    let snapshot = Arc::new(Snapshot::new_with_crc(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
        Some(Arc::new(crc)),
        true,
        false,
    )?);

    // WHEN: preparation has neither legacy handlers nor a plan executor available.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot, &PanicEngine)?;

    // THEN: only live cache hits retain clustering bounds, without requiring an executor.
    assert_eq!(
        writer
            .schema_context
            .stats_schema
            .field("minValues")
            .is_some(),
        hit && !removed
    );
    Ok(())
}

#[rstest]
#[case::partial_miss(false, false)]
#[case::stale_complete(true, true)]
#[case::stale_partial(true, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declarative_preparation_refreshes_unknown_or_stale_domains(
    #[case] stale: bool,
    #[case] complete: bool,
    #[values(false, true)] removed: bool,
    #[values("none", "name")] mapping: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: unknown or stale CRC domains, followed by a nested clustering change or removal.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint().column_mapping(mapping))
        .with_clustering_columns(["long_col"])
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(true)
                .num_data_skipping_indexed_cols(0),
        )
        .with_data(0, 0)
        .build()?;
    let setup_engine = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    let schema = initial.schema();
    let mode = initial.table_configuration().column_mapping_mode();
    let old_path = schema.field("long_col").unwrap().physical_name(mode);
    let nested_root = schema.field("nested_col").unwrap().physical_name(mode);
    let nested_leaf = schema
        .field_at(&column_name!("nested_col.a"))?
        .physical_name(mode);
    let old_config = json!({"clusteringColumns": [[old_path]]}).to_string();
    let new_config = json!({"clusteringColumns": [[nested_root, nested_leaf]]}).to_string();
    let domain = json!({"domainMetadata": {"domain": "delta.clustering", "removed": removed,
        "configuration": if removed { &old_config } else { &new_config }}});
    let mut file = add("changed.parquet", None);
    file["add"]["stats"] = json!(
        json!({"numRecords": 2,
        "minValues": {old_path: 1, nested_root: {nested_leaf: 7}},
        "maxValues": {old_path: 2, nested_root: {nested_leaf: 9}},
        "nullCount": {old_path: 0, nested_root: {nested_leaf: 0}}})
        .to_string()
    );
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        1,
        [file, domain].iter().join("\n"),
    )
    .await?;
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    let domains = if stale {
        let old = DomainMetadata::new("delta.clustering".into(), old_config);
        [(old.domain().to_owned(), old)].into_iter().collect()
    } else {
        Default::default()
    };
    let crc = Crc {
        version: if stale { 0 } else { 1 },
        metadata: initial.table_configuration().metadata().clone(),
        protocol: initial.table_configuration().protocol().clone(),
        domain_metadata_state: if complete {
            DomainMetadataState::Complete(domains)
        } else {
            DomainMetadataState::Partial(domains)
        },
        ..Default::default()
    };
    let snapshot = Arc::new(Snapshot::new_with_crc(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
        Some(Arc::new(crc)),
        true,
        false,
    )?);
    let engine = DelegatingEngine::new(Arc::new(PanicEngine))
        .with_plan_executor(Arc::new(SyncPlanExecutor::new(Some(table.store().clone()))));

    // WHEN: preparation and reconstruction resolve the current domain without legacy access.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot, &engine)?;
    let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
    let rows = json_rows(&execute(&engine, content)?, false)?;
    let domains = json_rows(&execute(&engine, non_content)?, false)?;

    // THEN: superseded bounds are absent, and only the current physical nested path is retained.
    assert_eq!(rows.len(), 1);
    let stats = &rows[0]["add"]["stats_parsed"];
    assert!(stats["minValues"][old_path].is_null());
    let domain = domains
        .iter()
        .find(|row| row["domainMetadata"]["domain"] == "delta.clustering");
    if removed {
        assert!(stats["minValues"].is_null());
        assert!(domain.is_none());
    } else {
        assert_eq!(stats["minValues"][nested_root][nested_leaf], 7);
        assert_eq!(stats["maxValues"][nested_root][nested_leaf], 9);
        assert_eq!(stats["nullCount"][nested_root][nested_leaf], 0);
        assert_eq!(
            domain.unwrap()["domainMetadata"]["configuration"],
            new_config
        );
    }
    Ok(())
}

struct TrailingMetadataErrorExecutor(SyncPlanExecutor);

impl PlanExecutor for TrailingMetadataErrorExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        let batches = self.0.execute_op(operation)?.into_data()?;
        Ok(PlanResult::Data(Box::new(batches.chain(std::iter::once(
            Err(crate::KernelError::generic(
                "late preparation metadata error",
            )),
        )))))
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declarative_preparation_reads_root_domains_without_sidecars(
    #[values(false, true)] late_error: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a cold V2 predecessor without a hint, with unavailable sidecars and unrelated domains.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_clustering_columns(["long_col"])
        .with_table_config(
            TableConfig::new()
                .write_stats_as_struct(true)
                .num_data_skipping_indexed_cols(0),
        )
        .with_log_state(
            LogState::with_latest_version(1)
                .with_checkpoint_at([1])
                .with_sidecars_if_enabled(None)
                .with_last_checkpoint_hint(LastCheckpointHintState::Missing),
        )
        .build()?;
    let unrelated = (0..20)
        .map(|i| {
            json!({"domainMetadata": {
                "domain": format!("unrelated.{i}"), "configuration": "unrelated", "removed": false,
            }})
        })
        .collect::<Vec<_>>();
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        2,
        unrelated.iter().join("\n"),
    )
    .await?;
    let setup_engine = SyncEngine::new_with_store(table.store().clone());
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup_engine)?;
    assert_eq!(loaded.log_segment().checkpoint_version, Some(1));
    let snapshot = Arc::new(Snapshot::new_with_crc(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
        None,
        true,
        false,
    )?);
    let sidecars = table
        .store()
        .list_with_delimiter(Some(&Path::from("_delta_log/_sidecars")))
        .await?;
    assert!(!sidecars.objects.is_empty());
    for sidecar in sidecars.objects {
        table.store().delete(&sidecar.location).await?;
    }
    let executor = SyncPlanExecutor::new(Some(table.store().clone()));
    let executor: Arc<dyn PlanExecutor> = if late_error {
        Arc::new(TrailingMetadataErrorExecutor(executor))
    } else {
        Arc::new(executor)
    };
    let engine = DelegatingEngine::new(Arc::new(PanicEngine)).with_plan_executor(executor);

    // WHEN: only the clustering domain is prepared through the supplied executor.
    let result = super::CheckpointWriter::try_new_declarative(snapshot, &engine);

    // THEN: sidecars and unrelated domains are unnecessary; late query errors still propagate.
    if late_error {
        ::test_utils::assert_result_error_with_message(result, "late preparation metadata error");
    } else {
        let writer = result?;
        assert!(
            writer
                .schema_context
                .stats_schema
                .field_at(&column_name!("minValues.long_col"))
                .is_ok()
        );
    }
    Ok(())
}

struct PreparationObserver {
    inner: SyncPlanExecutor,
    exchange: Arc<Mutex<(usize, usize, usize)>>,
}

impl PlanExecutor for PreparationObserver {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match self.inner.execute_op(operation)? {
            PlanResult::Data(batches) => {
                let exchange = self.exchange.clone();
                Ok(PlanResult::Data(Box::new(batches.map(move |batch| {
                    let batch = batch?.try_into_record_batch()?;
                    let rows = json_rows(std::slice::from_ref(&batch), false)?;
                    fn payload_values(value: &Value) -> usize {
                        1 + match value {
                            Value::Array(values) => values.iter().map(payload_values).sum(),
                            Value::Object(values) => values.values().map(payload_values).sum(),
                            _ => 0,
                        }
                    }
                    let mut counts = exchange.lock().unwrap();
                    counts.0 += batch.num_rows();
                    counts.1 += rows.iter().map(payload_values).sum::<usize>();
                    Ok(Box::new(ArrowEngineData::new(batch)) as _)
                }))))
            }
            result => {
                if matches!(result, PlanResult::ParquetFooter(_)) {
                    self.exchange.lock().unwrap().2 += 1;
                }
                Ok(result)
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_keeps_predecessor_descriptors_in_engine()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: real persisted sidecars beyond the hint cap, with a fixed one-commit tail.
    let mut observations = Vec::new();
    for sidecar_count in [3, 37] {
        let table = TestTableBuilder::new()
            .with_features(FeatureSet::new().v2_checkpoint())
            .with_table_config(TableConfig::new().write_stats_as_struct(false))
            .with_data(0, 0)
            .build()?;
        let setup = SyncEngine::new_with_store(table.store().clone());
        let initial = Snapshot::builder_for(table.table_root()).build(&setup)?;
        let schema = schema_ref! { (&crate::actions::ADD_FIELD), (&crate::actions::REMOVE_FIELD) };
        let mut root = vec![
            json!({"protocol": initial.table_configuration().protocol()}),
            json!({"metaData": initial.table_configuration().metadata()}),
            json!({"checkpointMetadata": {"version": 0, "tags": {
                "sidecarFileSchema": serde_json::to_string(&schema)?,
            }}}),
        ];
        for i in 0..sidecar_count {
            let batch = parse_json_impl(
                &StringArray::from(vec![add(&format!("file-{i}.parquet"), None).to_string()]),
                schema.clone(),
            )?;
            let bytes = record_batch_to_bytes(&batch);
            let name = format!("sidecar-{i}.parquet");
            root.push(json!({"sidecar": {"path": name, "sizeInBytes": bytes.len(),
                "modificationTime": 1}}));
            table
                .store()
                .put(
                    &Path::from(format!("_delta_log/_sidecars/{name}")),
                    bytes.into(),
                )
                .await?;
        }
        let root_path = Path::from(
            "_delta_log/00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.json",
        );
        table
            .store()
            .put(&root_path, root.iter().join("\n").into())
            .await?;
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            1,
            [
                json!({"remove":{"path":"file-0.parquet","deletionTimestamp":0,"dataChange":true}}),
                add("tail.parquet", None),
            ]
            .iter()
            .join("\n"),
        )
        .await?;
        let loaded = Snapshot::builder_for(table.table_root()).build(&setup)?;
        assert_eq!(loaded.log_segment().checkpoint_version, Some(0));
        let snapshot = Arc::new(Snapshot::new(
            loaded.log_segment().clone(),
            loaded.table_configuration().clone(),
        )?);
        let exchange = Arc::new(Mutex::new((0, 0, 0)));
        let engine = DelegatingEngine::new(Arc::new(PanicEngine)).with_plan_executor(Arc::new(
            PreparationObserver {
                inner: SyncPlanExecutor::new(Some(table.store().clone())),
                exchange: exchange.clone(),
            },
        ));

        // WHEN: preparation and both reconstruction routes cross the observed executor boundary.
        let writer = super::CheckpointWriter::try_new_declarative(snapshot.clone(), &engine)?;
        let combined = writer.declarative_checkpoint_data_plan(&engine)?;
        let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
        assert!(snapshot.cached_checkpoint_info().is_none());
        observations.push(*exchange.lock().unwrap());
        assert!(
            observations.last().unwrap().0 <= 2,
            "preparation returned complete descriptor rows: {observations:?}"
        );

        // THEN: terminal assertions may collect; expired removes suppress older adds completely.
        let content_rows = json_rows(&execute(&engine, content)?, false)?;
        assert_eq!(content_rows.len(), sidecar_count);
        assert!(
            content_rows
                .iter()
                .all(|row| row["add"]["path"] != "file-0.parquet")
        );
        assert!(
            content_rows
                .iter()
                .any(|row| row["add"]["path"] == "tail.parquet")
        );
        let mut split = content_rows;
        split.extend(json_rows(&execute(&engine, non_content.clone())?, false)?);
        let mut combined = json_rows(&execute(&engine, combined)?, false)?;
        combined.retain(|row| row.get("checkpointMetadata").is_none());
        split.sort_by_cached_key(Value::to_string);
        assert_eq!(combined, split);
        // WHEN: sidecar contents are unavailable, non-file replay still reads only root and tail.
        for i in 0..sidecar_count {
            table
                .store()
                .delete(&Path::from(format!(
                    "_delta_log/_sidecars/sidecar-{i}.parquet"
                )))
                .await?;
        }
        // THEN: the independent non-content plan still reconstructs protocol and metadata.
        assert_eq!(json_rows(&execute(&engine, non_content)?, false)?.len(), 2);
    }
    assert_eq!(
        observations[0], observations[1],
        "metadata must stay bounded as sidecars grow"
    );
    Ok(())
}

#[rstest]
#[case::json_sidecars("v2-checkpoints-json-with-sidecars")]
#[case::parquet_sidecars("v2-checkpoints-parquet-with-sidecars")]
#[case::json_inline("v2-checkpoints-json-without-sidecars")]
#[case::parquet_inline("v2-checkpoints-parquet-without-sidecars")]
#[case::structured_sidecars("v2-parquet-sidecars-struct-stats-only")]
#[case::classic_structured_inline("v2-classic-parquet-struct-stats-only")]
fn checkpoint_reconstruction_handles_prefetch_and_schema_discovery(
    #[case] table: &str,
    #[values(
        "complete",
        "omitted",
        "missing_schema",
        "invalid_schema",
        "absent",
        "stale",
        "mismatch"
    )]
    hint_state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: persisted inline/manifest checkpoints and independent legacy reconstruction results.
    let (setup, loaded, _tempdir) = load_test_table(table)?;
    let expected_writer = loaded.clone().create_checkpoint_writer(setup.as_ref())?;
    let expected = expected_writer
        .checkpoint_data(setup.as_ref())?
        .map(|batch| batch?.apply_selection_vector()?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let info = loaded.checkpoint_info(setup.as_ref())?.unwrap();
    let root = &loaded.log_segment().listed.checkpoint_parts[0];
    let metadata = crate::actions::CheckpointMetadata::new(
        root.version_as_i64()?,
        Some(
            [(
                crate::actions::SIDECAR_FILE_SCHEMA_TAG.to_owned(),
                serde_json::to_string(info.leaf_schema())?,
            )]
            .into(),
        ),
    );
    let mut hint = LastCheckpointHint {
        version: root.version,
        checkpoint_schema: Some(info.leaf_schema().clone()),
        v2_checkpoint: Some(LastCheckpointV2 {
            path: root.filename.clone(),
            sidecar_files: Some(
                info.sidecars
                    .iter()
                    .map(|file| {
                        crate::actions::Sidecar::new(
                            file.location.to_string(),
                            file.size.try_into().unwrap(),
                            file.last_modified,
                            None,
                        )
                    })
                    .collect(),
            ),
            non_file_actions: Some(vec![HintAction::CheckpointMetadata(metadata)]),
            ..Default::default()
        }),
        ..Default::default()
    };
    match hint_state {
        "omitted" => {
            let v2 = hint.v2_checkpoint.as_mut().unwrap();
            v2.sidecar_files = None;
            v2.non_file_actions = None;
            hint.checkpoint_schema = None;
        }
        "missing_schema" | "invalid_schema" => {
            hint.checkpoint_schema = None;
            let Some(HintAction::CheckpointMetadata(metadata)) = hint
                .v2_checkpoint
                .as_mut()
                .unwrap()
                .non_file_actions
                .as_mut()
                .unwrap()
                .first_mut()
            else {
                unreachable!()
            };
            metadata.tags = (hint_state == "invalid_schema").then(|| {
                [(
                    crate::actions::SIDECAR_FILE_SCHEMA_TAG.to_owned(),
                    "not a schema".to_owned(),
                )]
                .into()
            });
        }
        "stale" => hint.version = hint.version.checked_sub(1).unwrap(),
        "mismatch" => {
            hint.v2_checkpoint.as_mut().unwrap().path = format!(
                "{:020}.checkpoint.00000000-0000-0000-0000-000000000099.json",
                root.version
            )
        }
        _ => {}
    }
    let mut segment = loaded.log_segment().clone();
    segment.last_checkpoint_metadata = (hint_state != "absent").then_some(hint);
    let snapshot = Arc::new(Snapshot::new(
        segment,
        loaded.table_configuration().clone(),
    )?);
    let exchange = Arc::new(Mutex::new((0, 0, 0)));
    let engine = DelegatingEngine::new(Arc::new(PanicEngine)).with_plan_executor(Arc::new(
        PreparationObserver {
            inner: SyncPlanExecutor::default(),
            exchange: exchange.clone(),
        },
    ));

    // WHEN: both planning routes use only the real declarative executor, including footer probes.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot.clone(), &engine)?;
    let combined = writer.declarative_checkpoint_data_plan(&engine)?;
    let split = writer
        .schema_context
        .is_v2
        .then(|| writer.declarative_v2_checkpoint_data_plans(&engine))
        .transpose()?;
    let (rows, _, footers) = *exchange.lock().unwrap();

    // THEN: discovery is bounded and cold snapshots retain no partial complete-info cache entry.
    assert!(rows <= 2);
    assert!(footers <= 2, "at most one footer per reconstruction route");
    assert!(snapshot.cached_checkpoint_info().is_none());
    let combined = json_rows(&execute(&engine, combined)?, false)?;
    if let Some((content, non_content)) = split {
        let mut split = json_rows(&execute(&engine, content)?, false)?;
        split.extend(json_rows(&execute(&engine, non_content)?, false)?);
        let mut without_metadata = combined.clone();
        without_metadata.retain(|row| row.get("checkpointMetadata").is_none());
        split.sort_by_cached_key(Value::to_string);
        assert_eq!(without_metadata, split);
    }
    fn normalize(rows: Vec<Value>) -> Vec<Value> {
        let mut rows = rows;
        for row in &mut rows {
            if let Some(add) = row.get_mut("add")
                && let Some(stats) = add.get_mut("stats")
            {
                *stats = serde_json::from_str(stats.as_str().unwrap()).unwrap();
            }
            row.sort_all_objects();
        }
        rows.sort_by_cached_key(Value::to_string);
        rows
    }
    assert_eq!(normalize(combined), normalize(json_rows(&expected, false)?));
    Ok(())
}

struct FooterErrorExecutor(SyncPlanExecutor);

impl PlanExecutor for FooterErrorExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        if matches!(
            operation,
            Operation::IoOperation(crate::plans::IoOperation::ParquetFooter { .. })
        ) {
            return Err(crate::KernelError::generic(
                "injected discovery footer failure",
            ));
        }
        self.0.execute_op(operation)
    }
}

#[rstest]
#[case::duplicate_metadata("duplicate", "Duplicate checkpointMetadata")]
#[case::wrong_version("wrong_version", "version mismatch")]
#[case::null_metadata_version("null_metadata_version", "version")]
#[case::null_path("path", "sidecar")]
#[case::null_size("sizeInBytes", "sidecar")]
#[case::null_modification_time("modificationTime", "sidecar")]
#[case::negative_size("negative_size", "sidecar")]
#[case::late_query_error("late", "late preparation metadata error")]
#[case::footer_error("footer", "injected discovery footer failure")]
#[case::invalid_root_schema("invalid_schema", "")]
#[case::missing_root_schema("missing_schema", "")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_validates_discovery_and_propagates_errors(
    #[case] scenario: &str,
    #[case] message: &str,
    #[values(false, true)] parquet_root: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a root with valid metadata followed by optional corrupt or incomplete descriptors.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_table_config(TableConfig::new().write_stats_as_struct(false))
        .with_data(0, 0)
        .build()?;
    let setup = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&setup)?;
    let schema = schema_ref! { (&crate::actions::ADD_FIELD) };
    let batch = parse_json_impl(
        &StringArray::from(vec![add("kept.parquet", None).to_string()]),
        schema.clone(),
    )?;
    let bytes = record_batch_to_bytes(&batch);
    let descriptor = json!({"sidecar": {"path": "valid.parquet", "sizeInBytes": bytes.len(), "modificationTime": 1}});
    table
        .store()
        .put(
            &Path::from("_delta_log/_sidecars/valid.parquet"),
            bytes.into(),
        )
        .await?;
    let mut metadata = json!({"checkpointMetadata": {"version": 0, "tags": {
        "sidecarFileSchema": serde_json::to_string(&schema)?,
    }}});
    if scenario == "wrong_version" {
        metadata["checkpointMetadata"]["version"] = json!(10);
    }
    if scenario == "null_metadata_version" {
        metadata["checkpointMetadata"]["version"] = Value::Null;
    }
    if ["footer", "missing_schema"].contains(&scenario) {
        metadata["checkpointMetadata"]["tags"] = Value::Null;
    }
    if scenario == "invalid_schema" {
        metadata["checkpointMetadata"]["tags"]["sidecarFileSchema"] = json!("invalid schema");
    }
    let mut rows = vec![metadata.clone(), descriptor.clone()];
    if scenario == "duplicate" {
        rows.push(metadata);
    }
    if ["path", "sizeInBytes", "modificationTime", "negative_size"].contains(&scenario) {
        let mut malformed = descriptor;
        if scenario == "negative_size" {
            malformed["sidecar"]["sizeInBytes"] = json!(-1);
        } else {
            malformed["sidecar"][scenario] = Value::Null;
        }
        rows.push(malformed);
    }
    let extension = if parquet_root { "parquet" } else { "json" };
    let filename =
        format!("00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.{extension}");
    let bytes = if parquet_root {
        // The physical file permits NULLs; declared read-schema nullability must not hide them.
        let schema = schema_ref! {
            nullable "sidecar": { nullable "path": STRING, nullable "sizeInBytes": LONG,
                nullable "modificationTime": LONG },
            nullable "checkpointMetadata": { nullable "version": LONG,
                nullable "tags": (crate::schema::MapType::new(crate::schema::DataType::STRING,
                    crate::schema::DataType::STRING, true)) },
        };
        record_batch_to_bytes(&parse_json_impl(
            &StringArray::from(rows.iter().map(Value::to_string).collect::<Vec<_>>()),
            schema,
        )?)
    } else {
        rows.iter().join("\n").into()
    };
    let size = bytes.len();
    table
        .store()
        .put(&Path::from(format!("_delta_log/{filename}")), bytes.into())
        .await?;
    let mut segment = initial.log_segment().clone();
    segment.listed.checkpoint_parts = vec![
        crate::path::ParsedLogPath::new(crate::FileMeta::new(
            segment.log_root.join(&filename)?,
            1,
            size.try_into()?,
        ))
        .unwrap(),
    ];
    segment.checkpoint_version = Some(0);
    segment.listed.ascending_commit_files.clear();
    segment.last_checkpoint_metadata = None;
    let snapshot = Arc::new(Snapshot::new(
        segment,
        initial.table_configuration().clone(),
    )?);
    let executor = SyncPlanExecutor::new(Some(table.store().clone()));
    let executor: Arc<dyn PlanExecutor> = match scenario {
        "late" => Arc::new(TrailingMetadataErrorExecutor(executor)),
        "footer" => Arc::new(FooterErrorExecutor(executor)),
        _ => Arc::new(executor),
    };
    let engine = DelegatingEngine::new(Arc::new(PanicEngine)).with_plan_executor(executor);

    // WHEN: both reconstruction routes discover the predecessor with legacy handlers forbidden.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot, &engine)?;
    let combined = writer.declarative_checkpoint_data_plan(&engine);
    let split = writer.declarative_v2_checkpoint_data_plans(&engine);

    // THEN: discovery errors cannot produce partial state; invalid schema tags fall back to a
    // footer.
    if message.is_empty() {
        let combined = json_rows(&execute(&engine, combined?)?, false)?;
        assert!(
            combined
                .iter()
                .any(|row| row["add"]["path"] == "kept.parquet")
        );
        let (content, _) = split?;
        assert_eq!(json_rows(&execute(&engine, content)?, false)?.len(), 1);
    } else {
        let message =
            if parquet_root && ["path", "sizeInBytes", "modificationTime"].contains(&scenario) {
                scenario
            } else {
                message
            };
        ::test_utils::assert_result_error_with_message(combined, message);
        ::test_utils::assert_result_error_with_message(split, message);
    }
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reconstruction_without_predecessor_needs_no_discovery(
    #[values(false, true)] v2: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a published snapshot consisting only of JSON commits.
    let features = if v2 {
        FeatureSet::new().v2_checkpoint()
    } else {
        FeatureSet::new()
    };
    let table = TestTableBuilder::new()
        .with_features(features)
        .with_log_state(LogState::with_latest_version(1))
        .with_data(1, 1)
        .build()?;
    let setup = SyncEngine::new_with_store(table.store().clone());
    let loaded = Snapshot::builder_for(table.table_root()).build(&setup)?;
    assert_eq!(loaded.log_segment().checkpoint_version, None);
    let snapshot = Arc::new(Snapshot::new(
        loaded.log_segment().clone(),
        loaded.table_configuration().clone(),
    )?);
    let exchange = Arc::new(Mutex::new((0, 0, 0)));
    let engine = DelegatingEngine::new(Arc::new(PanicEngine)).with_plan_executor(Arc::new(
        PreparationObserver {
            inner: SyncPlanExecutor::new(Some(table.store().clone())),
            exchange: exchange.clone(),
        },
    ));

    // WHEN: preparation builds combined reconstruction and, where supported, split reconstruction.
    let writer = super::CheckpointWriter::try_new_declarative(snapshot.clone(), &engine)?;
    let combined = writer.declarative_checkpoint_data_plan(&engine)?;
    let split = v2
        .then(|| writer.declarative_v2_checkpoint_data_plans(&engine))
        .transpose()?;

    // THEN: discovery does no I/O and both routes reconstruct the commit-only table state.
    assert_eq!(*exchange.lock().unwrap(), (0, 0, 0));
    assert!(snapshot.cached_checkpoint_info().is_none());
    assert_eq!(
        json_rows(&execute(&engine, combined)?, false)?.len(),
        3 + usize::from(v2)
    );
    if let Some((content, non_content)) = split {
        assert_eq!(json_rows(&execute(&engine, content)?, false)?.len(), 1);
        assert_eq!(json_rows(&execute(&engine, non_content)?, false)?.len(), 2);
    }
    Ok(())
}
