use std::sync::Arc;

use ::test_utils::add_commit;
use ::test_utils::table_builder::{FeatureSet, TableConfig, TestTableBuilder};
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::Snapshot;
use crate::action_reconciliation::file_metadata::build_checkpoint_read_schema;
use crate::action_reconciliation::plan::VERSION;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{Metadata, Protocol};
use crate::arrow::array::{AsArray as _, StringArray};
use crate::arrow::compute::{filter, is_not_null};
use crate::arrow::record_batch::RecordBatch;
use crate::checkpoint::CheckpointSpec;
use crate::engine::PanicEngine;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::expressions::null_lit;
use crate::plans::ir::nodes::Operator;
use crate::scan::StructStats;
use crate::schema::{DataType, SchemaStructPatchBuilder, StructField, schema};
use crate::unit_test_utils::copy_test_table;
use crate::unit_test_utils::plans::{execute_plan as execute, json_rows};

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
#[tokio::test]
async fn checkpoint_plan_reconciles_all_groups_and_retains_after_replay(
    #[case] indexed_columns: i32,
    #[case] clustered: bool,
    #[values(false, true)] structured_stats: bool,
    #[values(None, Some(100i64))] txn_cutoff: Option<i64>,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let features = FeatureSet::new().deletion_vectors().domain_metadata();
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
    let spec = CheckpointSpec::V1;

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
            json!({"domainMetadata":{"domain":"deleted","configuration":"old","removed":false}}),
            json!({"domainMetadata":{"domain":"updated","configuration":"old","removed":false}}),
        ],
        vec![
            protocol,
            json!({"metaData":metadata}),
            json!({"remove":{"path":"expired.parquet","deletionTimestamp":100,"dataChange":true}}),
            json!({"remove":{"path":"recent.parquet","deletionTimestamp":101,"dataChange":true}}),
            json!({"remove":{"path":"same-path.parquet","deletionTimestamp":101,"dataChange":true,
            "deletionVector":{"storageType":"p","pathOrInlineDv":"file:///dv.bin","offset":0,
                "sizeInBytes":1,"cardinality":1}}}),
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
    if structured_stats {
        ::test_utils::assert_result_error_with_message(
            writer.declarative_checkpoint_data_plan(&PanicEngine),
            "V1 checkpoint plans require JSON-only statistics",
        );
        return Ok(());
    }
    let plan = writer
        .metadata_planner(ActionSet::ALL)?
        .with_checkpoint_info(snapshot.checkpoint_info(&engine)?)
        .replay()?
        .filter(Predicate::and(
            file_retention_predicate(100),
            non_content_retention_predicate(txn_cutoff),
        ))?
        .project_patch(checkpoint_file_projection)?
        .build()?;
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
            "+-------------------+-------------------+------------+---------------------------------------------------------------------------------------------+",
            "| path              | deletionTimestamp | dataChange | deletionVector                                                                              |",
            "+-------------------+-------------------+------------+---------------------------------------------------------------------------------------------+",
            "| same-path.parquet | 101               | false      | {storageType: p, pathOrInlineDv: file:///dv.bin, offset: 0, sizeInBytes: 1, cardinality: 1} |",
            "+-------------------+-------------------+------------+---------------------------------------------------------------------------------------------+",
        ]),
        ("txn", &["appId", "version", "lastUpdated"][..], &[
            "+--------+---------+-------------+",
            "| appId  | version | lastUpdated |",
            "+--------+---------+-------------+",
            "| app    | 1       | 100         |",
            "| legacy | 1       |             |",
            "| recent | 1       | 101         |",
            "+--------+---------+-------------+",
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
        if name == "txn" && txn_cutoff.is_some() {
            #[rustfmt::skip]
            let expected = [
        "+--------+---------+-------------+",
        "| appId  | version | lastUpdated |",
        "+--------+---------+-------------+",
        "| recent | 1       | 101         |",
        "+--------+---------+-------------+",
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
        6 + usize::from(clustered) + if txn_cutoff.is_none() { 3 } else { 1 }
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

#[rstest]
#[case::json_only(
    "both",
    StatsOptions::json_only(),
    "| base.parquet | {\"numRecords\":10} |       |"
)]
#[case::parsed_only(
    "both",
    StatsOptions::all_struct(),
    "| base.parquet |                   | 20    |"
)]
#[case::both(
    "both",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} | 20    |"
)]
#[case::json_null_stays_null(
    "json_null",
    StatsOptions::json_only(),
    "| base.parquet |                   |       |"
)]
#[case::parsed_null_stays_null(
    "native_null",
    StatsOptions::all_struct(),
    "| base.parquet |                   |       |"
)]
#[case::both_json_null(
    "json_null",
    StatsOptions::all(),
    "| base.parquet |                   | 20    |"
)]
#[case::both_native_null(
    "native_null",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} |       |"
)]
#[case::native_count_null(
    "native_count_null",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} |       |"
)]
#[case::json_source(
    "json",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} | 10    |"
)]
#[case::native_source(
    "native",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":20} | 20    |"
)]
#[case::non_string_json(
    "non_string_json",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":20} | 20    |"
)]
#[case::missing_count(
    "missing_count",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} | 10    |"
)]
#[case::incompatible_native(
    "incompatible",
    StatsOptions::all(),
    "| base.parquet | {\"numRecords\":10} | 10    |"
)]
#[case::no_stats_with_tail_and_filter(
    "none",
    StatsOptions::all(),
    "| base.parquet |                   |       |"
)]
#[case::missing_count_without_json_with_tail_and_filter(
    "missing_count_no_json",
    StatsOptions::all(),
    "| base.parquet |                   |       |"
)]
#[case::json_output_filter_uses_native(
    "filtered_both",
    StatsOptions::json_only(),
    "| base.parquet | {\"numRecords\":10} |       |"
)]
#[case::no_output(
    "both",
    StatsOptions::none(),
    "| base.parquet |                   |       |"
)]
#[tokio::test]
async fn checkpoint_selects_stats_for_each_output(
    #[case] source: &str,
    #[case] stats: StatsOptions,
    #[case] expected_base: &str,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let write_json = stats.synthesize_json;
    let write_struct = !matches!(stats.struct_stats(), StructStats::None);
    let with_filter = matches!(source, "none" | "missing_count_no_json" | "filtered_both");
    let persist = source == "native" || (source == "both" && write_json && write_struct);
    let with_tail = with_filter || persist;
    let table = TestTableBuilder::new().build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let writer = initial.create_checkpoint_writer(&engine)?;
    let source_stats = match source {
        "missing_count" | "missing_count_no_json" => schema! { nullable "tightBounds": BOOLEAN },
        "incompatible" => schema! { nullable "numRecords": STRING },
        _ => schema! { nullable "numRecords": LONG },
    };
    let available = build_checkpoint_read_schema(
        &writer.schema_context.checkpoint_base_schema,
        &source_stats,
        None,
    )?;
    let patch = SchemaStructPatchBuilder::new();
    let patch = match source {
        "none" => patch
            .drop_at(["add"], "stats")
            .drop_at(["add"], "stats_parsed"),
        "native" | "missing_count_no_json" => patch.drop_at(["add"], "stats"),
        "json" => patch.drop_at(["add"], "stats_parsed"),
        "non_string_json" => patch.replace_at(
            ["add"],
            "stats",
            StructField::nullable("stats", DataType::LONG),
        ),
        _ => patch,
    };
    let available = Arc::new(patch.build(&available)?);
    let native = match source {
        "missing_count" | "missing_count_no_json" => json!({"tightBounds":false}),
        "incompatible" => json!({"numRecords":"incompatible"}),
        "native_null" => Value::Null,
        "native_count_null" => json!({"numRecords":null}),
        _ => json!({"numRecords":20}),
    };
    let json = if source == "non_string_json" {
        json!(10)
    } else {
        json!((source != "json_null").then_some("{\"numRecords\":10}"))
    };
    let row = json!({"add":{
        "path":"base.parquet", "partitionValues":{}, "size":10,
        "modificationTime":1, "dataChange":false, "stats":json, "stats_parsed":native,
    }});
    table.write_checkpoint(
        0,
        parse_json_impl(&StringArray::from(vec![row.to_string()]), available)?,
    )?;
    if with_tail {
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            1,
            add("tail.parquet", None).to_string(),
        )
        .await?;
    }
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let stats_schema = Arc::new(schema! { nullable "numRecords": LONG });
    let mut planner = MetadataPlanner::new(snapshot.log_segment(), ActionSet::live_adds(), false)
        .with_checkpoint_info(snapshot.checkpoint_info(&engine)?)
        .with_stats(stats)
        .with_stats_schemas(
            (write_json || write_struct || with_filter).then(|| stats_schema.clone()),
            write_struct.then_some(stats_schema),
        );
    if with_filter {
        planner = planner.with_stats_filter(Some(Predicate::or(
            col!("add.stats_parsed.numRecords").is_null(),
            col!("add.stats_parsed.numRecords").gt(lit(if source == "filtered_both" {
                15i64
            } else {
                1
            })),
        )));
    }
    let plan = planner
        .replay()?
        .project_patch(|patch| {
            patch
                .append(
                    StructField::nullable("path", DataType::STRING),
                    col!("add.path"),
                )
                .append(
                    StructField::nullable("json_stats_string", DataType::STRING),
                    if write_json {
                        col!("add.stats")
                    } else {
                        null_lit(DataType::STRING)
                    },
                )
                .append(
                    StructField::nullable("count", DataType::LONG),
                    if write_struct {
                        col!("add.stats_parsed.numRecords")
                    } else {
                        null_lit(DataType::LONG)
                    },
                )
                .drop("add")
                .drop(VERSION)
        })?
        .build()?;
    for node in &plan.nodes {
        if let Operator::ScanParquet(scan) = &node.op
            && source == "both"
        {
            assert_eq!(scan.schema.contains_col(["add", "stats"]), write_json);
            assert_eq!(
                scan.schema.contains_col(["add", "stats_parsed"]),
                write_struct
            );
        }
    }
    let actual = execute(&engine, plan)?;
    #[rustfmt::skip]
    let mut expected = vec![
        "+--------------+-------------------+-------+",
        "| path         | json_stats_string | count |",
        "+--------------+-------------------+-------+",
        expected_base,
        "+--------------+-------------------+-------+",
    ];
    if with_tail && source != "filtered_both" {
        expected.insert(
            4,
            if write_struct {
                "| tail.parquet | {\"numRecords\":2}  | 2     |"
            } else {
                "| tail.parquet | {\"numRecords\":2}  |       |"
            },
        );
    }
    ::test_utils::assert_batches_sorted_eq!(expected, &actual);
    if persist {
        let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
        execute(&engine, writer.declarative_checkpoint_plan(&engine)?)?;
        let reloaded = Snapshot::builder_for(table.table_root()).build(&engine)?;
        assert_eq!(reloaded.log_segment().checkpoint_version, Some(1));
        let writer = reloaded.create_checkpoint_writer(&engine)?;
        let rows = json_rows(
            &execute(&engine, writer.declarative_checkpoint_data_plan(&engine)?)?,
            true,
        )?;
        let base = rows
            .iter()
            .find(|row| row["add"]["path"] == "base.parquet")
            .unwrap();
        let stats: Value = serde_json::from_str(base["add"]["stats"].as_str().unwrap())?;
        assert_eq!(
            stats["numRecords"],
            if source == "native" { 20 } else { 10 }
        );
    }

    Ok(())
}

#[rstest]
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
    let files = snapshot
        .log_segment()
        .listed
        .checkpoint_parts
        .iter()
        .map(|file| file.location.clone())
        .collect::<Vec<_>>();
    let expected = engine
        .parquet_handler()
        .read_parquet_files(&files, writer.read_schema.clone(), None)?
        .map(|data| data?.try_into_record_batch())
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
