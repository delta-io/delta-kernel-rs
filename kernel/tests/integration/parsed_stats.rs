//! Integration tests for parsed-stats output.

use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS, STATS_PARSED};
use delta_kernel::arrow::array::{
    Array, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use delta_kernel::arrow::compute::filter_record_batch;
use delta_kernel::arrow::datatypes::DataType as ArrowDataType;
use delta_kernel::arrow::util::display::{ArrayFormatter, FormatOptions};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::expressions::{Predicate as Pred, column_name, expr};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::scan::StatsOptions;
use delta_kernel::schema::schema_ref;
use delta_kernel::table_features::ColumnMappingMode;
use rstest::rstest;
use serde_json::json;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::table_builder::{
    FeatureSet, LogState, TableConfig, no_checkpoint_stats, unpartitioned, version_latest,
};
use test_utils::{
    LoggingTest, add_commit, create_table_and_load_snapshot, get_column, test_context,
    test_table_setup_mt,
};
use url::Url;

use crate::common::read_utils::read_parquet_file;
use crate::common::write_utils::{load_existing_single_file_checkpoint_path, set_table_properties};

/// Validate that JSON stats object values match the corresponding parsed struct array.
///
/// Panics on missing fields to surface regressions where the parsed-stats schema drops a column.
// TODO: cover interval columns once the default engine supports writing/stats for them.
fn assert_stats_struct_matches_json(
    struct_array: &StructArray,
    json_object: &serde_json::Map<String, serde_json::Value>,
    row_idx: usize,
    field_path: &str,
) {
    for (col_name, json_val) in json_object {
        let path = format!("{field_path}.{col_name}");
        let col = struct_array
            .column_by_name(col_name)
            .unwrap_or_else(|| panic!("{path}: present in JSON but missing from parsed struct"));
        if col.is_null(row_idx) {
            assert!(
                json_val.is_null(),
                "{path}: parsed is null but JSON is {json_val:?} at row {row_idx}"
            );
            continue;
        }
        match json_val {
            serde_json::Value::Number(n) => {
                if let Some(arr) = col.as_any().downcast_ref::<Int8Array>() {
                    assert_eq!(
                        n.as_i64().unwrap(),
                        i64::from(arr.value(row_idx)),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Int16Array>() {
                    assert_eq!(
                        n.as_i64().unwrap(),
                        i64::from(arr.value(row_idx)),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                    assert_eq!(
                        n.as_i64().unwrap(),
                        i64::from(arr.value(row_idx)),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                    assert_eq!(
                        n.as_i64().unwrap(),
                        arr.value(row_idx),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
                    assert_eq!(
                        n.as_f64().unwrap(),
                        f64::from(arr.value(row_idx)),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                    assert_eq!(
                        n.as_f64().unwrap(),
                        arr.value(row_idx),
                        "{path} mismatch at row {row_idx}"
                    );
                } else if let Some(arr) = col.as_any().downcast_ref::<Decimal128Array>() {
                    let ArrowDataType::Decimal128(_, scale) = arr.data_type() else {
                        unreachable!("Decimal128Array always has a Decimal128 data type")
                    };
                    assert_eq!(
                        n.as_f64().unwrap(),
                        arr.value(row_idx) as f64 / 10f64.powi(i32::from(*scale)),
                        "{path} mismatch at row {row_idx}"
                    );
                } else {
                    panic!("{path}: expected numeric array, got {:?}", col.data_type());
                }
            }
            serde_json::Value::String(s) => {
                let format_options = FormatOptions::default()
                    .with_display_error(true)
                    .with_timestamp_format(Some("%Y-%m-%dT%H:%M:%S%.3f"))
                    .with_timestamp_tz_format(Some("%Y-%m-%dT%H:%M:%S%.3fZ"));
                let formatter = ArrayFormatter::try_new(col.as_ref(), &format_options)
                    .unwrap_or_else(|e| panic!("{path}: cannot build formatter: {e}"));
                let actual = formatter.value(row_idx).to_string();
                assert_eq!(&actual, s, "{path} mismatch at row {row_idx}");
            }
            serde_json::Value::Object(sub_obj) => {
                let sub_struct = col
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap_or_else(|| {
                        panic!("{path}: expected StructArray, got {:?}", col.data_type())
                    });
                assert_stats_struct_matches_json(sub_struct, sub_obj, row_idx, &path);
            }
            serde_json::Value::Null => {
                assert!(
                    col.is_null(row_idx),
                    "{path}: JSON is null but parsed is non-null at row {row_idx}"
                );
            }
            other => panic!("{path}: unsupported JSON variant {other:?} at row {row_idx}"),
        }
    }
}

/// Builds a table with `delta.checkpoint.writeStatsAsStruct=true` and a nested schema,
/// then verifies the parsed-stats struct column matches the JSON `stats` string.
#[rstest]
fn scan_metadata_with_stats_columns_kernel_written(
    #[values(
        ColumnMappingMode::None,
        ColumnMappingMode::Id,
        ColumnMappingMode::Name
    )]
    cm_mode: ColumnMappingMode,
) {
    let cm_str = match cm_mode {
        ColumnMappingMode::None => "none",
        ColumnMappingMode::Id => "id",
        ColumnMappingMode::Name => "name",
    };
    let (engine, snapshot, _table) = test_context!(
        LogState::with_latest_version(1).with_checkpoint_at([1]),
        FeatureSet::empty().column_mapping(cm_str),
        unpartitioned(),
        TableConfig::new().write_stats_as_struct(true),
        version_latest(),
    );

    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .build()
        .unwrap();

    let scan_metadata_results: Vec<_> = scan
        .scan_metadata(&engine)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert!(
        !scan_metadata_results.is_empty(),
        "Should have scan metadata"
    );

    let mut total_num_records: i64 = 0;
    let mut file_count = 0;

    for scan_metadata in scan_metadata_results {
        let (underlying_data, selection_vector) = scan_metadata.scan_files.into_parts();
        let batch: RecordBatch = ArrowEngineData::try_from_engine_data(underlying_data)
            .unwrap()
            .into();
        let filtered_batch =
            filter_record_batch(&batch, &BooleanArray::from(selection_vector)).unwrap();

        let stats_parsed = get_column!(filtered_batch, STATS_PARSED, StructArray);
        let num_records = get_column!(stats_parsed, NUM_RECORDS, Int64Array);
        let min_values = get_column!(stats_parsed, MIN_VALUES, StructArray);
        let max_values = get_column!(stats_parsed, MAX_VALUES, StructArray);
        let null_count = get_column!(stats_parsed, NULL_COUNT, StructArray);
        let stats_json = get_column!(filtered_batch, "stats", StringArray);

        for i in 0..stats_json.len() {
            if stats_parsed.is_null(i) || stats_json.is_null(i) {
                continue;
            }

            let json_stats: serde_json::Value =
                serde_json::from_str(stats_json.value(i)).expect("stats JSON should be valid");

            let json_num = json_stats
                .get(NUM_RECORDS)
                .and_then(|v| v.as_i64())
                .expect("stats JSON must contain numRecords");
            assert_eq!(
                json_num,
                num_records.value(i),
                "numRecords mismatch at row {i}"
            );

            let min_obj = json_stats
                .get(MIN_VALUES)
                .and_then(|v| v.as_object())
                .expect("stats JSON must contain minValues object");
            assert_stats_struct_matches_json(min_values, min_obj, i, MIN_VALUES);

            let max_obj = json_stats
                .get(MAX_VALUES)
                .and_then(|v| v.as_object())
                .expect("stats JSON must contain maxValues object");
            assert_stats_struct_matches_json(max_values, max_obj, i, MAX_VALUES);

            let null_obj = json_stats
                .get(NULL_COUNT)
                .and_then(|v| v.as_object())
                .expect("stats JSON must contain nullCount object");
            assert_stats_struct_matches_json(null_count, null_obj, i, NULL_COUNT);

            total_num_records += num_records.value(i);
            file_count += 1;
        }
    }

    // The builder writes one data commit (v=1; v=0 is create-table with no data) of one
    // file with the default 10 rows.
    assert_eq!(file_count, 1, "Should have processed exactly one file");
    assert_eq!(total_num_records, 10, "Should have exactly 10 numRecords");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_preserves_missing_empty_and_populated_stats_shapes()
-> Result<(), Box<dyn std::error::Error>> {
    let (_tmp_dir, table_path, engine) = test_table_setup_mt()?;
    let table_url = Url::from_directory_path(&table_path)
        .map_err(|_| "table path should be a valid directory URL")?;
    let schema = schema_ref! { nullable "id": LONG };
    let snapshot = create_table_and_load_snapshot(&table_path, schema, engine.as_ref(), &[])?;
    let snapshot = set_table_properties(
        &table_path,
        &table_url,
        engine.as_ref(),
        snapshot.version(),
        &[
            ("delta.checkpoint.writeStatsAsStruct", "true"),
            ("delta.checkpoint.writeStatsAsJson", "false"),
        ],
    )?;

    let actions = [
        json!({
            "add": {
                "path": "missing-stats.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "dataChange": true,
                "stats": null
            }
        }),
        json!({
            "add": {
                "path": "empty-stats.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "dataChange": true,
                "stats": "{}"
            }
        }),
        json!({
            "add": {
                "path": "populated-stats.parquet",
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "dataChange": true,
                "stats": r#"{"numRecords":1,"minValues":{"id":1},"maxValues":{"id":1},"nullCount":{"id":0}}"#
            }
        }),
    ]
    .into_iter()
    .map(|action| serde_json::to_string(&action))
    .collect::<Result<Vec<_>, _>>()?
    .join("\n");
    let store = LocalFileSystem::new();
    add_commit(table_url.as_str(), &store, snapshot.version() + 1, actions).await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    snapshot.checkpoint(engine.as_ref(), None)?;

    let checkpoint_path =
        load_existing_single_file_checkpoint_path(&table_path, snapshot.version());
    let checkpoint = read_parquet_file(&checkpoint_path);
    let add = get_column!(checkpoint, "add", StructArray);
    let add_rows = BooleanArray::from_iter((0..add.len()).map(|row| Some(add.is_valid(row))));
    let checkpoint_adds = filter_record_batch(&checkpoint, &add_rows)?;
    let add = get_column!(checkpoint_adds, "add", StructArray);
    assert!(add.column_by_name("stats").is_none());
    let paths = get_column!(add, "path", StringArray);
    let stats_parsed = get_column!(add, STATS_PARSED, StructArray);
    let mut validity: Vec<_> = (0..add.len())
        .map(|row| (paths.value(row), stats_parsed.is_valid(row)))
        .collect();
    validity.sort_unstable();
    assert_eq!(
        validity,
        vec![
            ("empty-stats.parquet", true),
            ("missing-stats.parquet", false),
            ("populated-stats.parquet", true),
        ]
    );

    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let predicate = Arc::new(Pred::from_expr(expr!(col("id") > 10i64)));
    let scan = snapshot.scan_builder().with_predicate(predicate).build()?;
    let mut selected_paths = Vec::new();
    for scan_metadata in scan.scan_metadata(engine.as_ref())? {
        selected_paths = scan_metadata?.visit_scan_files(selected_paths, |paths, file| {
            paths.push(file.path);
        })?;
    }
    selected_paths.sort_unstable();
    assert_eq!(
        selected_paths,
        vec!["empty-stats.parquet", "missing-stats.parquet"]
    );

    Ok(())
}

#[rstest]
#[case::missing_from_typed_schema("1", false)]
#[case::present_with_null_file("2", true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_stats_diagnostic_for_predicate_free_listing(
    #[case] indexed_columns: &str,
    #[case] has_typed_bound: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: the checkpoint indexes either one or both columns, but the Add JSON has bounds for
    // both. A second file contains only nulls in the requested column.
    let (_tmp, table_path, engine) = test_table_setup_mt()?;
    let table_url = Url::from_directory_path(&table_path).unwrap();
    let snapshot = create_table_and_load_snapshot(
        &table_path,
        schema_ref! { nullable "id": LONG, nullable "requested_key": LONG },
        engine.as_ref(),
        &[
            ("delta.checkpoint.writeStatsAsStruct", "true"),
            ("delta.checkpoint.writeStatsAsJson", "true"),
            ("delta.dataSkippingNumIndexedCols", indexed_columns),
        ],
    )?;
    let adds = [("bounded.parquet", Some(4)), ("all-null.parquet", None)].map(|(path, bound)| {
        let stats = json!({
            "numRecords": 1,
            "minValues": {"id": 1, "requested_key": bound},
            "maxValues": {"id": 1, "requested_key": bound},
            "nullCount": {"id": 0, "requested_key": i32::from(bound.is_none())},
        });
        json!({"add": {"path": path, "partitionValues": {}, "size": 1,
            "modificationTime": 1, "dataChange": true, "stats": stats.to_string()}})
        .to_string()
    });
    add_commit(
        table_url.as_str(),
        &LocalFileSystem::new(),
        snapshot.version() + 1,
        adds.join("\n"),
    )
    .await?;
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    snapshot.checkpoint(engine.as_ref(), None)?;
    let checkpoint = read_parquet_file(&load_existing_single_file_checkpoint_path(
        &table_path,
        snapshot.version(),
    ));
    let add = get_column!(checkpoint, "add", StructArray);
    let json_stats = get_column!(add, "stats", StringArray);
    let paths = get_column!(add, "path", StringArray);
    let bounded_row = paths
        .iter()
        .position(|p| p == Some("bounded.parquet"))
        .unwrap();
    let null_row = paths
        .iter()
        .position(|p| p == Some("all-null.parquet"))
        .unwrap();
    let bounded_json: serde_json::Value = serde_json::from_str(json_stats.value(bounded_row))?;
    let typed = get_column!(add, STATS_PARSED, StructArray);
    for stat in [MIN_VALUES, MAX_VALUES] {
        assert_eq!(bounded_json[stat]["requested_key"], 4);
        let fields = get_column!(typed, stat, StructArray);
        let leaf = fields.column_by_name("requested_key");
        assert_eq!(leaf.is_some(), has_typed_bound);
        if let Some(leaf) = leaf {
            assert!(leaf.is_null(null_row));
        }
    }

    // WHEN: a connector requests structured bounds for later pruning without pushing a predicate.
    let scan = Snapshot::builder_for(table_url)
        .build(engine.as_ref())?
        .scan_builder()
        .with_correlation_id("listing-diagnostic-test")
        .with_stats(StatsOptions::struct_columns(vec![
            column_name!("id"),
            column_name!("requested_key"),
        ]))
        .build()?;
    let capture = LoggingTest::new();
    let metadata = scan.scan_metadata(engine.as_ref())?;

    // THEN: the schema decision is visible before reading any batch, even when a file has nulls.
    let logs = capture.logs();
    let event = checkpoint_stats_event(&logs);
    let (covered, stats_coverage, missing_stats, paths) = if has_typed_bound {
        (2, "complete", "[]", "[]")
    } else {
        (
            1,
            "incomplete",
            "[(Some(false), Some(false), Some(false))]",
            r#"[["requested_key"]]"#,
        )
    };
    for field in [
        "snapshot_version=1",
        "checkpoint_version=1",
        "kernel_predicate=false",
        "listing-diagnostic-test",
        "stats_source=\"typed\"",
        "json_stats=\"present\"",
        "typed_column=\"present\"",
        "num_records=\"present\"",
        "tight_bounds=\"present\"",
        "requested_paths=2",
        &format!("fully_covered_paths={covered}"),
        &format!("stats_coverage={stats_coverage:?}"),
        &format!("missing_stats={missing_stats}"),
        &format!("physical_paths={paths}"),
    ] {
        assert!(event.contains(field), "missing {field} in {event}");
    }
    assert_eq!(
        event.matches("requested_key").count(),
        usize::from(!has_typed_bound),
        "{event}"
    );
    let mut files = Vec::new();
    for batch in metadata {
        files = batch?.visit_scan_files(files, |files, file| files.push(file.path))?;
    }
    files.sort_unstable();
    assert_eq!(files, ["all-null.parquet", "bounded.parquet"]);
    Ok(())
}

#[test]
fn checkpoint_stats_diagnostic_identifies_sidecar_footer_and_pushed_predicate()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: this V2 checkpoint keeps five one-row files in a typed-stats-only sidecar.
    let table = delta_kernel::try_parse_uri("./tests/data/v2-json-sidecars-struct-stats-only/")?;
    let engine = test_utils::create_default_engine(&table)?;
    let scan = Snapshot::builder_for(table)
        .build(engine.as_ref())?
        .scan_builder()
        .with_stats(StatsOptions::struct_columns(vec![column_name!("id")]))
        .with_predicate(Arc::new(Pred::from_expr(expr!(col("id") > 3i64))))
        .build()?;

    // WHEN: Kernel reads the file-action schema and pushes the predicate into replay.
    let capture = LoggingTest::new();
    let metadata = scan.scan_metadata(engine.as_ref())?;
    let logs = capture.logs();
    let event = checkpoint_stats_event(&logs);

    // THEN: the event identifies the file-action footer, and only files for IDs 4 and 5 survive.
    for field in [
        "schema_source=\"first_sidecar_footer\"",
        "json_stats=\"absent\"",
        "stats_source=\"typed\"",
        "kernel_predicate=true",
    ] {
        assert!(event.contains(field), "missing {field} in {event}");
    }
    let mut count = 0;
    for batch in metadata {
        count = batch?.visit_scan_files(count, |n, _| *n += 1)?;
    }
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn checkpoint_stats_diagnostic_reports_json_fallback_when_stats_columns_are_absent() {
    // GIVEN: a classic Parquet checkpoint that contains neither JSON nor typed stats.
    let (engine, snapshot, _table) = test_context!(
        LogState::with_latest_version(1).with_checkpoint_at([1]),
        FeatureSet::empty(),
        unpartitioned(),
        no_checkpoint_stats(),
        version_latest(),
    );
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .build()
        .unwrap();

    // WHEN: replay falls back to the JSON projection.
    let capture = LoggingTest::new();
    let _metadata = scan.scan_metadata(&engine).unwrap();

    // THEN: the event distinguishes that selection from the absent physical stats columns.
    let logs = capture.logs();
    let event = checkpoint_stats_event(&logs);
    for field in [
        "stats_source=\"json\"",
        "json_stats=\"absent\"",
        "typed_column=\"absent\"",
        "num_records=\"absent\"",
        "tight_bounds=\"absent\"",
    ] {
        assert!(event.contains(field), "missing {field} in {event}");
    }
}

fn checkpoint_stats_event(logs: &str) -> &str {
    let mut events = logs
        .lines()
        .filter(|line| line.contains("Checkpoint stats projection"));
    let event = events.next().expect("checkpoint stats projection event");
    assert!(
        events.next().is_none(),
        "duplicate checkpoint stats projection"
    );
    event
}

#[test]
fn json_stats_truncate_timestamps_to_milliseconds() {
    let (engine, snapshot, _table) = test_context!(
        LogState::with_latest_version(1).with_checkpoint_at([1]),
        FeatureSet::empty(),
        unpartitioned(),
        TableConfig::new().write_stats_as_struct(true),
        version_latest(),
    );

    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .build()
        .unwrap();

    let mut checked = 0;
    for scan_metadata in scan.scan_metadata(&engine).unwrap() {
        let (underlying_data, selection_vector) = scan_metadata.unwrap().scan_files.into_parts();
        let batch: RecordBatch = ArrowEngineData::try_from_engine_data(underlying_data)
            .unwrap()
            .into();
        let filtered_batch =
            filter_record_batch(&batch, &BooleanArray::from(selection_vector)).unwrap();
        let stats_json = get_column!(filtered_batch, "stats", StringArray);

        for i in 0..filtered_batch.num_rows() {
            let json: serde_json::Value = serde_json::from_str(stats_json.value(i)).unwrap();
            for bound in [MIN_VALUES, MAX_VALUES] {
                for (col, rendered) in json[bound].as_object().unwrap() {
                    let Some(ts) = rendered.as_str().filter(|s| s.contains('T')) else {
                        continue; // not a timestamp column
                    };
                    let fraction = ts
                        .trim_end_matches('Z')
                        .rsplit_once('.')
                        .unwrap_or_else(|| panic!("{bound}.{col} = {ts:?} has no fraction"))
                        .1;
                    assert_eq!(fraction.len(), 3, "{bound}.{col} = {ts:?}");
                    // The builder's values end in .298677, which floors to .298 rather than
                    // rounding to .299.
                    assert!(ts.ends_with(".298Z") || ts.ends_with(".298"), "{ts:?}");
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 0, "no timestamp stats were checked");
}

#[cfg(feature = "adaptive-metadata-in-dev")]
mod adaptive_metadata {
    use std::sync::Arc;

    use delta_kernel::actions::{TIGHT_BOUNDS, TIGHT_STATS};
    use delta_kernel::arrow::array::TimestampMicrosecondArray;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::schema::schema_ref;
    use test_utils::{
        add_commit, create_table_with_column_mapping_mode, engine_store_setup, insert_data,
        read_actions_from_commit,
    };
    use url::Url;

    use super::*;

    /// Only adaptiveMetadata tables define `tightStats`, so only their `stats_parsed` carries it.
    #[rstest]
    #[case::adaptive_metadata(
        vec!["adaptiveMetadata-preview"],
        "id",
        Some(vec![Some(true), Some(false), None]),
    )]
    #[case::without_adaptive_metadata(vec![], "none", None)]
    #[tokio::test]
    async fn scan_metadata_parses_tight_stats_only_on_adaptive_metadata_tables(
        #[case] features: Vec<&str>,
        #[case] column_mapping_mode: &str,
        #[case] expected: Option<Vec<Option<bool>>>,
    ) {
        let store = Arc::new(InMemory::new());
        let engine = DefaultEngineBuilder::new(store.clone()).build();
        let table_root = Url::parse("memory:///").unwrap();
        create_table_with_column_mapping_mode(
            store.clone(),
            table_root.clone(),
            schema_ref! { nullable "id": LONG },
            &[],
            true,
            features.clone(),
            features,
            column_mapping_mode,
        )
        .await
        .unwrap();
        let add = |path: &str, stats: &str| {
            serde_json::json!({"add": {
                "path": path,
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "dataChange": true,
                "stats": stats,
            }})
            .to_string()
        };
        // adaptiveMetadata snapshots read the newest commit's In-Commit Timestamp.
        let commit_info =
            serde_json::json!({"commitInfo": {"timestamp": 1, "inCommitTimestamp": 1}}).to_string();
        let commit = [
            commit_info,
            add(
                "a.parquet",
                r#"{"numRecords":1,"tightBounds":true,"tightStats":true}"#,
            ),
            add(
                "b.parquet",
                r#"{"numRecords":1,"tightBounds":false,"tightStats":false}"#,
            ),
            add("c.parquet", r#"{"numRecords":1}"#),
        ]
        .join("\n");
        add_commit(table_root.as_str(), store.as_ref(), 1, commit)
            .await
            .unwrap();

        let scan = Snapshot::builder_for(table_root.as_str())
            .build(&engine)
            .unwrap()
            .scan_builder()
            .with_stats(StatsOptions::all_struct())
            .build()
            .unwrap();
        let mut actual: Option<Vec<(String, Option<bool>)>> = None;
        let mut num_files = 0;
        for scan_metadata in scan.scan_metadata(&engine).unwrap() {
            let (data, selection_vector) = scan_metadata.unwrap().scan_files.into_parts();
            let batch: RecordBatch = ArrowEngineData::try_from_engine_data(data).unwrap().into();
            let batch = filter_record_batch(&batch, &BooleanArray::from(selection_vector)).unwrap();
            num_files += batch.num_rows();
            let paths = get_column!(batch, "path", StringArray);
            let stats_parsed = get_column!(batch, STATS_PARSED, StructArray);
            let Some(tight_stats) = stats_parsed.column_by_name(TIGHT_STATS) else {
                continue;
            };
            let tight_stats = tight_stats.as_any().downcast_ref::<BooleanArray>().unwrap();
            actual.get_or_insert_with(Vec::new).extend(
                paths
                    .iter()
                    .zip(tight_stats)
                    .map(|(path, tight)| (path.unwrap().to_string(), tight)),
            );
        }

        let actual = actual.map(|mut rows| {
            rows.sort();
            rows.into_iter().map(|(_, tight)| tight).collect::<Vec<_>>()
        });
        assert_eq!(num_files, 3);
        assert_eq!(actual, expected);
    }

    /// adaptiveMetadata `add.stats` carry `tightStats` and keep every microsecond digit of
    /// timestamp bounds, while other tables truncate them down to milliseconds.
    #[rstest]
    #[case::adaptive_metadata(
        vec!["adaptiveMetadata-preview"],
        "id",
        "2026-07-02T15:55:55.298677Z",
        Some(true)
    )]
    #[case::without_adaptive_metadata(vec![], "none", "2026-07-02T15:55:55.298Z", None)]
    #[tokio::test]
    async fn committed_timestamp_stats_precision_follows_adaptive_metadata(
        #[case] features: Vec<&str>,
        #[case] column_mapping_mode: &str,
        #[case] expected_bound: &str,
        #[case] expected_tight_stats: Option<bool>,
    ) {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_dir_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let (store, engine, table_location) = engine_store_setup("ts_table", Some(&temp_dir_url));
        let engine = Arc::new(engine);
        let table_url = create_table_with_column_mapping_mode(
            store,
            table_location,
            schema_ref! { nullable "ts": TIMESTAMP },
            &[],
            true,
            features.clone(),
            features,
            column_mapping_mode,
        )
        .await
        .unwrap();
        let snapshot = Snapshot::builder_for(table_url.clone())
            .build(engine.as_ref())
            .unwrap();
        let ts = TimestampMicrosecondArray::from(vec![1_783_007_755_298_677]).with_timezone("UTC");
        insert_data(snapshot, &engine, vec![Arc::new(ts)])
            .await
            .unwrap()
            .unwrap_committed();

        let adds = read_actions_from_commit(&table_url, 1, "add").unwrap();
        let [add] = adds.as_slice() else {
            panic!("expected one add, got {adds:?}");
        };
        let stats: serde_json::Value =
            serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
        for bound in [MIN_VALUES, MAX_VALUES] {
            let values: Vec<_> = stats[bound].as_object().unwrap().values().collect();
            assert_eq!(values, [expected_bound], "{bound} in {stats}");
        }
        assert_eq!(stats[TIGHT_BOUNDS].as_bool(), Some(true), "{stats}");
        assert_eq!(
            stats[TIGHT_STATS].as_bool(),
            expected_tight_stats,
            "{stats}"
        );
    }
}
