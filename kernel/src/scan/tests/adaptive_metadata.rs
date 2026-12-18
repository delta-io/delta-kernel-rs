//! Scans of adaptiveMetadata (AMT) tables, whose state at or below the latest `checkpoint` action
//! is read from that action's content tree.

use std::iter;
use std::sync::Arc;

use itertools::Itertools as _;
use rstest::rstest;
use serde_json::json;
use url::Url;

use super::get_files_for_scan;
use crate::arrow::array::{Array as _, AsArray as _, StringArray};
use crate::arrow::datatypes::Int64Type;
use crate::content_tree::test_utils::{
    added_data_entry, data_manifest_entry, write_manifest, write_manifest_with_stats, x_full_stats,
    x_stats,
};
use crate::content_tree::{ContentTreeNodeEntry, TrackingInfo, TrackingStatus};
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::expressions::{Predicate as Pred, Scalar, col, column_name, lit};
use crate::scan::{ScanMetadata, StatsOptions};
use crate::schema::{SchemaRef, StructType, schema_ref};
use crate::table_features::ColumnMappingMode;
use crate::transaction::BASE_ADD_FILES_SCHEMA;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    checkpoint_action_with_root, commit_file_changes, commit_files, commit_root_manifest,
    commit_root_manifest_file, create_adaptive_metadata_table, protocol_and_metadata_lines,
    setup_adaptive_metadata_table, write_commit_after_manifest_commit, write_ict_commit,
    write_manifest_commit_keeping_pm,
};
use crate::unit_test_utils::{
    assert_result_error_with_message, parse_json_batch, string_array_to_engine_data,
    test_schema_flat_with_column_mapping,
};
use crate::{Engine, EngineData, FileMeta, Result, Snapshot, Version};

const TABLE_ROOT: &str = "memory:///";

fn table_root() -> Url {
    Url::parse(TABLE_ROOT).unwrap()
}

fn deleted_entry(path: &str) -> ContentTreeNodeEntry {
    let mut entry = added_data_entry(path, 1, 1, 0, 0);
    entry.tracking.status = TrackingStatus::Deleted;
    entry
}

/// A table whose log is:
/// - v0: protocol and metadata;
/// - v1: an add of `stale.parquet`, which no tree lists;
/// - v2: a checkpoint action whose tree lists `a`, `b`, and a deleted `gone`;
/// - v3: an add of `g` and a remove of `a`;
/// - v4: a checkpoint action whose tree lists `b`, `g`, and `h`.
fn two_checkpoint_table() -> SyncEngine {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_files(&engine, &table_root(), &["stale.parquet"], &[]);
    let tree1 = [
        added_data_entry("a.parquet", 1, 1, 0, 0),
        deleted_entry("gone.parquet"),
        added_data_entry("b.parquet", 1, 1, 1, 0),
    ];
    commit_root_manifest(&engine, &table_root(), "metadata/root-2.parquet", &tree1);
    commit_files(&engine, &table_root(), &["g.parquet"], &["a.parquet"]);

    // A root commit refuses commits pending since the last checkpoint action, so the second
    // checkpoint action, which folds in v3, is written directly.
    let tree2 = [
        added_data_entry("b.parquet", 1, 1, 1, 0),
        added_data_entry("g.parquet", 1, 1, 2, 2),
        added_data_entry("h.parquet", 1, 1, 3, 3),
    ];
    let root_path = "metadata/root-4.parquet";
    let root = write_manifest(&engine, table_root().join(root_path).unwrap(), &tree2);
    let checkpoint = checkpoint_action_with_root(root_path, root.size as i64, 4).unwrap();
    write_manifest_commit_keeping_pm(&engine, &table_root(), 4, checkpoint).unwrap();
    engine
}

fn snapshot_at(engine: &SyncEngine, version: Version) -> Arc<Snapshot> {
    Snapshot::builder_for(TABLE_ROOT)
        .at_version(version)
        .build(engine)
        .unwrap()
}

fn scan_paths(engine: &SyncEngine, snapshot: Arc<Snapshot>) -> Vec<String> {
    let scan = snapshot.scan_builder().build().unwrap();
    get_files_for_scan(scan, engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect()
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

#[rstest]
#[case::at_first_checkpoint(2, &["a.parquet", "b.parquet"])]
#[case::commits_after_first_checkpoint(3, &["b.parquet", "g.parquet"])]
#[case::at_second_checkpoint(4, &["b.parquet", "g.parquet", "h.parquet"])]
fn scan_reads_latest_tree_then_later_commits(#[case] version: Version, #[case] expected: &[&str]) {
    let engine = two_checkpoint_table();
    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, version)),
        strings(expected)
    );
}

#[test]
fn scan_reads_leaf_manifests() {
    let (engine, _) = setup_adaptive_metadata_table();
    let leaf_path = "metadata/leaf.parquet";
    let leaf = write_manifest(
        &engine,
        table_root().join(leaf_path).unwrap(),
        &[
            added_data_entry("l1.parquet", 1, 1, 0, 0),
            added_data_entry("l2.parquet", 1, 1, 1, 0),
        ],
    );
    let mut leaf_entry = data_manifest_entry(leaf_path, leaf.size as i64, TrackingStatus::Added);
    leaf_entry.tracking = TrackingInfo {
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: Some(10),
        ..leaf_entry.tracking
    };
    let root = [added_data_entry("r.parquet", 1, 1, 0, 1), leaf_entry];
    let version = commit_root_manifest(&engine, &table_root(), "metadata/root.parquet", &root);

    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, version)),
        strings(&["l1.parquet", "l2.parquet", "r.parquet"])
    );
}

#[test]
fn scan_of_partitioned_table_with_checkpoint_action_is_unsupported() {
    let engine = SyncEngine::in_memory();
    create_adaptive_metadata_table(&engine, &table_root(), &["id"]);
    let version = commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root.parquet",
        &[added_data_entry("a.parquet", 1, 1, 0, 0)],
    );
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(
        scan.scan_metadata(&engine).map(|_| ()),
        r#"partition columns: ["id"]"#,
    );
}

#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_scan_rejects_checkpoint_action() {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let version = commit_root_manifest(
        &engine,
        &table_root,
        "metadata/root.parquet",
        &[added_data_entry("a.parquet", 1, 1, 0, 0)],
    );
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(
        scan.declarative_metadata_scan_plan(&engine),
        &format!(
            "declarative_metadata_scan_plan does not yet read the adaptiveMetadata checkpoint action at version {version}"
        ),
    );
}

#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_scan_without_checkpoint_action_does_not_require_checkpoint_info_support() {
    // Given: an adaptive-metadata snapshot without a checkpoint action or usable CRC.
    let (engine, table_root) = setup_adaptive_metadata_table();
    let version = commit_files(&engine, &table_root, &["a.parquet"], &[]);
    let loaded = snapshot_at(&engine, version);
    // Force commit replay even when the writer provided an allFiles CRC.
    let snapshot = Arc::new(
        Snapshot::new(
            loaded.log_segment().clone(),
            loaded.table_configuration().clone(),
        )
        .unwrap(),
    );
    assert!(snapshot.base_crc().is_none());
    assert!(
        snapshot
            .latest_checkpoint_action(&engine)
            .unwrap()
            .is_none()
    );
    let scan = snapshot.clone().scan_builder().build().unwrap();
    assert_result_error_with_message(
        snapshot.reader().get_checkpoint_info(&engine),
        "Checkpoint info does not support adaptive metadata",
    );

    // When: declarative scan planning resolves checkpoint state internally.
    let plan = scan.declarative_metadata_scan_plan(&engine).unwrap();

    // Then: planning succeeds while the complete-metadata getter remains unsupported.
    assert!(plan.is_some());
    assert_result_error_with_message(
        snapshot.reader().get_checkpoint_info(&engine),
        "Checkpoint info does not support adaptive metadata",
    );
}

#[rstest]
#[case::default_root(false, StatsOptions::default(), false, true, false)]
#[case::default_leaf(true, StatsOptions::default(), false, true, false)]
#[case::predicate(true, StatsOptions::default(), true, true, false)]
#[case::all(true, StatsOptions::all(), true, true, true)]
#[case::selected(true, StatsOptions::struct_columns(vec![column_name!("id")]), false, false, true)]
#[case::struct_only(true, StatsOptions::all_struct(), false, false, true)]
#[case::none(true, StatsOptions::none(), true, false, false)]
fn scan_tree_stats_follow_options(
    #[case] in_leaf: bool,
    #[case] options: StatsOptions,
    #[case] predicate: bool,
    #[case] json_expected: bool,
    #[case] struct_expected: bool,
) {
    // GIVEN: a root or leaf entry with seven records and id stats over [1, 9].
    let (engine, _) = setup_adaptive_metadata_table();
    let entry = added_data_entry("data.parquet", 10, 7, 0, 0);
    let stats = vec![x_stats(&x_full_stats(), &[1, 9, 7, 0])];
    let root = if in_leaf {
        let leaf_path = "metadata/leaf.parquet";
        let leaf = write_manifest_with_stats(
            &engine,
            table_root().join(leaf_path).unwrap(),
            &[entry],
            &x_full_stats(),
            stats,
        );
        let parent = data_manifest_entry(leaf_path, leaf.size as i64, TrackingStatus::Added);
        write_manifest(
            &engine,
            table_root().join("metadata/root.parquet").unwrap(),
            &[parent],
        )
    } else {
        write_manifest_with_stats(
            &engine,
            table_root().join("metadata/root.parquet").unwrap(),
            &[entry],
            &x_full_stats(),
            stats,
        )
    };
    let version = commit_root_manifest_file(&engine, &table_root(), root);

    // WHEN: scanning with optional stats and a predicate on a different column.
    let snapshot = snapshot_at(&engine, version);
    let selected = matches!(
        options.struct_stats(),
        crate::scan::StructStats::Columns { .. }
    );
    let mut builder = snapshot.scan_builder();
    if options != StatsOptions::default() {
        builder = builder.with_stats(options);
    }
    if predicate {
        builder = builder.with_predicate(Arc::new(Pred::eq(col!("name"), lit("x"))));
    }
    let scan = builder.build().unwrap();
    let metadata = scan.scan_metadata(&engine).unwrap();

    // THEN: each live file has the requested representations and complete available JSON stats.
    let mut count = 0;
    for metadata in metadata {
        let batch = metadata
            .unwrap()
            .scan_files
            .apply_selection_vector()
            .unwrap()
            .try_into_record_batch()
            .unwrap();
        let stats = batch.column_by_name("stats").unwrap().as_string::<i32>();
        assert_eq!(
            batch.column_by_name("stats_parsed").is_some(),
            struct_expected
        );
        for row in 0..batch.num_rows() {
            count += 1;
            if struct_expected {
                let parsed = batch.column_by_name("stats_parsed").unwrap().as_struct();
                let records = parsed
                    .column_by_name("numRecords")
                    .unwrap()
                    .as_primitive::<Int64Type>();
                assert_eq!(records.value(row), 7);
                let min = parsed.column_by_name("minValues").unwrap().as_struct();
                if selected {
                    assert!(min.column_by_name("phys_name").is_none());
                }
                assert_eq!(
                    min.column_by_name("phys_id")
                        .unwrap()
                        .as_primitive::<Int64Type>()
                        .value(row),
                    1
                );
            }
            assert_eq!(!stats.is_null(row), json_expected);
            if json_expected {
                let json: serde_json::Value = serde_json::from_str(stats.value(row)).unwrap();
                assert_eq!(json["numRecords"], 7);
                assert_eq!(json["minValues"]["phys_id"], 1);
                assert_eq!(json["maxValues"]["phys_id"], 9);
                assert_eq!(json["nullCount"]["phys_id"], 0);
            }
        }
    }
    assert_eq!(count, 1);
}

#[test]
fn scan_tree_without_column_stats_still_returns_num_records() {
    let (engine, _) = setup_adaptive_metadata_table();
    let entries = [added_data_entry("data.parquet", 10, 7, 0, 0)];
    let version = commit_root_manifest(&engine, &table_root(), "metadata/root.parquet", &entries);
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    let files = scan
        .scan_metadata(&engine)
        .unwrap()
        .fold(Vec::new(), |files, batch| {
            batch
                .unwrap()
                .visit_scan_files(files, |files, file| files.push(file))
                .unwrap()
        });
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].stats.as_ref().unwrap().num_records, 7);
}

#[rstest]
#[case::full_scan(false)]
#[case::predicate_on_new_column(true)]
fn scan_tree_json_uses_checkpoint_schema_after_new_column(
    #[case] predicate: bool,
    #[values(false, true)] in_leaf: bool,
) {
    // GIVEN: a tree written before a new column was added to the table.
    let (engine, _) = setup_adaptive_metadata_table();
    let entries = [added_data_entry("data.parquet", 10, 7, 0, 0)];
    let path = if in_leaf {
        "metadata/leaf.parquet"
    } else {
        "metadata/root.parquet"
    };
    let manifest = write_manifest_with_stats(
        &engine,
        table_root().join(path).unwrap(),
        &entries,
        &x_full_stats(),
        vec![x_stats(&x_full_stats(), &[1, 9, 7, 0])],
    );
    let root = if in_leaf {
        let entry = data_manifest_entry(path, manifest.size as i64, TrackingStatus::Added);
        write_manifest(
            &engine,
            table_root().join("metadata/root.parquet").unwrap(),
            &[entry],
        )
    } else {
        manifest
    };
    let version = commit_root_manifest_file(&engine, &table_root(), root);
    let schema = test_schema_flat_with_column_mapping();
    let new_field = crate::schema::StructField::nullable("new_col", crate::schema::DataType::LONG)
        .with_metadata([
            (
                "delta.columnMapping.id",
                crate::schema::MetadataValue::Number(3),
            ),
            (
                "delta.columnMapping.physicalName",
                crate::schema::MetadataValue::String("phys_new".into()),
            ),
        ]);
    let schema = Arc::new(StructType::new_unchecked(
        schema.fields().cloned().chain([new_field]),
    ));
    let lines = protocol_and_metadata_lines(schema, &[]);
    let data = parse_json_batch(lines.lines().collect::<Vec<_>>().into());
    write_commit_after_manifest_commit(&engine, &table_root(), version + 1, version, data).unwrap();

    // WHEN: requesting JSON stats from the newer snapshot.
    let snapshot = snapshot_at(&engine, version + 1);
    let mut builder = snapshot.scan_builder();
    if predicate {
        builder = builder.with_predicate(Arc::new(Pred::eq(col!("new_col"), lit(5i64))));
    }
    let scan = builder.build().unwrap();
    let mut files = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        let batch = metadata
            .unwrap()
            .scan_files
            .apply_selection_vector()
            .unwrap()
            .try_into_record_batch()
            .unwrap();
        let stats = batch.column_by_name("stats").unwrap().as_string::<i32>();
        files.extend(
            stats
                .iter()
                .flatten()
                .map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap()),
        );
    }
    // THEN: checkpoint columns retain their stats and the later column does not break the read.
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["numRecords"], 7);
    assert_eq!(files[0]["minValues"]["phys_id"], 1);
}

#[rstest]
fn scan_tree_json_includes_stats_outside_the_indexed_set(#[values(false, true)] predicate: bool) {
    // GIVEN: file stats for id, even though the table indexes no columns.
    let engine = SyncEngine::in_memory();
    let lines = protocol_and_metadata_lines(test_schema_flat_with_column_mapping(), &[]);
    let mut actions: Vec<serde_json::Value> = lines
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    actions[1]["metaData"]["configuration"]["delta.dataSkippingNumIndexedCols"] = json!("0");
    let lines = actions.iter().map(serde_json::Value::to_string).join("\n");
    write_ict_commit(&engine, &table_root(), 0, None, &lines);
    let entries = [added_data_entry("data.parquet", 10, 7, 0, 0)];
    let root = write_manifest_with_stats(
        &engine,
        table_root().join("metadata/root.parquet").unwrap(),
        &entries,
        &x_full_stats(),
        vec![x_stats(&x_full_stats(), &[1, 9, 7, 0])],
    );
    let version = commit_root_manifest_file(&engine, &table_root(), root);

    // WHEN: reading default JSON stats, optionally with a predicate on an unindexed column.
    let snapshot = snapshot_at(&engine, version);
    let mut builder = snapshot.scan_builder();
    if predicate {
        builder = builder.with_predicate(Arc::new(Pred::eq(col!("id"), lit(5i64))));
    }
    let scan = builder.build().unwrap();
    assert!(scan.state_info.physical_stats_read_schema().is_none());
    let mut values = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        let batch = metadata
            .unwrap()
            .scan_files
            .apply_selection_vector()
            .unwrap()
            .try_into_record_batch()
            .unwrap();
        let stats = batch.column_by_name("stats").unwrap().as_string::<i32>();
        values.extend(
            stats
                .iter()
                .flatten()
                .map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap()),
        );
    }
    // THEN: available column stats are preserved despite the indexing configuration.
    assert_eq!(values.len(), 1);
    assert_eq!(values[0]["numRecords"], 7);
    assert_eq!(values[0]["minValues"]["phys_id"], 1);
    assert_eq!(values[0]["maxValues"]["phys_id"], 9);
    assert_eq!(values[0]["nullCount"]["phys_id"], 0);
}

#[test]
fn scan_json_stats_cover_tree_and_later_commit_files() {
    let (engine, _) = setup_adaptive_metadata_table();
    let entries = [added_data_entry("tree.parquet", 10, 7, 0, 0)];
    commit_root_manifest(&engine, &table_root(), "metadata/root.parquet", &entries);
    let version = commit_files(&engine, &table_root(), &["commit.parquet"], &[]);
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    let mut files = scan
        .scan_metadata(&engine)
        .unwrap()
        .fold(Vec::new(), |files, batch| {
            batch
                .unwrap()
                .visit_scan_files(files, |files, file| files.push(file))
                .unwrap()
        })
        .into_iter()
        .map(|file| (file.path, file.stats.unwrap().num_records))
        .collect::<Vec<_>>();
    files.sort();
    assert_eq!(
        files,
        vec![("commit.parquet".into(), 1), ("tree.parquet".into(), 7)]
    );
}

#[test]
fn scan_with_missing_root_manifest_names_it() {
    let (engine, _) = setup_adaptive_metadata_table();
    let file = FileMeta {
        location: table_root().join("metadata/root.parquet").unwrap(),
        last_modified: 0,
        size: 1,
    };
    let version = commit_root_manifest_file(&engine, &table_root(), file);
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(get_files_for_scan(scan, &engine), "metadata/root.parquet");
}

/// Add-file write metadata for each `(path, min, max)`, with stats bounding the `id` column
/// (physical name `phys_id`) to `[min, max]`.
fn adds_with_id_ranges(engine: &SyncEngine, files: &[(&str, i64, i64)]) -> Box<dyn EngineData> {
    let schema = schema_ref! {
        ..(BASE_ADD_FILES_SCHEMA.fields().filter(|f| f.name() != "stats")),
        nullable "stats": {
            nullable "numRecords": LONG,
            nullable "nullCount": { nullable "phys_id": LONG },
            nullable "minValues": { nullable "phys_id": LONG },
            nullable "maxValues": { nullable "phys_id": LONG },
            nullable "tightBounds": BOOLEAN,
        },
    };
    let lines: StringArray = files
        .iter()
        .map(|(path, min, max)| {
            json!({
                "path": path,
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "stats": {
                    "numRecords": 1,
                    "nullCount": { "phys_id": 0 },
                    "minValues": { "phys_id": min },
                    "maxValues": { "phys_id": max },
                    "tightBounds": true,
                },
            })
            .to_string()
        })
        .collect::<Vec<_>>()
        .into();
    engine
        .json_handler()
        .parse_json(string_array_to_engine_data(lines), schema)
        .unwrap()
}

#[test]
fn data_skipping_prunes_commit_files_but_keeps_tree_files_without_stats() {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root.parquet",
        &[added_data_entry("tree.parquet", 1, 1, 0, 0)],
    );
    let adds = adds_with_id_ranges(
        &engine,
        &[("low.parquet", 1, 5), ("high.parquet", 200, 300)],
    );
    let version = commit_file_changes(&engine, &table_root(), Some(adds), &[]);

    let predicate = Arc::new(Pred::gt(col!("id"), lit(100i64)));
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let paths: Vec<_> = get_files_for_scan(scan, &engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect();
    assert_eq!(paths, strings(&["high.parquet", "tree.parquet"]));
}

/// Tree files are pruned by their `content_stats`, which are matched to the table's columns by
/// field ID, so a schema change after the checkpoint action still prunes them. Content stats
/// record no collation bounds, so requesting them changes nothing.
#[rstest]
#[case::checkpoint_schema(false, StatsOptions::json_only())]
#[case::schema_changed_after_checkpoint(true, StatsOptions::json_only())]
#[case::collation_stats_requested(
    false,
    StatsOptions::json_only().with_collation_stats("test.ASCII_CI.1", [column_name!("name")])
)]
fn data_skipping_prunes_tree_files_by_content_stats(
    #[case] change_schema: bool,
    #[case] stats_options: StatsOptions,
) {
    let (engine, _) = setup_adaptive_metadata_table();
    let entries = [
        added_data_entry("low.parquet", 1, 1, 0, 0),
        added_data_entry("high.parquet", 1, 1, 1, 0),
    ];
    // `id` (field ID 1) is in `[1, 9]` in `low` and `[200, 300]` in `high`, never null.
    let stats = vec![
        x_stats(&x_full_stats(), &[1, 9, 1, 0]),
        x_stats(&x_full_stats(), &[200, 300, 1, 0]),
    ];
    let location = table_root().join("metadata/root.parquet").unwrap();
    let root = write_manifest_with_stats(&engine, location, &entries, &x_full_stats(), stats);
    let mut version = commit_root_manifest_file(&engine, &table_root(), root);
    if change_schema {
        // Drops `name`, keeping `id` and its field ID.
        let id = test_schema_flat_with_column_mapping()
            .field("id")
            .unwrap()
            .clone();
        let lines = protocol_and_metadata_lines(Arc::new(StructType::new_unchecked([id])), &[]);
        let data = parse_json_batch(lines.lines().collect::<Vec<_>>().into());
        write_commit_after_manifest_commit(&engine, &table_root(), version + 1, version, data)
            .unwrap();
        version += 1;
    }

    let predicate = Arc::new(Pred::gt(col!("id"), lit(100i64)));
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(stats_options)
        .build()
        .unwrap();
    let paths: Vec<_> = get_files_for_scan(scan, &engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect();
    assert_eq!(paths, strings(&["high.parquet"]));
}

/// What scanning the table of `data_skipping_skips_leaf_manifests_by_root_content_stats` yields.
#[derive(Debug)]
enum LeafScan {
    /// The missing leaf is skipped, and the scan returns these paths.
    Paths(&'static [&'static str]),
    /// The missing leaf is read, which fails the scan.
    ReadsMissingLeaf,
}

/// Leaf manifests are skipped by their root entries' `content_stats`. The leaf ruled out by the
/// predicate does not exist, so reading it fails the scan: without a predicate, no leaf is skipped.
#[rstest]
#[case::predicate(
    Some(Pred::gt(col!("id"), lit(100i64))),
    LeafScan::Paths(&["high.parquet"])
)]
#[case::no_predicate(None, LeafScan::ReadsMissingLeaf)]
fn data_skipping_skips_leaf_manifests_by_root_content_stats(
    #[case] predicate: Option<Pred>,
    #[case] expected: LeafScan,
) {
    let (engine, _) = setup_adaptive_metadata_table();
    let mut low = data_manifest_entry("metadata/missing.parquet", 1, TrackingStatus::Added);
    low.tracking.first_row_id = Some(0);
    let high_path = "metadata/high.parquet";
    let high_leaf = write_manifest(
        &engine,
        table_root().join(high_path).unwrap(),
        &[added_data_entry("high.parquet", 1, 1, 0, 0)],
    );
    let mut high = data_manifest_entry(high_path, high_leaf.size as i64, TrackingStatus::Added);
    high.tracking.first_row_id = Some(10);
    // `id` (field ID 1) is in `[1, 9]` under `low` and `[200, 300]` under `high`, never null.
    let stats = vec![
        x_stats(&x_full_stats(), &[1, 9, 1, 0]),
        x_stats(&x_full_stats(), &[200, 300, 1, 0]),
    ];
    let location = table_root().join("metadata/root.parquet").unwrap();
    let root = write_manifest_with_stats(&engine, location, &[low, high], &x_full_stats(), stats);
    let version = commit_root_manifest_file(&engine, &table_root(), root);

    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate.map(Arc::new))
        .build()
        .unwrap();
    let paths: Result<Vec<String>> =
        get_files_for_scan(scan, &engine).map(|paths| paths.into_iter().sorted().collect());
    match expected {
        LeafScan::Paths(expected) => assert_eq!(paths.unwrap(), strings(expected)),
        LeafScan::ReadsMissingLeaf => assert!(
            paths.is_err(),
            "reading the missing leaf should fail: {paths:?}"
        ),
    }
}

/// The scan metadata of `snapshot`, with selection vectors applied, as cached by a caller of
/// `scan_metadata_from`.
fn cached_scan_metadata(engine: &SyncEngine, snapshot: Arc<Snapshot>) -> Vec<Box<dyn EngineData>> {
    let scan = snapshot.scan_builder().build().unwrap();
    scan.scan_metadata(engine)
        .unwrap()
        .map(|metadata| {
            let ScanMetadata { scan_files, .. } = metadata.unwrap();
            scan_files.apply_selection_vector().unwrap()
        })
        .collect()
}

#[rstest]
// From before the checkpoint action, the cached rows (here deliberately empty) are discarded and
// the table is fully rescanned: advancing commit by commit would miss `b`.
#[case::before_checkpoint_action(1, true, &["b.parquet", "g.parquet"])]
#[case::at_checkpoint_action(2, false, &["b.parquet", "g.parquet"])]
fn scan_metadata_from_hint_before_checkpoint_action_rescans(
    #[case] existing_version: Version,
    #[case] empty_cache: bool,
    #[case] expected: &[&str],
) {
    let engine = two_checkpoint_table();
    let existing_data = if empty_cache {
        vec![]
    } else {
        cached_scan_metadata(&engine, snapshot_at(&engine, existing_version))
    };
    let scan = snapshot_at(&engine, 3).scan_builder().build().unwrap();
    let mut paths = vec![];
    for metadata in scan
        .scan_metadata_from(&engine, existing_version, existing_data, None)
        .unwrap()
    {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut Vec<String>, file| {
                paths.push(file.path.to_string())
            })
            .unwrap();
    }
    paths.sort();
    assert_eq!(paths, strings(expected));
}

/// Tree locations are decoded paths, so a data file literally named `c%20d.parquet` is found only
/// if `add.path` encodes its `%`: `Scan::execute` joins each scan file's path onto the table root.
#[test]
fn scan_execute_reads_files_whose_locations_need_encoding() {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let physical_schema: SchemaRef = Arc::new(
        test_schema_flat_with_column_mapping()
            .make_physical(ColumnMappingMode::Id)
            .unwrap(),
    );
    let files = [
        ("a b.parquet", 1, "first"),
        ("dir/c%20d.parquet", 2, "second"),
    ];
    let entries: Vec<_> = files
        .iter()
        .enumerate()
        .map(|(row_id, (location, id, name))| {
            let data = engine
                .evaluation_handler()
                .create_many(
                    physical_schema.clone(),
                    vec![vec![Scalar::from(*id as i64), Scalar::from(*name)]],
                )
                .unwrap();
            // Escape each segment independently of the code under test.
            let mut url = table_root.clone();
            url.path_segments_mut()
                .unwrap()
                .pop_if_empty()
                .extend(location.split('/'));
            let size = engine
                .parquet_handler()
                .write_parquet_file(url, Box::new(iter::once(Ok(data))))
                .unwrap();
            added_data_entry(location, size as i64, 1, row_id as i64, 0)
        })
        .collect();
    let version = commit_root_manifest(&engine, &table_root, "metadata/root.parquet", &entries);

    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    let rows: Vec<(i64, String)> = scan
        .execute(Arc::new(engine))
        .unwrap()
        .flat_map(|data| {
            let batch = data.unwrap().try_into_record_batch().unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>();
            let names = batch.column_by_name("name").unwrap().as_string::<i32>();
            ids.values()
                .iter()
                .zip(names.iter().flatten())
                .map(|(id, name)| (*id, name.to_string()))
                .collect::<Vec<_>>()
        })
        .sorted()
        .collect();

    assert_eq!(
        rows,
        vec![(1, "first".to_string()), (2, "second".to_string())]
    );
}
