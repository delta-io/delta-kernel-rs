//! Scans of adaptiveMetadata (AMT) tables, whose state at or below the latest `checkpoint` action
//! is read from that action's content tree.

use std::iter;
use std::sync::Arc;

use ::test_utils::get_column;
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::json;
use url::Url;

use super::get_files_for_scan;
use crate::actions::{NUM_RECORDS, STATS_PARSED};
use crate::arrow::array::{Array as _, AsArray as _, Int64Array, StringArray, StructArray};
use crate::arrow::datatypes::Int64Type;
use crate::committer::FileSystemCommitter;
use crate::content_tree::test_utils::{
    added_data_entry, data_manifest_entry, write_manifest, write_manifest_with_stats, x_full_stats,
    x_stats,
};
use crate::content_tree::{ContentTreeNodeEntry, TrackingInfo, TrackingStatus};
use crate::engine::arrow_data::{EngineDataArrowExt as _, extract_record_batch};
use crate::engine::sync::SyncEngine;
use crate::expressions::{Predicate as Pred, Scalar, col, column_name, lit};
use crate::scan::{PhysicalPredicate, ScanMetadata, StatsOptions, StructStats};
use crate::schema::{SchemaRef, StructType, schema_ref};
use crate::table_features::ColumnMappingMode;
use crate::transaction::{BASE_ADD_FILES_SCHEMA, UpdateTableOperation};
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    checkpoint_action_with_root, commit_file_changes, commit_files, commit_root_manifest,
    commit_root_manifest_file, create_adaptive_metadata_table, protocol_and_metadata_lines,
    setup_adaptive_metadata_table, write_commit_after_manifest_commit,
    write_manifest_commit_keeping_pm,
};
use crate::unit_test_utils::{
    assert_result_error_with_message, parse_json_batch, string_array_to_engine_data,
    test_schema_flat_with_column_mapping,
};
use crate::{Engine, EngineData, FileMeta, Result, Snapshot, Version};

const TABLE_ROOT: &str = "memory:///";
const ALL_RECORD_COUNTS: [(&str, Option<u64>); 4] = [
    ("commit.parquet", Some(1)),
    ("empty.parquet", Some(0)),
    ("leaf.parquet", Some(7)),
    ("root.parquet", Some(5)),
];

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

#[rstest]
fn scan_returns_default_json_record_counts_without_structured_stats(
    #[values(false, true)] with_predicate: bool,
) {
    // GIVEN: files in the root, a leaf, and a commit after the checkpoint action.
    let (engine, _) = setup_adaptive_metadata_table();
    let version = write_record_count_fixture(&engine, (0, 10));

    // WHEN: scanning with default stats options, with or without a predicate.
    let metadata = scan_metadata_for(&engine, version, with_predicate, StatsOptions::default());

    // THEN: every file has a JSON record count and no structured stats.
    assert_eq!(
        json_record_counts(&metadata),
        expected_record_counts(&ALL_RECORD_COUNTS)
    );
    assert_eq!(struct_record_counts(&metadata), None);
}

#[rstest]
fn scan_returns_all_json_and_structured_record_counts(#[values(false, true)] with_predicate: bool) {
    // GIVEN: files in the root, a leaf, and a commit after the checkpoint action.
    let (engine, _) = setup_adaptive_metadata_table();
    let version = write_record_count_fixture(&engine, (0, 10));

    // WHEN: scanning with all stats enabled, with or without a predicate.
    let metadata = scan_metadata_for(&engine, version, with_predicate, StatsOptions::all());

    // THEN: every file has the same record count in both stats formats.
    assert_eq!(
        json_record_counts(&metadata),
        expected_record_counts(&ALL_RECORD_COUNTS)
    );
    assert_eq!(
        struct_record_counts(&metadata).unwrap(),
        expected_record_counts(&ALL_RECORD_COUNTS)
    );
}

#[rstest]
fn scan_returns_structured_record_counts_and_commit_json(
    #[values(false, true)] with_predicate: bool,
) {
    // GIVEN: files in the root, a leaf, and a commit after the checkpoint action.
    let (engine, _) = setup_adaptive_metadata_table();
    let version = write_record_count_fixture(&engine, (0, 10));

    // WHEN: scanning with structured stats enabled, with or without a predicate.
    let metadata = scan_metadata_for(&engine, version, with_predicate, StatsOptions::all_struct());

    // THEN: all structured counts and the commit JSON count are present, but tree JSON is absent.
    assert_eq!(
        json_record_counts(&metadata),
        expected_record_counts(&[
            ("commit.parquet", Some(1)),
            ("empty.parquet", None),
            ("leaf.parquet", None),
            ("root.parquet", None),
        ])
    );
    assert_eq!(
        struct_record_counts(&metadata).unwrap(),
        expected_record_counts(&ALL_RECORD_COUNTS)
    );
}

#[rstest]
fn scan_returns_no_stats_when_disabled(#[values(false, true)] with_predicate: bool) {
    // GIVEN: files in the root, a leaf, and a commit after the checkpoint action.
    let (engine, _) = setup_adaptive_metadata_table();
    let version = write_record_count_fixture(&engine, (0, 10));

    // WHEN: scanning with stats disabled, with or without a predicate.
    let metadata = scan_metadata_for(&engine, version, with_predicate, StatsOptions::none());

    // THEN: no file has JSON or structured stats.
    assert_eq!(
        json_record_counts(&metadata),
        expected_record_counts(&[
            ("commit.parquet", None),
            ("empty.parquet", None),
            ("leaf.parquet", None),
            ("root.parquet", None),
        ])
    );
    assert_eq!(struct_record_counts(&metadata), None);
}

#[rstest]
#[case::json_only(StatsOptions::default())]
#[case::all_struct(StatsOptions::all_struct())]
#[case::all(StatsOptions::all())]
fn scan_keeps_tree_files_when_predicate_columns_have_no_stats(#[case] stats: StatsOptions) {
    // GIVEN: `delta.dataSkippingNumIndexedCols=0` disables data skipping stats for every column.
    // Bounds [-10, -2] would prune nonempty files for `id > -1`, hiding tree counts if used.
    let (engine, _) = setup_adaptive_metadata_table();
    snapshot_at(&engine, 0)
        .update_table(UpdateTableOperation::AlterTable, "test", false)
        .with_table_properties_added([("delta.dataSkippingNumIndexedCols", "0")])
        .build(&engine)
        .unwrap()
        .commit(&engine, &FileSystemCommitter)
        .unwrap()
        .unwrap_committed();
    let version = write_record_count_fixture(&engine, (-10, -2));

    // WHEN: scanning with a predicate that excludes the recorded bounds.
    let predicate = Arc::new(Pred::gt(col!("id"), lit(-1i64)));
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(stats.clone())
        .build()
        .unwrap();
    let metadata = scan
        .scan_metadata(&engine)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();

    // THEN: every file remains, with record counts in the requested stats representations.
    let structured = *stats.struct_stats() != StructStats::None;
    let expected_json = if stats.synthesize_json() {
        expected_record_counts(&ALL_RECORD_COUNTS)
    } else {
        expected_record_counts(&[
            ("commit.parquet", Some(1)),
            ("empty.parquet", None),
            ("leaf.parquet", None),
            ("root.parquet", None),
        ])
    };
    assert_eq!(json_record_counts(&metadata), expected_json);
    assert_eq!(
        struct_record_counts(&metadata),
        structured.then(|| expected_record_counts(&ALL_RECORD_COUNTS))
    );
    assert_eq!(
        scan.state_info.physical_stats_read_schema().is_some(),
        structured
    );
    assert!(matches!(
        scan.state_info.physical_predicate,
        PhysicalPredicate::Some(_, _)
    ));
}

fn scan_metadata_for(
    engine: &SyncEngine,
    version: Version,
    with_predicate: bool,
    stats: StatsOptions,
) -> Vec<ScanMetadata> {
    let predicate = with_predicate.then(|| Arc::new(Pred::gt(col!("id"), lit(-1i64))));
    snapshot_at(engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(stats)
        .build()
        .unwrap()
        .scan_metadata(engine)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap()
}

/// Writes a tree with a 5-record root file, an empty file, and a leaf manifest containing a
/// 7-record file, then adds a 1-record commit file after the checkpoint action. Nonempty files
/// have `id` stats bounded by `[min, max]`; the empty file has null column stats.
fn write_record_count_fixture(engine: &SyncEngine, (min, max): (i64, i64)) -> Version {
    let stats_schema = x_full_stats();
    let leaf_path = "metadata/leaf.parquet";
    let leaf = write_manifest_with_stats(
        engine,
        table_root().join(leaf_path).unwrap(),
        &[added_data_entry("leaf.parquet", 1, 7, 5, 0)],
        &stats_schema,
        vec![x_stats(&stats_schema, &[min, max, 7, 0])],
    );
    let mut leaf_entry = data_manifest_entry(leaf_path, leaf.size as i64, TrackingStatus::Added);
    leaf_entry.record_count = 1;
    leaf_entry.manifest_info.as_mut().unwrap().added_rows_count = 7;
    leaf_entry.tracking.first_row_id = Some(5);
    let entries = [
        added_data_entry("root.parquet", 1, 5, 0, 0),
        added_data_entry("empty.parquet", 1, 0, 12, 0),
        leaf_entry,
    ];
    let stats = vec![
        x_stats(&stats_schema, &[min, max, 5, 0]),
        Scalar::Null(stats_schema.clone().into()),
        x_stats(&stats_schema, &[min, max, 7, 0]),
    ];
    let root = write_manifest_with_stats(
        engine,
        table_root().join("metadata/root.parquet").unwrap(),
        &entries,
        &stats_schema,
        stats,
    );
    commit_root_manifest_file(engine, &table_root(), root);
    let adds = adds_with_id_ranges(engine, &[("commit.parquet", min, max)]);
    commit_file_changes(engine, &table_root(), Some(adds), &[])
}

fn expected_record_counts(counts: &[(&str, Option<u64>)]) -> Vec<(String, Option<u64>)> {
    counts
        .iter()
        .map(|(path, count)| (path.to_string(), *count))
        .collect()
}

fn json_record_counts(metadata: &[ScanMetadata]) -> Vec<(String, Option<u64>)> {
    let mut files = Vec::new();
    for batch in metadata {
        files = batch
            .visit_scan_files(files, |files: &mut Vec<_>, file| {
                files.push((file.path, file.stats.map(|stats| stats.num_records)));
            })
            .unwrap();
    }
    files.sort();
    files
}

fn struct_record_counts(metadata: &[ScanMetadata]) -> Option<Vec<(String, Option<u64>)>> {
    let first = extract_record_batch(metadata.first()?.scan_files.data()).unwrap();
    let has_struct_stats = first.column_by_name(STATS_PARSED).is_some();
    let mut files = Vec::new();
    for metadata in metadata {
        let batch = extract_record_batch(metadata.scan_files.data()).unwrap();
        assert_eq!(
            batch.column_by_name(STATS_PARSED).is_some(),
            has_struct_stats
        );
        if !has_struct_stats {
            continue;
        }
        let paths = get_column!(batch, "path", StringArray);
        let stats = get_column!(batch, STATS_PARSED, StructArray);
        let counts = get_column!(stats, NUM_RECORDS, Int64Array);
        let selection = metadata.scan_files.selection_vector();
        for row in 0..batch.num_rows() {
            if !selection.get(row).copied().unwrap_or(true) {
                continue;
            }
            assert!(paths.is_valid(row));
            let count = (stats.is_valid(row) && counts.is_valid(row))
                .then(|| u64::try_from(counts.value(row)).unwrap());
            files.push((paths.value(row).to_string(), count));
        }
    }
    files.sort();
    has_struct_stats.then_some(files)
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
