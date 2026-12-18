//! AMT (adaptiveMetadata) tests for [`IncrementalScanBuilder`].

use std::collections::HashSet;
use std::iter;
use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use crate::actions::visitors::AddVisitor;
use crate::actions::{
    ADD_NAME, LOG_ADD_SCHEMA, METADATA_NAME, PROTOCOL_NAME, get_all_actions_schema,
};
use crate::arrow::array::StringArray;
use crate::content_tree::test_utils::added_data_entry;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::log_replay::FileActionKey;
use crate::table_features::TableFeature;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    TestCommit, adaptive_metadata_protocol_and_metadata, commit_files, commit_root_manifest,
    setup_adaptive_metadata_table, table_with_commits, write_ict_commit,
};
#[cfg(feature = "declarative-plans")]
use crate::unit_test_utils::assert_result_error_with_message;
use crate::unit_test_utils::{MockProtocolBuilder, cached_scan_metadata};
use crate::{Engine, EngineData, Result, RowVisitor, Snapshot, SnapshotRef, Version};

/// The live adds of an incremental scan from `base_version` to `target`, or `None` on fallback.
fn incremental_live_adds(
    engine: &SyncEngine,
    target: SnapshotRef,
    base_version: Version,
) -> Result<Option<HashSet<FileActionKey>>> {
    let stream = target
        .incremental_scan_builder(base_version)
        .build(engine)?;
    Ok(stream.map(|stream| stream.into_summary().unwrap().live_adds))
}

fn file_keys(paths: &[&str]) -> HashSet<FileActionKey> {
    paths
        .iter()
        .map(|path| FileActionKey::new(*path, None))
        .collect()
}

#[rstest]
#[case::content_root_at_base(
    vec![TestCommit::add("a.parquet").manifest_commit(1), TestCommit::add("b.parquet")],
    2,
    1,
    Some(&["b.parquet"][..])
)]
#[case::content_root_at_target(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(2)],
    2,
    1,
    None
)]
#[case::lagging_content_root_at_base(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(1)],
    2,
    1,
    Some(&["b.parquet"][..])
)]
#[case::manifest_commit_after_time_travel_target(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(2)],
    1,
    0,
    Some(&["a.parquet"][..])
)]
fn falls_back_iff_content_root_in_range(
    #[case] commits: Vec<TestCommit>,
    #[case] target_version: Version,
    #[case] base_version: Version,
    #[case] expected_live_adds: Option<&[&str]>,
) {
    let (engine, table_root) = table_with_commits(&commits);
    let target = Snapshot::builder_for(table_root)
        .at_version(target_version)
        .build(&engine)
        .unwrap();

    let live_adds = incremental_live_adds(&engine, target, base_version).unwrap();

    assert_eq!(live_adds, expected_live_adds.map(file_keys));
}

fn add_file(path: &str, row_id: i64, version: i64) -> Value {
    json!({"add": {
        "path": path,
        "partitionValues": {},
        "size": 1,
        "modificationTime": 1,
        "dataChange": true,
        "baseRowId": row_id,
        "defaultRowCommitVersion": version,
        "stats": "{\"numRecords\":1}"
    }})
}

fn table_with_adaptive_metadata_removed() -> (SyncEngine, Url) {
    let (engine, table_root) = setup_adaptive_metadata_table();
    // GIVEN: the v1 manifest tree contains both files, with no inline Add actions.
    let entries = [
        added_data_entry("a.parquet", 1, 1, 0, 1),
        added_data_entry("stable.parquet", 1, 1, 1, 1),
    ];
    assert_eq!(
        commit_root_manifest(&engine, &table_root, "metadata/root.parquet", &entries),
        1
    );

    let commit_path = table_root
        .join("_delta_log/00000000000000000001.json")
        .unwrap();
    let commit = engine.storage_handler().head(&commit_path).unwrap();
    let batches = engine
        .json_handler()
        .read_json_files(&[commit], LOG_ADD_SCHEMA.clone(), None)
        .unwrap();
    let mut visitor = AddVisitor::default();
    for batch in batches {
        visitor.visit_rows_of(batch.unwrap().as_ref()).unwrap();
    }
    assert!(visitor.adds.is_empty());

    // WHEN: v2 removes adaptiveMetadata and writes the RFC-required classic checkpoint.
    let protocol = MockProtocolBuilder::new()
        .with_features([
            TableFeature::ColumnMapping,
            TableFeature::DeletionVectors,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
            TableFeature::InCommitTimestamp,
        ])
        .build();
    let (_, metadata) = adaptive_metadata_protocol_and_metadata();
    let protocol_line = json!({"protocol": protocol}).to_string();
    write_ict_commit(&engine, &table_root, 2, None, &protocol_line);

    let checkpoint_rows = vec![
        protocol_line,
        json!({"metaData": metadata}).to_string(),
        add_file("a.parquet", 0, 1).to_string(),
        add_file("stable.parquet", 1, 1).to_string(),
    ];
    let checkpoint_schema = get_all_actions_schema()
        .project(&[PROTOCOL_NAME, METADATA_NAME, ADD_NAME])
        .unwrap();
    let checkpoint =
        parse_json_impl(&StringArray::from(checkpoint_rows), checkpoint_schema).unwrap();
    let checkpoint_data = Box::new(ArrowEngineData::new(checkpoint)) as Box<dyn EngineData>;
    let checkpoint_path = table_root
        .join("_delta_log/00000000000000000002.checkpoint.parquet")
        .unwrap();
    engine
        .parquet_handler()
        .write_parquet_file(checkpoint_path, Box::new(iter::once(Ok(checkpoint_data))))
        .unwrap();

    assert_eq!(
        commit_files(&engine, &table_root, &["b.parquet"], &["a.parquet"]),
        3
    );
    assert_eq!(
        commit_files(&engine, &table_root, &["d.parquet"], &["b.parquet"]),
        4
    );
    (engine, table_root)
}

fn scan_paths_from_hint(
    engine: &SyncEngine,
    target: SnapshotRef,
    base_version: Version,
    cached: Vec<Box<dyn EngineData>>,
) -> HashSet<String> {
    let scan = target.scan_builder().build().unwrap();
    let mut paths = HashSet::new();
    for metadata in scan
        .scan_metadata_from(engine, base_version, cached, None)
        .unwrap()
    {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut HashSet<String>, file| {
                paths.insert(file.path.to_string());
            })
            .unwrap();
    }
    paths
}

#[rstest]
#[case::before_manifest(0, &[], None)]
#[case::before_removal(1, &["a.parquet", "stable.parquet"], None)]
#[case::at_removal(
    2,
    &["a.parquet", "stable.parquet"],
    Some((&["d.parquet"][..], &["a.parquet", "b.parquet"][..]))
)]
#[case::after_removal(
    3,
    &["b.parquet", "stable.parquet"],
    Some((&["d.parquet"][..], &["b.parquet"][..]))
)]
fn incremental_reads_across_adaptive_metadata_removal(
    #[case] base_version: Version,
    #[case] expected_base: &[&str],
    #[case] expected: Option<(&[&str], &[&str])>,
) {
    // GIVEN: v1 stores files only in the tree; v2 removes adaptiveMetadata with its required
    // classic checkpoint, followed by JSON file changes.
    let (engine, table_root) = table_with_adaptive_metadata_removed();
    let target = Snapshot::builder_for(table_root.clone())
        .build(&engine)
        .unwrap();
    assert_eq!(target.version(), 4);
    assert!(
        !target
            .table_configuration()
            .protocol()
            .has_table_feature(&TableFeature::AdaptiveMetadataPreview)
    );
    assert!(target.last_manifest_commit(&engine).unwrap().is_none());
    assert_eq!(
        target
            .log_segment()
            .has_original_commits(Some(base_version), target.version()),
        base_version >= 2,
    );

    // WHEN: incremental scanning starts at `base_version`.
    let stream = Arc::clone(&target)
        .incremental_scan_builder(base_version)
        .build(&engine)
        .unwrap();
    // THEN: ranges crossing the manifest commit fall back; later ranges return their file deltas.
    match expected {
        None => assert!(stream.is_none(), "base {base_version} must fall back"),
        Some((adds, removes)) => {
            let summary = stream.unwrap().into_summary().unwrap();
            assert_eq!(summary.live_adds, file_keys(adds));
            assert_eq!(summary.removes, file_keys(removes));
        }
    }

    let base = Snapshot::builder_for(table_root)
        .at_version(base_version)
        .build(&engine)
        .unwrap();
    assert_eq!(
        base.table_configuration()
            .protocol()
            .has_table_feature(&TableFeature::AdaptiveMetadataPreview),
        base_version < 2,
    );
    // WHEN: the target scan reuses cached metadata produced at the base snapshot.
    let base_paths = scan_paths_from_hint(
        &engine,
        Arc::clone(&base),
        base_version,
        cached_scan_metadata(&engine, Arc::clone(&base)),
    );
    assert_eq!(
        base_paths,
        expected_base.iter().map(|path| path.to_string()).collect()
    );
    let cached = cached_scan_metadata(&engine, base);
    let expected_paths = ["stable.parquet".to_string(), "d.parquet".to_string()]
        .into_iter()
        .collect();
    assert_eq!(
        scan_paths_from_hint(&engine, target.clone(), base_version, cached),
        expected_paths
    );
    if base_version < 2 {
        // THEN: a cold scan returns the same files when the base predates removal.
        assert_eq!(
            scan_paths_from_hint(&engine, target, base_version, vec![]),
            expected_paths
        );
    }
}

#[cfg(feature = "declarative-plans")]
#[test]
fn compact_log_starts_after_removal_checkpoint() {
    let (engine, table_root) = table_with_adaptive_metadata_removed();
    let target = Snapshot::builder_for(table_root).build(&engine).unwrap();
    assert_result_error_with_message(
        target.compact_log(&engine, 1, 4),
        "Log compaction must start after the latest checkpoint",
    );
    let compacted = target.compact_log(&engine, 3, 4).unwrap();
    assert!(compacted.size > 0);
}
