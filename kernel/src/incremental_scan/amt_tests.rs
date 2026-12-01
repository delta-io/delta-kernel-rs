//! AMT (adaptiveMetadata) tests for [`IncrementalScanBuilder`].

use std::collections::HashSet;
use std::iter;

use rstest::rstest;
use url::Url;

use crate::engine::sync::SyncEngine;
use crate::log_replay::FileActionKey;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    TestCommit, protocol_and_metadata_lines, table_with_commits,
};
use crate::unit_test_utils::{parse_json_batch, test_schema_flat_with_column_mapping};
use crate::{Engine as _, Result, Snapshot, SnapshotRef, Version};

/// The live adds of an incremental scan from `base_version` to `target`, or `None` on fallback.
fn incremental_live_adds(
    engine: &SyncEngine,
    target: SnapshotRef,
    base_version: Version,
) -> Result<Option<HashSet<FileActionKey>>> {
    let stream = target
        .incremental_scan_builder(base_version)
        .read_commits_across_checkpoints()
        .build(engine)?;
    Ok(stream.map(|stream| stream.into_summary().unwrap().live_adds))
}

fn file_keys(paths: &[&str]) -> HashSet<FileActionKey> {
    paths
        .iter()
        .map(|path| FileActionKey::new(*path, None))
        .collect()
}

/// Writes a checkpoint at `version` holding only the table's protocol and metaData. Kernel
/// refuses to write a classic checkpoint on an adaptiveMetadata table, so it is written by hand.
fn write_pm_checkpoint(engine: &SyncEngine, table_root: &Url, version: Version) {
    let rows = protocol_and_metadata_lines(test_schema_flat_with_column_mapping(), &[]);
    let data = parse_json_batch(rows.lines().collect::<Vec<_>>().into());
    let location = table_root
        .join(&format!("_delta_log/{version:020}.checkpoint.parquet"))
        .unwrap();
    engine
        .parquet_handler()
        .write_parquet_file(location, Box::new(iter::once(Ok(data))))
        .unwrap();
}

// A checkpoint drops the commits at or before it from the target's log segment, so the scan lists
// them from `_delta_log/`. Without a checkpoint, the segment covers every range.
#[rstest]
#[case::content_root_at_base(
    vec![TestCommit::add("a.parquet").manifest_commit(1), TestCommit::add("b.parquet")],
    None,
    2,
    1,
    Some(&["b.parquet"][..])
)]
#[case::content_root_at_target(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(2)],
    None,
    2,
    1,
    None
)]
#[case::lagging_content_root_at_base(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(1)],
    None,
    2,
    1,
    Some(&["b.parquet"][..])
)]
#[case::manifest_commit_after_time_travel_target(
    vec![TestCommit::add("a.parquet"), TestCommit::add("b.parquet").manifest_commit(2)],
    None,
    1,
    0,
    Some(&["a.parquet"][..])
)]
#[case::content_root_in_listed_commits(
    vec![
        TestCommit::add("a.parquet"),
        TestCommit::add("b.parquet").manifest_commit(2),
        TestCommit::add("c.parquet"),
    ],
    Some(2),
    3,
    1,
    None
)]
#[case::content_root_at_base_across_checkpoint(
    vec![
        TestCommit::add("a.parquet"),
        TestCommit::add("b.parquet").manifest_commit(1),
        TestCommit::add("c.parquet"),
    ],
    Some(2),
    3,
    1,
    Some(&["b.parquet", "c.parquet"][..])
)]
fn falls_back_iff_content_root_in_range(
    #[case] commits: Vec<TestCommit>,
    #[case] checkpoint_version: Option<Version>,
    #[case] target_version: Version,
    #[case] base_version: Version,
    #[case] expected_live_adds: Option<&[&str]>,
) {
    let (engine, table_root) = table_with_commits(&commits);
    if let Some(version) = checkpoint_version {
        write_pm_checkpoint(&engine, &table_root, version);
    }
    let target = Snapshot::builder_for(table_root)
        .at_version(target_version)
        .build(&engine)
        .unwrap();
    assert_eq!(target.log_segment().checkpoint_version, checkpoint_version);

    let live_adds = incremental_live_adds(&engine, target, base_version).unwrap();

    assert_eq!(live_adds, expected_live_adds.map(file_keys));
}
