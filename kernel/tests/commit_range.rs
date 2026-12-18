//! Integration tests exercising `delta_kernel::commit_range` via its public API.

use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::commit_range::{CommitAction, CommitOrdering, CommitRange, DeltaAction};
use delta_kernel::engine::arrow_data::EngineDataArrowExt as _;
use delta_kernel::{Engine, KernelResult, Result, Snapshot, Version};
use test_utils::create_default_engine;
use url::Url;

fn setup_test(rel_path: &str) -> KernelResult<(Url, Arc<dyn Engine>), Box<dyn Error>> {
    let abs = std::fs::canonicalize(PathBuf::from(rel_path))?;
    let url =
        Url::from_directory_path(&abs).map_err(|()| format!("could not build URL from {abs:?}"))?;
    let engine = create_default_engine(&url)?;
    Ok((url, engine))
}

/// Count rows with a non-null entry in each requested action column for a single commit.
/// `actions` must match what was passed to `CommitRange::commits` so the field indices align
/// with the emitted top-level columns.
fn count_action_rows(
    commit: &CommitAction,
    actions: &[DeltaAction],
    engine: &dyn Engine,
) -> KernelResult<Vec<usize>> {
    let mut counts = vec![0usize; actions.len()];
    for batch_res in commit.get_actions(engine)? {
        let rb: RecordBatch = batch_res?.try_into_record_batch()?;
        for (idx, count) in counts.iter_mut().enumerate() {
            let col = rb.column(idx);
            *count += col.len() - col.null_count();
        }
    }
    Ok(counts)
}

#[rstest::rstest]
#[case::ascending_default(None, 0, vec![(0, vec![1, 0]), (1, vec![1, 1])])]
#[case::descending(
    Some(CommitOrdering::DescendingOrder),
    1,
    vec![(1, vec![1, 1]), (0, vec![1, 0])],
)]
fn reads_all_commits_in_requested_order(
    #[case] ordering: Option<CommitOrdering>,
    #[case] snapshot_version: Version,
    #[case] expected_per_commit: Vec<(Version, Vec<usize>)>,
) -> KernelResult<(), Box<dyn Error>> {
    let (url, engine) = setup_test("./tests/data/table-with-dv-small")?;

    let anchor_snapshot = Snapshot::builder_for(url.as_str())
        .at_version(snapshot_version)
        .build(engine.as_ref())?;

    let mut builder = CommitRange::builder_for(url.as_str(), 0).with_end_version(1);
    if let Some(order) = ordering {
        builder = builder.with_ordering(order);
    }
    let range = builder.build(engine.as_ref())?;

    assert_eq!(range.start_version(), 0);
    assert_eq!(range.end_version(), 1);

    let actions = [DeltaAction::Add, DeltaAction::Remove];
    let commits = range
        .commits(engine.clone(), Some(anchor_snapshot), &actions)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(commits.len(), expected_per_commit.len(), "commit count");

    for (commit, (expected_version, expected_counts)) in
        commits.into_iter().zip(expected_per_commit)
    {
        let version = commit.version();
        assert_eq!(version, expected_version, "version order");
        let counts = count_action_rows(&commit, &actions, engine.as_ref())?;
        assert_eq!(counts, expected_counts, "v={version} action counts");
    }

    Ok(())
}

// === CommitAction::protocol / CommitAction::metadata ===

const CARRIED_PROTOCOL: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;

fn carried_metadata_line(retention: Option<&str>) -> String {
    let configuration = match retention {
        Some(value) => format!(r#"{{"delta.logRetentionDuration":"{value}"}}"#),
        None => "{}".to_string(),
    };
    format!(
        r#"{{"metaData":{{"id":"carried","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{{\"name\":\"value\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{{}}}}]}}","partitionColumns":[],"configuration":{configuration},"createdTime":1}}}}"#
    )
}

/// A table whose log is: v0 protocol + metadata; v1 a commit with neither; v2 a metadata that
/// lowers the log retention; v3 a metadata that restores v0's.
fn write_carried_table(dir: &std::path::Path) -> std::io::Result<()> {
    let log = dir.join("_delta_log");
    std::fs::create_dir_all(&log)?;
    let commit_info = |v: u64| {
        format!(
            r#"{{"commitInfo":{{"timestamp":{},"operation":"WRITE"}}}}"#,
            1000 + v
        )
    };
    let write = |v: u64, lines: Vec<String>| {
        std::fs::write(log.join(format!("{v:020}.json")), lines.join("\n") + "\n")
    };
    write(
        0,
        vec![
            commit_info(0),
            CARRIED_PROTOCOL.to_string(),
            carried_metadata_line(None),
        ],
    )?;
    write(1, vec![commit_info(1)])?;
    write(
        2,
        vec![
            commit_info(2),
            carried_metadata_line(Some("interval 2 hours")),
        ],
    )?;
    write(3, vec![commit_info(3), carried_metadata_line(None)])?;
    Ok(())
}

/// An unseeded ascending range carries a protocol or metadata only from the first commit of the
/// range that holds one, so a connector can tell that a commit changed the table's metadata, and
/// that a later commit reverted it, without reading any action itself.
#[test]
fn unseeded_range_exposes_carried_protocol_and_metadata() -> KernelResult<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    write_carried_table(dir.path())?;
    let url = Url::from_directory_path(dir.path()).map_err(|()| "url")?;
    let engine = create_default_engine(&url)?;
    let planned = Snapshot::builder_for(url.as_str())
        .at_version(0)
        .build(engine.as_ref())?;
    let planned_metadata = planned.metadata().clone();

    let range = CommitRange::builder_for(url.as_str(), 1)
        .with_end_version(3)
        .build(engine.as_ref())?;
    let actions = [DeltaAction::Metadata, DeltaAction::Protocol];
    let commits = range
        .commits(engine.clone(), None, &actions)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        commits
            .iter()
            .map(CommitAction::version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    // v1 holds neither action, and no earlier commit of the range does.
    assert!(commits[0].protocol().is_none());
    assert!(commits[0].metadata().is_none());
    // v2 changes the metadata: it is carried, and differs from the planned snapshot's.
    assert!(commits[1].protocol().is_none());
    assert!(commits[1].metadata().is_some());
    assert_ne!(commits[1].metadata(), Some(&planned_metadata));
    // v3 restores it: the end state equals the planned one, the intermediate state did not.
    assert_eq!(commits[2].metadata(), Some(&planned_metadata));
    Ok(())
}

/// A seeded range carries the seed snapshot's protocol and metadata until a commit replaces them.
#[test]
fn seeded_range_carries_the_seed_snapshot_state() -> KernelResult<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    write_carried_table(dir.path())?;
    let url = Url::from_directory_path(dir.path()).map_err(|()| "url")?;
    let engine = create_default_engine(&url)?;
    let seed = Snapshot::builder_for(url.as_str())
        .at_version(1)
        .build(engine.as_ref())?;
    let seed_protocol = seed.protocol().clone();
    let seed_metadata = seed.metadata().clone();

    let range = CommitRange::builder_for(url.as_str(), 1)
        .with_end_version(2)
        .build(engine.as_ref())?;
    let commits = range
        .commits(engine.clone(), Some(seed), &[DeltaAction::Metadata])?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(commits[0].protocol(), Some(&seed_protocol));
    assert_eq!(commits[0].metadata(), Some(&seed_metadata));
    assert_eq!(commits[1].protocol(), Some(&seed_protocol));
    assert_ne!(commits[1].metadata(), Some(&seed_metadata));
    Ok(())
}
