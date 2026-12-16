use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use delta_kernel::arrow::array::{ArrayRef, Int32Array, StringArray};
use delta_kernel::commit_range::CommitRange;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::path::LogPathFileType;
use delta_kernel::schema::{ArrayType, DataType, StructField, schema_ref};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{Engine, KernelError, Snapshot};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_unity_catalog::{
    UCCommitter, get_required_properties_for_disk, log_tail_from_commits,
    snapshot_builder_from_load_table,
};
use rstest::rstest;
use test_utils::{insert_data_with, read_scan};
use unity_catalog_delta_client_api::{
    Commit, InMemoryUpdateTableClient, TableData, TableIdentifier,
};

// ============================================================================
// Test Setup
// ============================================================================

type TestError = Box<dyn std::error::Error + Send + Sync>;

const TEST_CATALOG: &str = "test_catalog";
const TEST_SCHEMA: &str = "test_schema";
const TEST_TABLE: &str = "test_table";
const TABLE_ID: &str = "64dcd182-b3b4-4ee0-88e0-63c159a4121c";

struct TestSetup {
    update_table_client: Arc<InMemoryUpdateTableClient>,
    engine: DefaultEngine<TokioMultiThreadExecutor>,
    snapshot: Arc<Snapshot>,
    table_uri: url::Url,
    /// Tests must bind this field (not ignore with `..` or `_`) to prevent the temp directory
    /// from being dropped and cleaned up before the test completes.
    _tmp_dir: tempfile::TempDir,
}

/// Copies test data to temp dir and loads snapshot at v2 with in-memory commits client.
async fn setup() -> Result<TestSetup, TestError> {
    let src = PathBuf::from("./tests/data/catalog_managed_0/");
    let tmp_dir = tempfile::tempdir()?;
    copy_dir_recursive(&src, tmp_dir.path())?;

    // v0 published, v1/v2 ratified but unpublished
    let update_table_client = Arc::new(InMemoryUpdateTableClient::new());
    update_table_client.insert_table(
        TABLE_ID,
        TableData {
            max_ratified_version: 2,
            catalog_commits: vec![
                Commit::new(
                    1,
                    1749830871085,
                    "00000000000000000001.4cb9708e-b478-44de-b203-53f9ba9b2876.json",
                    889,
                    1749830870833,
                ),
                Commit::new(
                    2,
                    1749830881799,
                    "00000000000000000002.5b9bba4a-0085-430d-a65e-b0d38c1afbe9.json",
                    891,
                    1749830881779,
                ),
            ],
            ..Default::default()
        },
    );

    let store = Arc::new(LocalFileSystem::new());
    let executor = Arc::new(TokioMultiThreadExecutor::new(
        tokio::runtime::Handle::current(),
    ));
    let engine = delta_kernel_default_engine::DefaultEngineBuilder::new(store)
        .with_task_executor(executor)
        .build();
    let table_uri = url::Url::from_directory_path(tmp_dir.path()).map_err(|_| "invalid path")?;

    let resp = update_table_client.load_table_response(TABLE_ID, table_uri.as_str())?;
    let snapshot = snapshot_builder_from_load_table(&resp)?.build(&engine)?;

    Ok(TestSetup {
        update_table_client,
        engine,
        snapshot,
        table_uri,
        _tmp_dir: tmp_dir,
    })
}

/// Recursively copies a directory tree.
fn copy_dir_recursive(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let dst_path = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir_recursive(&entry.path(), &dst_path)?;
        } else {
            std::fs::copy(entry.path(), &dst_path)?;
        }
    }
    Ok(())
}

fn uc_committer(
    update_table_client: &Arc<InMemoryUpdateTableClient>,
) -> UCCommitter<InMemoryUpdateTableClient> {
    UCCommitter::new(
        update_table_client.clone(),
        TABLE_ID,
        TableIdentifier::new(TEST_CATALOG, TEST_SCHEMA, TEST_TABLE),
    )
}

/// Commits an empty transaction and returns the post-commit snapshot.
fn commit(
    snapshot: &Arc<Snapshot>,
    update_table_client: &Arc<InMemoryUpdateTableClient>,
    engine: &DefaultEngine<TokioMultiThreadExecutor>,
) -> Result<Arc<Snapshot>, TestError> {
    Ok(snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine, Box::new(uc_committer(update_table_client)))?
        .commit(engine)?
        .unwrap_post_commit_snapshot())
}

/// Loads a snapshot via the connector read path: `load_table` response -> snapshot builder.
fn build_snapshot(
    client: &Arc<InMemoryUpdateTableClient>,
    engine: &DefaultEngine<TokioMultiThreadExecutor>,
    table_uri: &url::Url,
) -> Result<Arc<Snapshot>, TestError> {
    let resp = client.load_table_response(TABLE_ID, table_uri.as_str())?;
    Ok(snapshot_builder_from_load_table(&resp)?.build(engine)?)
}

// ============================================================================
// Tests
// ============================================================================

// multi_thread required: UCCommitter uses block_on which panics on single-threaded runtime
#[tokio::test(flavor = "multi_thread")]
async fn test_scan_returns_fixture_rows() -> Result<(), TestError> {
    let TestSetup {
        engine,
        snapshot,
        _tmp_dir,
        ..
    } = setup().await?;
    assert_eq!(snapshot.version(), 2);

    let scan = snapshot.scan_builder().build()?;
    let engine_dyn: Arc<dyn Engine> = Arc::new(engine);
    let batches = read_scan(&scan, engine_dyn)?;

    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 200);

    let schema = batches
        .first()
        .ok_or("expected at least one batch")?
        .schema();
    assert!(schema.column_with_name("part1").is_some());
    assert!(schema.column_with_name("col1").is_some());
    Ok(())
}

/// `published_names[i]` selects whether the catalog names version `i + 1` by its published or
/// staged filename. Every version up to the last published name also gets a published file,
/// matching in-order backfill.
#[rstest]
#[case::published_prefix(&[true, false])]
#[case::published_suffix(&[false, true])]
#[case::all_published(&[true, true])]
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_from_catalog_response_with_published_commits(
    #[case] published_names: &[bool],
    #[values(0, 1)] base_version: u64,
) -> Result<(), TestError> {
    let TestSetup {
        engine,
        table_uri,
        _tmp_dir: tmp_dir,
        ..
    } = setup().await?;
    let engine = Arc::new(engine);
    let log_dir = tmp_dir.path().join("_delta_log");
    // (version, timestamp, uuid, file size, modification time) of the fixture's staged commits.
    let staged = [
        (
            1,
            1749830871085,
            "4cb9708e-b478-44de-b203-53f9ba9b2876",
            889,
            1749830870833,
        ),
        (
            2,
            1749830881799,
            "5b9bba4a-0085-430d-a65e-b0d38c1afbe9",
            891,
            1749830881779,
        ),
    ];
    let last_published_idx = published_names
        .iter()
        .rposition(|published| *published)
        .ok_or("expected a published commit")?;

    let mut catalog_commits = vec![];
    for (i, &(version, ts, uuid, size, mod_ts)) in staged.iter().enumerate() {
        let staged_name = format!("{version:020}.{uuid}.json");
        let published_name = format!("{version:020}.json");
        if i <= last_published_idx {
            std::fs::copy(
                log_dir.join("_staged_commits").join(&staged_name),
                log_dir.join(&published_name),
            )?;
        }
        let file_name = if published_names[i] {
            published_name
        } else {
            staged_name
        };
        catalog_commits.push(Commit::new(version, ts, file_name, size, mod_ts));
    }
    let client = Arc::new(InMemoryUpdateTableClient::new());
    client.insert_table(
        TABLE_ID,
        TableData {
            max_ratified_version: 2,
            catalog_commits,
            ..Default::default()
        },
    );

    let snapshot = build_snapshot(&client, &engine, &table_uri)?;
    assert_eq!(snapshot.version(), 2);
    // Publishing copies only staged commits above this watermark.
    assert_eq!(
        snapshot.log_segment().listed.max_published_version,
        Some(last_published_idx as u64 + 1)
    );
    let scan = snapshot.clone().scan_builder().build()?;
    let rows: usize = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(rows, 200);

    let listing = snapshot
        .clone()
        .incremental_scan_builder(base_version)
        .build(engine.as_ref())?
        .expect("snapshot must cover the incremental scan range")
        .into_listing()?;
    assert_eq!(listing.summary.base_version, base_version);
    assert_eq!(listing.summary.target_version, 2);
    assert!(listing.summary.removes.is_empty());
    let mut added_paths: Vec<_> = listing
        .summary
        .live_adds
        .iter()
        .map(|key| key.path())
        .collect();
    added_paths.sort_unstable();
    let expected_paths = [
        "part1=0/part-00000-13fefaba-8ec2-4762-b17e-aeda657451c5.c000.snappy.parquet",
        "part1=1/part-00000-8afb1c56-2018-4af2-aa4f-4336c1b39efd.c000.snappy.parquet",
    ];
    assert_eq!(added_paths, expected_paths[base_version as usize..]);
    let selected_adds: usize = listing
        .add_files
        .iter()
        .map(|batch| {
            batch
                .selection_vector()
                .iter()
                .filter(|selected| **selected)
                .count()
        })
        .sum();
    assert_eq!(selected_adds, 2 - base_version as usize);

    let resp = client.load_table_response(TABLE_ID, table_uri.as_str())?;
    let range = CommitRange::builder_for(table_uri.as_str(), 0)
        .with_log_tail(log_tail_from_commits(&resp.commits, table_uri.clone())?, 2)
        .build(engine.as_ref())?;
    assert_eq!(range.end_version(), 2);

    // Checkpointing a new commit requires publishing it on top of the mixed log tail.
    commit(&snapshot, &client, &engine)?
        .publish(engine.as_ref(), &uc_committer(&client))?
        .checkpoint(engine.as_ref(), None)?;
    let snapshot = Snapshot::builder_for(table_uri)
        .with_max_catalog_version(3)
        .build(engine.as_ref())?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(3));
    Ok(())
}

#[rstest]
#[case::two_published([true, true])]
#[case::published_and_staged([true, false])]
#[case::two_staged([false, false])]
#[tokio::test(flavor = "multi_thread")]
async fn test_catalog_response_rejects_duplicate_commit_versions(
    #[case] published_names: [bool; 2],
) -> Result<(), TestError> {
    let TestSetup {
        update_table_client,
        engine,
        table_uri,
        _tmp_dir,
        ..
    } = setup().await?;
    let mut resp = update_table_client.load_table_response(TABLE_ID, table_uri.as_str())?;
    let uuids = [
        "4cb9708e-b478-44de-b203-53f9ba9b2876",
        "5b9bba4a-0085-430d-a65e-b0d38c1afbe9",
    ];
    resp.commits = published_names
        .into_iter()
        .zip(uuids)
        .map(|(published, uuid)| {
            let filename = if published {
                "00000000000000000001.json".to_string()
            } else {
                format!("00000000000000000001.{uuid}.json")
            };
            Commit::new(1, 1749830871085, filename, 889, 1749830870833)
        })
        .collect();
    resp.latest_table_version = Some(1);

    let snapshot_error = snapshot_builder_from_load_table(&resp)?
        .build(&engine)
        .unwrap_err();
    assert!(matches!(
        snapshot_error,
        delta_kernel::Error::Kernel(KernelError::LogTailVersionsNotContiguous {
            first_version: 1,
            second_version: 1,
        })
    ));

    let range_error = CommitRange::builder_for(table_uri.as_str(), 0)
        .with_log_tail(log_tail_from_commits(&resp.commits, table_uri)?, 1)
        .build(&engine)
        .unwrap_err();
    assert!(matches!(
        range_error,
        KernelError::LogTailVersionsNotContiguous {
            first_version: 1,
            second_version: 1,
        }
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_insert_without_publish_hits_limit() -> Result<(), TestError> {
    let TestSetup {
        update_table_client,
        engine,
        mut snapshot,
        _tmp_dir,
        ..
    } = setup().await?;

    // Start with 2 unpublished (v1, v2). Insert up to MAX, then the next should fail.
    let max = TableData::MAX_UNPUBLISHED_COMMITS as u64;
    for _ in 3..=max {
        snapshot = commit(&snapshot, &update_table_client, &engine)?;
    }
    assert_eq!(snapshot.version(), max);

    // Next insert should fail with MaxUnpublishedCommitsExceeded
    let committer = Box::new(uc_committer(&update_table_client));
    let err = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(&engine, committer)?
        .commit(&engine)
        .unwrap_err();
    assert!(
        matches!(err, delta_kernel::Error::Kernel(delta_kernel::KernelError::Generic(msg)) if msg.contains("Max unpublished commits"))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_checkpoint_after_publish() -> Result<(), TestError> {
    let TestSetup {
        update_table_client,
        engine,
        snapshot,
        table_uri,
        _tmp_dir,
    } = setup().await?;

    commit(&snapshot, &update_table_client, &engine)?
        .publish(&engine, &uc_committer(&update_table_client))?
        .checkpoint(&engine, None)?;

    // Load a fresh snapshot and verify checkpoint was written
    let snapshot = Snapshot::builder_for(table_uri)
        .with_max_catalog_version(3)
        .build(&engine)?;
    assert_eq!(snapshot.log_segment().checkpoint_version, Some(3));

    Ok(())
}

/// The catalog names staged commits 1 and 2 even after published files exist for those versions.
/// Verify actual reads after staged-file deletion, both with and without new commits to publish.
#[rstest]
#[case::commit_2_needs_publishing(1)]
#[case::all_commits_already_published(2)]
#[tokio::test(flavor = "multi_thread")]
async fn test_published_snapshot_reads_after_staged_files_are_deleted(
    #[case] published_through: u64,
) -> Result<(), TestError> {
    // GIVEN: catalog-supplied staged paths for 1 and 2, and published files through 1 or 2.
    let TestSetup {
        update_table_client,
        engine,
        snapshot,
        table_uri,
        _tmp_dir: tmp_dir,
    } = setup().await?;
    let engine = Arc::new(engine);
    let log_dir = tmp_dir.path().join("_delta_log");
    for file in &snapshot.log_segment().listed.ascending_commit_files {
        if file.file_type == LogPathFileType::StagedCommit && file.version <= published_through {
            std::fs::copy(
                file.location.location.to_file_path().unwrap(),
                log_dir.join(format!("{:020}.json", file.version)),
            )?;
        }
    }

    // The catalog still names the staged files, even where listing establishes publication.
    let source = build_snapshot(&update_table_client, &engine, &table_uri)?;
    assert_eq!(
        source.log_segment().listed.max_published_version,
        Some(published_through)
    );
    assert_eq!(
        source
            .log_segment()
            .listed
            .latest_commit_file
            .as_ref()
            .unwrap()
            .file_type,
        LogPathFileType::StagedCommit
    );

    // WHEN: publish and remove staged files. If all commits are already published, remove them
    // first to verify that publish() does not need to read the staged files.
    let staged_dir = log_dir.join("_staged_commits");
    if published_through == source.version() {
        std::fs::remove_dir_all(&staged_dir)?;
    }
    let published = source.publish(engine.as_ref(), &uc_committer(&update_table_client))?;
    if staged_dir.exists() {
        std::fs::remove_dir_all(&staged_dir)?;
    }

    // THEN: every retained commit reference carries its published file's storage metadata.
    let listed = &published.log_segment().listed;
    let storage = engine.storage_handler();
    for file in listed
        .ascending_commit_files
        .iter()
        .chain(listed.latest_commit_file.iter())
    {
        assert_eq!(file.file_type, LogPathFileType::Commit);
        assert_eq!(
            file.location,
            storage.head(&file.location.location)?,
            "commit {}",
            file.version
        );
    }

    let latest = published
        .log_segment()
        .listed
        .latest_commit_file
        .as_ref()
        .unwrap();
    let ict = 1749830881799;

    // With no CRC at version 2, get_timestamp() must read commitInfo from the published file.
    assert_ne!(latest.location.last_modified, ict);
    assert!(published.crc_at_version().is_none());
    assert_eq!(published.reader().get_timestamp(engine.as_ref())?, ict);

    let scan = published.clone().scan_builder().build()?;
    let rows: usize = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?
        .iter()
        .map(|batch| batch.num_rows())
        .sum();
    assert_eq!(rows, 200);
    let (_, checkpointed) = published.checkpoint(engine.as_ref(), None)?;
    assert_eq!(checkpointed.log_segment().checkpoint_version, Some(2));
    assert_eq!(checkpointed.reader().get_timestamp(engine.as_ref())?, ict);
    Ok(())
}

/// A checkpoint at version 2 supplies the table state, but timestamp reads still need commit 2.
/// `publish()` must replace its staged path even though `ascending_commit_files` is empty.
#[tokio::test(flavor = "multi_thread")]
async fn test_published_snapshot_reads_timestamp_at_checkpoint_version() -> Result<(), TestError> {
    // GIVEN: checkpoint 2 and a catalog response that still names staged commit 2.
    let TestSetup {
        update_table_client,
        engine,
        snapshot,
        table_uri,
        _tmp_dir: tmp_dir,
    } = setup().await?;
    snapshot
        .publish(&engine, &uc_committer(&update_table_client))?
        .checkpoint(&engine, None)?;

    let source = build_snapshot(&update_table_client, &engine, &table_uri)?;
    let source_segment = source.log_segment();
    assert!(source_segment.listed.ascending_commit_files.is_empty());
    assert_eq!(source_segment.checkpoint_version, Some(2));
    assert_eq!(source_segment.listed.max_published_version, Some(2));
    assert_eq!(
        source_segment
            .listed
            .latest_commit_file
            .as_ref()
            .unwrap()
            .file_type,
        LogPathFileType::StagedCommit
    );

    // WHEN: delete staged files and request a snapshot with published commit paths.
    std::fs::remove_dir_all(tmp_dir.path().join("_delta_log/_staged_commits"))?;

    let published = source.publish(&engine, &uc_committer(&update_table_client))?;

    // THEN: read commit 2's in-commit timestamp from its published file, without a cached CRC.
    assert!(published.crc_at_version().is_none());
    assert_eq!(published.reader().get_timestamp(&engine)?, 1749830881799);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_publish_retries_after_partial_copy_failure() -> Result<(), TestError> {
    // GIVEN: commits 1 and 2 need publishing, but commit 2's staged file is temporarily missing.
    let TestSetup {
        update_table_client,
        engine,
        snapshot,
        _tmp_dir: tmp_dir,
        ..
    } = setup().await?;
    let engine = Arc::new(engine);
    let staged_latest = snapshot
        .log_segment()
        .listed
        .latest_commit_file
        .as_ref()
        .unwrap()
        .location
        .location
        .to_file_path()
        .unwrap();
    let saved_latest = tmp_dir.path().join("saved-latest.json");
    std::fs::rename(&staged_latest, &saved_latest)?;

    // WHEN: publishing copies commit 1 and then fails to read commit 2.
    let error = snapshot
        .publish(engine.as_ref(), &uc_committer(&update_table_client))
        .unwrap_err();
    assert!(matches!(
        error,
        delta_kernel::Error::Kernel(KernelError::FileNotFound(_))
    ));

    // THEN: commit 1's published file exists, but commit 2's does not.
    let log_dir = tmp_dir.path().join("_delta_log");
    assert!(log_dir.join("00000000000000000001.json").is_file());
    assert!(!log_dir.join("00000000000000000002.json").exists());

    // WHEN: restore staged commit 2 and retry from the original snapshot.
    std::fs::rename(saved_latest, staged_latest)?;
    let published = snapshot.publish(engine.as_ref(), &uc_committer(&update_table_client))?;

    // THEN: accept commit 1's existing published file, publish commit 2, and read after cleanup.
    std::fs::remove_dir_all(log_dir.join("_staged_commits"))?;
    let scan = published.scan_builder().build()?;
    let rows: usize = read_scan(&scan, engine as Arc<dyn Engine>)?
        .iter()
        .map(|batch| batch.num_rows())
        .sum();
    assert_eq!(rows, 200);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cannot_checkpoint_unpublished_snapshot() -> Result<(), TestError> {
    let TestSetup {
        update_table_client,
        engine,
        snapshot,
        _tmp_dir,
        ..
    } = setup().await?;

    let snapshot = commit(&snapshot, &update_table_client, &engine)?;
    let err = snapshot.checkpoint(&engine, None).unwrap_err();
    assert!(matches!(
        err,
        delta_kernel::Error::Kernel(delta_kernel::KernelError::UnpublishedVersion(1))
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_append_scan_back_and_incremental_read() -> Result<(), TestError> {
    let tmp = tempfile::tempdir()?;
    let table_uri = url::Url::from_directory_path(tmp.path()).map_err(|_| "invalid path")?;

    let store = Arc::new(LocalFileSystem::new());
    let executor = Arc::new(TokioMultiThreadExecutor::new(
        tokio::runtime::Handle::current(),
    ));
    let engine = Arc::new(
        delta_kernel_default_engine::DefaultEngineBuilder::new(store)
            .with_task_executor(executor)
            .build(),
    );

    let client = Arc::new(InMemoryUpdateTableClient::new());

    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "val": STRING,
    };

    // v0 create: writes 000.json directly to storage, does not call the catalog.
    create_table(table_uri.as_str(), schema, "delta-kernel-uc-test", true)
        .with_table_properties(get_required_properties_for_disk(TABLE_ID))
        .build(engine.as_ref(), Box::new(uc_committer(&client)))?
        .commit(engine.as_ref())?
        .unwrap_committed();
    client.create_table(TABLE_ID)?;

    let snap_v0 = build_snapshot(&client, &engine, &table_uri)?;
    assert_eq!(snap_v0.version(), 0);
    let scan = snap_v0.clone().scan_builder().build()?;
    let v0_rows: usize = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(v0_rows, 0);

    // v1 append: 3 rows.
    let id_col: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let val_col: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    insert_data_with(
        snap_v0,
        &engine,
        vec![id_col, val_col],
        Box::new(uc_committer(&client)),
        "WRITE",
        true,
        false,
    )
    .await?
    .unwrap_committed();

    let snap_v1 = build_snapshot(&client, &engine, &table_uri)?;
    assert_eq!(snap_v1.version(), 1);
    let scan = snap_v1.clone().scan_builder().build()?;
    let v1_batches = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?;
    let v1_rows: usize = v1_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(v1_rows, 3);
    let mut ids: Vec<i32> = v1_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("id")
                .expect("id column")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id is int32");
            col.values().to_vec()
        })
        .collect();
    // Scan row order is not guaranteed, so sort before comparing.
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3]);

    // Append 2 rows. A scan at v2 should see 5 rows.
    let id_col: ArrayRef = Arc::new(Int32Array::from(vec![4, 5]));
    let val_col: ArrayRef = Arc::new(StringArray::from(vec!["d", "e"]));
    insert_data_with(
        snap_v1,
        &engine,
        vec![id_col, val_col],
        Box::new(uc_committer(&client)),
        "WRITE",
        true,
        false,
    )
    .await?
    .unwrap_committed();

    let snap_v2 = build_snapshot(&client, &engine, &table_uri)?;
    assert_eq!(snap_v2.version(), 2);
    let scan = snap_v2.clone().scan_builder().build()?;
    let v2_rows: usize = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(v2_rows, 5);

    // Publish, then confirm reads still return all rows.
    let published = snap_v2.publish(engine.as_ref(), &uc_committer(&client))?;
    let scan = published.scan_builder().build()?;
    let pub_rows: usize = read_scan(&scan, engine.clone() as Arc<dyn Engine>)?
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(pub_rows, 5);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_alter_table_updates_catalog_schema_and_properties() -> Result<(), TestError> {
    // GIVEN: the catalog-managed fixture at v2, then an ALTER TABLE at v3 that adds two app
    // properties.
    let TestSetup {
        update_table_client: client,
        engine,
        snapshot,
        table_uri,
        _tmp_dir,
    } = setup().await?;
    let snapshot = snapshot
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .with_table_properties_added([("app.owner", "alice"), ("app.drop", "x")])
        .build(&engine, Box::new(uc_committer(&client)))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();

    // WHEN: an ALTER TABLE at v4 adds a column, changes `app.owner`, and removes `app.drop`.
    let snapshot = snapshot
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .add_column(StructField::nullable("col2", DataType::STRING))
        .add_column(StructField::nullable(
            "tags",
            ArrayType::new(DataType::INTEGER, true),
        ))
        .with_table_properties_added([("app.owner", "bob")])
        .with_table_properties_removed(["app.drop"])
        .build(&engine, Box::new(uc_committer(&client)))?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();

    // THEN: the catalog stores the new schema and properties, and a catalog read sees them.
    assert_eq!(snapshot.version(), 4);
    let table = client.table_data(TABLE_ID)?;
    // UC stores the columns with kebab-case keys for nested types.
    let columns = table.columns.ok_or("catalog has no columns")?;
    let names: Vec<_> = columns["fields"]
        .as_array()
        .ok_or("fields is not an array")?
        .iter()
        .map(|field| field["name"].clone())
        .collect();
    assert_eq!(names, ["part1", "col1", "col2", "tags"]);
    assert_eq!(columns["fields"][3]["type"]["element-type"], "integer");
    assert!(columns["fields"][3]["type"].get("elementType").is_none());
    assert_eq!(
        table.properties,
        HashMap::from([("app.owner".to_string(), "bob".to_string())])
    );
    assert_eq!(table.protocol, None);
    let reloaded = build_snapshot(&client, &engine, &table_uri)?;
    assert_eq!(reloaded.version(), 4);
    assert_eq!(reloaded.schema(), snapshot.schema());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_write_with_app_domain_metadata_sends_no_domain_update() -> Result<(), TestError> {
    // GIVEN: a catalog-managed table with the domainMetadata feature.
    let tmp = tempfile::tempdir()?;
    let table_uri = url::Url::from_directory_path(tmp.path()).map_err(|_| "invalid path")?;
    let engine =
        delta_kernel_default_engine::DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                tokio::runtime::Handle::current(),
            )))
            .build();
    let client = Arc::new(InMemoryUpdateTableClient::new());
    let mut properties = get_required_properties_for_disk(TABLE_ID);
    properties.insert(
        "delta.feature.domainMetadata".to_string(),
        "supported".to_string(),
    );
    create_table(
        table_uri.as_str(),
        schema_ref! { nullable "id": INTEGER },
        "delta-kernel-uc-test",
        true,
    )
    .with_table_properties(properties)
    .build(&engine, Box::new(uc_committer(&client)))?
    .commit(&engine)?
    .unwrap_committed();
    client.create_table(TABLE_ID)?;
    let snapshot = build_snapshot(&client, &engine, &table_uri)?;

    // WHEN: a write sets an application domain, which UC does not store.
    snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata("app.checkpoint", "{}")
        .build(&engine, Box::new(uc_committer(&client)))?
        .commit(&engine)?
        .unwrap_committed();

    // THEN: the catalog ratifies the commit and its table state does not change.
    let table = client.table_data(TABLE_ID)?;
    assert_eq!(table.max_ratified_version, 1);
    assert!(table.domain_metadata.is_empty());
    assert_eq!(table.columns, None);
    assert!(table.properties.is_empty());
    assert_eq!(table.protocol, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_append_to_row_tracking_table_updates_catalog_high_water_mark() -> Result<(), TestError>
{
    // GIVEN: a catalog-managed table with row tracking.
    let tmp = tempfile::tempdir()?;
    let table_uri = url::Url::from_directory_path(tmp.path()).map_err(|_| "invalid path")?;
    let engine = Arc::new(
        delta_kernel_default_engine::DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                tokio::runtime::Handle::current(),
            )))
            .build(),
    );
    let client = Arc::new(InMemoryUpdateTableClient::new());
    let mut properties = get_required_properties_for_disk(TABLE_ID);
    properties.insert("delta.enableRowTracking".to_string(), "true".to_string());
    create_table(
        table_uri.as_str(),
        schema_ref! { nullable "id": INTEGER, nullable "val": STRING },
        "delta-kernel-uc-test",
        true,
    )
    .with_table_properties(properties)
    .build(engine.as_ref(), Box::new(uc_committer(&client)))?
    .commit(engine.as_ref())?
    .unwrap_committed();
    client.create_table(TABLE_ID)?;
    let snapshot = build_snapshot(&client, &engine, &table_uri)?;

    // WHEN: a write appends three rows, which moves the row ID high water mark.
    insert_data_with(
        snapshot,
        &engine,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ],
        Box::new(uc_committer(&client)),
        "WRITE",
        true,
        false,
    )
    .await?
    .unwrap_committed();

    // THEN: the same commit stores the new high water mark in the catalog.
    let table = client.table_data(TABLE_ID)?;
    assert_eq!(table.max_ratified_version, 1);
    assert_eq!(
        table.domain_metadata,
        HashMap::from([(
            "delta.rowTracking".to_string(),
            serde_json::json!({"rowIdHighWaterMark": 2}),
        )])
    );
    Ok(())
}
