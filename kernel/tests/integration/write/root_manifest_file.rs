//! Integration tests for `Transaction::with_root_manifest_file`.
#![cfg(feature = "adaptive-metadata-in-dev")]

use std::collections::HashMap;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{DataType, StructField, schema_ref};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use delta_kernel::transaction::{Transaction, UpdateTableOperation, UpdateTableTransactionBuilder};
use delta_kernel::{Engine, FileMeta, KernelError, Result};
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{
    assert_result_error_with_message, begin_transaction_with, create_table,
    create_table_with_column_mapping_mode, engine_store_setup, next_in_commit_timestamp,
    read_actions_from_commit,
};
use url::Url;

const READER_FEATURES: &[&str] = &[
    "columnMapping",
    "deletionVectors",
    "adaptiveMetadata-preview",
];
const WRITER_FEATURES: &[&str] = &[
    "columnMapping",
    "deletionVectors",
    "rowTracking",
    "domainMetadata",
    "inCommitTimestamp",
    "adaptiveMetadata-preview",
];

/// Creates a file-backed table supporting `adaptiveMetadata-preview` (and its dependencies) at
/// version 0, and loads a snapshot at that version. The returned [`TempDir`] must be kept alive
/// for the table's lifetime.
async fn setup_adaptive_metadata_table(
    table_name: &str,
) -> std::result::Result<(impl Engine + use<>, TempDir, Url, SnapshotRef), Box<dyn std::error::Error>>
{
    let temp_dir = tempfile::tempdir()?;
    let dir_url = Url::from_directory_path(temp_dir.path()).expect("valid directory url");
    let (store, engine, table_url) = engine_store_setup(table_name, Some(&dir_url));
    let schema = schema_ref! { nullable "id": INTEGER };

    create_table_with_column_mapping_mode(
        store,
        table_url.clone(),
        schema,
        &[],
        true,
        READER_FEATURES.to_vec(),
        WRITER_FEATURES.to_vec(),
        "id",
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    Ok((engine, temp_dir, table_url, snapshot))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_with_root_manifest_file_produces_a_self_contained_checkpoint_action()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("root_manifest_file_checkpoint").await?;

    let file = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    let txn = begin_transaction_with(
        snapshot.clone(),
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?
    .with_root_manifest_file(file.clone(), next_in_commit_timestamp(&snapshot, &engine))?;
    let snapshot = txn.commit(&engine)?.unwrap_post_commit_snapshot();
    let ict = snapshot
        .reader()
        .get_in_commit_timestamp(&engine)?
        .expect("adaptiveMetadata tables record an In-Commit Timestamp");

    let checkpoint_actions = read_actions_from_commit(&table_url, 1, "checkpoint")?;
    assert_eq!(checkpoint_actions.len(), 1);
    let entries = checkpoint_actions[0]
        .as_array()
        .expect("checkpoint is an array");

    let content_root = entries
        .iter()
        .find_map(|e| e.get("contentRoot"))
        .expect("contentRoot entry");
    assert_eq!(content_root["path"], json!(file.location.to_string()));
    assert_eq!(content_root["sizeInBytes"], json!(1024));
    assert_eq!(content_root["commitTimestamp"], json!(ict));

    let protocol = entries
        .iter()
        .find_map(|e| e.get("protocol"))
        .expect("protocol entry");
    assert_eq!(protocol["minReaderVersion"], json!(3));
    assert_eq!(protocol["minWriterVersion"], json!(7));
    assert_eq!(protocol["readerFeatures"], json!(READER_FEATURES));
    assert_eq!(protocol["writerFeatures"], json!(WRITER_FEATURES));

    let metadata = entries
        .iter()
        .find_map(|e| e.get("metaData"))
        .expect("metaData entry");
    let schema: serde_json::Value =
        serde_json::from_str(metadata["schemaString"].as_str().unwrap())?;
    let fields = schema["fields"].as_array().expect("schema fields");
    assert!(
        fields
            .iter()
            .any(|f| f["name"] == json!("id") && f["type"] == json!("integer"))
    );

    Ok(())
}

#[rstest]
// Far enough ahead that kernel would not pick the same value on its own.
#[case::later_than_previous(1_000_000, true)]
#[case::equal_to_previous(0, false)]
#[case::before_previous(-1, false)]
#[tokio::test(flavor = "multi_thread")]
async fn root_manifest_commit_uses_the_provided_commit_timestamp(
    #[case] offset_from_previous: i64,
    #[case] accepted: bool,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an adaptiveMetadata table and a timestamp relative to its In-Commit Timestamp.
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("root_manifest_commit_timestamp").await?;
    let previous_ict = snapshot
        .reader()
        .get_in_commit_timestamp(&engine)?
        .expect("adaptiveMetadata tables record an In-Commit Timestamp");
    let commit_timestamp = previous_ict + offset_from_previous;

    // WHEN: a root manifest commit provides that timestamp.
    let result =
        commit_root_manifest_with_timestamp(&engine, &table_url, snapshot, commit_timestamp);

    // THEN: a later timestamp becomes both the In-Commit Timestamp and the content root's
    // `commitTimestamp`; any other fails the commit.
    if !accepted {
        assert_result_error_with_message(result, "is not later than the previous");
        let latest = Snapshot::builder_for(table_url).build(&engine)?;
        assert_eq!(latest.version(), 0);
        return Ok(());
    }
    let snapshot = result?;
    assert_eq!(
        snapshot.reader().get_in_commit_timestamp(&engine)?,
        Some(commit_timestamp)
    );
    let commit_info = commit_info_at(&table_url, 1)?;
    assert_eq!(commit_info["inCommitTimestamp"], json!(commit_timestamp));
    // `commitInfo.timestamp` stays on kernel's clock.
    assert_ne!(commit_info["timestamp"], json!(commit_timestamp));
    let checkpoint_actions = read_actions_from_commit(&table_url, 1, "checkpoint")?;
    let content_root = checkpoint_actions[0]
        .as_array()
        .expect("checkpoint is an array")
        .iter()
        .find_map(|e| e.get("contentRoot"))
        .expect("contentRoot entry");
    assert_eq!(content_root["commitTimestamp"], json!(commit_timestamp));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_after_the_largest_in_commit_timestamp_fails()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a root manifest commit whose In-Commit Timestamp is the largest possible value.
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("largest_in_commit_timestamp").await?;
    let snapshot = commit_root_manifest_with_timestamp(&engine, &table_url, snapshot, i64::MAX)?;

    // WHEN: an ordinary commit follows it.
    let result = begin_with_data_change(snapshot, &engine, true)?.commit(&engine);

    // THEN: the commit fails because no later In-Commit Timestamp exists.
    assert_result_error_with_message(
        result,
        "cannot pick an In-Commit Timestamp later than the previous In-Commit Timestamp",
    );
    Ok(())
}

/// Commits a root manifest on top of `snapshot` with `in_commit_timestamp` and returns the
/// post-commit snapshot.
fn commit_root_manifest_with_timestamp(
    engine: &dyn Engine,
    table_url: &Url,
    snapshot: SnapshotRef,
    in_commit_timestamp: i64,
) -> std::result::Result<SnapshotRef, Box<dyn std::error::Error>> {
    let file = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    Ok(begin_with_data_change(snapshot, engine, true)?
        .with_root_manifest_file(file, in_commit_timestamp)?
        .commit(engine)?
        .unwrap_post_commit_snapshot())
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_table_commit_rejects_root_manifest()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, before) =
        setup_adaptive_metadata_table("alter_table_root_manifest").await?;
    let file = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    let txn = before
        .clone()
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .add_column(StructField::nullable("fresh_column", DataType::INTEGER))
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .with_root_manifest_file(file, next_in_commit_timestamp(&before, &engine))?;

    let error = txn.commit(&engine).unwrap_err();
    assert!(
        matches!(&error, delta_kernel::Error::Kernel(KernelError::InvalidTransactionState(message))
        if message == "ALTER TABLE cannot include manifest writes")
    );
    let fresh = Snapshot::builder_for(table_url).build(&engine)?;
    assert_eq!(fresh.version(), before.version());
    assert_eq!(fresh.schema(), before.schema());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_with_root_manifest_file_merges_domain_metadata_and_transactions()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("root_manifest_file_merge").await?;

    let txn = begin_transaction_with(
        snapshot,
        &engine,
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            builder
                .with_transaction_id("app-1", 5)
                .with_domain_metadata("my.domain", "v1")
        },
    )?;
    let snapshot = txn.commit(&engine)?.unwrap_post_commit_snapshot();

    let file = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    let txn = begin_transaction_with(
        snapshot.clone(),
        &engine,
        delta_kernel::transaction::UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            builder
                .with_transaction_id("app-2", 7)
                .with_domain_metadata("my.domain", "v2")
        },
    )?
    .with_root_manifest_file(file, next_in_commit_timestamp(&snapshot, &engine))?;
    txn.commit(&engine)?.unwrap_committed();

    let checkpoint_actions = read_actions_from_commit(&table_url, 2, "checkpoint")?;
    assert_eq!(checkpoint_actions.len(), 1);
    let entries = checkpoint_actions[0]
        .as_array()
        .expect("checkpoint is an array");

    let domain_metadata: HashMap<String, String> = entries
        .iter()
        .filter_map(|e| e.get("domainMetadata"))
        .map(|dm| {
            (
                dm["domain"].as_str().unwrap().to_string(),
                dm["configuration"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(domain_metadata.get("my.domain"), Some(&"v2".to_string()));

    let transactions: HashMap<String, i64> = entries
        .iter()
        .filter_map(|e| e.get("txn"))
        .map(|txn| {
            (
                txn["appId"].as_str().unwrap().to_string(),
                txn["version"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(transactions.get("app-1"), Some(&5));
    assert_eq!(transactions.get("app-2"), Some(&7));

    Ok(())
}

#[tokio::test]
async fn test_with_root_manifest_file_requires_the_feature()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (store, engine, table_url) = engine_store_setup("root_manifest_file_no_feature", None);
    let schema = schema_ref! { nullable "id": INTEGER };
    create_table(store, table_url.clone(), schema, &[], true, vec![], vec![]).await?;

    let file = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    // Staging fails before the In-Commit Timestamp is used.
    let result = test_utils::load_and_begin_transaction(table_url.as_str(), &engine)?
        .with_root_manifest_file(file, 1);
    assert_result_error_with_message(
        result,
        "root manifest file commit requires the adaptiveMetadata-preview feature",
    );
    Ok(())
}

/// Returns the single `commitInfo` action written at `version`.
fn commit_info_at(
    table_url: &Url,
    version: u64,
) -> std::result::Result<Value, Box<dyn std::error::Error>> {
    let mut commit_infos = read_actions_from_commit(table_url, version, "commitInfo")?;
    assert_eq!(
        commit_infos.len(),
        1,
        "expected one commitInfo at version {version}"
    );
    Ok(commit_infos.remove(0))
}

fn begin_with_data_change(
    snapshot: SnapshotRef,
    engine: &dyn Engine,
    data_change: bool,
) -> Result<Transaction> {
    begin_transaction_with(
        snapshot,
        engine,
        UpdateTableOperation::Write,
        "test-engine",
        data_change,
        |builder| builder,
    )
}

/// `commitInfo.dataChange` records the transaction's value with or without a root manifest.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn test_commit_info_data_change(
    #[values(false, true)] data_change: bool,
    #[values(false, true)] root_manifest: bool,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("commit_info_data_change").await?;

    let mut txn = begin_with_data_change(snapshot.clone(), &engine, data_change)?;
    if root_manifest {
        let file = FileMeta {
            location: table_url.join("metadata/root-v1.parquet")?,
            last_modified: 0,
            size: 1024,
        };
        txn = txn.with_root_manifest_file(file, next_in_commit_timestamp(&snapshot, &engine))?;
    }
    txn.commit(&engine)?.unwrap_committed();
    let commit_info = commit_info_at(&table_url, 1)?;
    assert_eq!(commit_info["dataChange"], json!(data_change));
    Ok(())
}

/// Every commit on an adaptiveMetadata table records `dataChange`, and `lastManifestCommit` is
/// absent before the first manifest commit, set by it, replaced by the next manifest commit, then
/// carried forward by later log commits. The carry-forward is read from the CRC when one exists at
/// the read version, otherwise from the newest commit during P&M replay; a checksum written after
/// the carry-forward (rebuilt by log replay) matches.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn test_commit_info_records_data_change_and_last_manifest_commit(
    #[values(true, false)] data_change: bool,
    #[values(true, false)] crc_at_read_version: bool,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("commit_info_last_manifest_commit").await?;
    let assert_commit_info = |version: u64,
                              expected_last_manifest_commit: &Value|
     -> std::result::Result<(), Box<dyn std::error::Error>> {
        let commit_info = commit_info_at(&table_url, version)?;
        assert_eq!(commit_info["dataChange"], json!(data_change));
        assert_eq!(
            commit_info
                .get("lastManifestCommit")
                .unwrap_or(&Value::Null),
            expected_last_manifest_commit
        );
        Ok(())
    };
    let commit_root_manifest =
        |snapshot: SnapshotRef,
         version: u64|
         -> std::result::Result<SnapshotRef, Box<dyn std::error::Error>> {
            let file = FileMeta {
                location: table_url.join(&format!("metadata/root-v{version}.parquet"))?,
                last_modified: 0,
                size: 1024,
            };
            Ok(
                begin_with_data_change(snapshot.clone(), &engine, data_change)?
                    .with_root_manifest_file(file, next_in_commit_timestamp(&snapshot, &engine))?
                    .commit(&engine)?
                    .unwrap_post_commit_snapshot(),
            )
        };

    // v1: log commit before any manifest commit.
    let snapshot = begin_with_data_change(snapshot, &engine, data_change)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    assert_commit_info(1, &Value::Null)?;

    // v2: root manifest commit records itself; v3: the next one replaces it.
    let snapshot = commit_root_manifest(snapshot, 2)?;
    assert_commit_info(2, &json!({ "version": 2, "contentRootVersion": 2 }))?;
    let snapshot = commit_root_manifest(snapshot, 3)?;
    let expected_last_manifest_commit = json!({ "version": 3, "contentRootVersion": 3 });
    assert_commit_info(3, &expected_last_manifest_commit)?;

    // v4: log commit carries lastManifestCommit forward from a freshly loaded snapshot.
    if crc_at_read_version {
        snapshot.write_checksum(&engine)?;
    }
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let snapshot = begin_with_data_change(snapshot, &engine, data_change)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();
    assert_commit_info(4, &expected_last_manifest_commit)?;

    snapshot.write_checksum(&engine)?;
    let crc_path = table_url
        .to_file_path()
        .expect("file url")
        .join("_delta_log/00000000000000000004.crc");
    let crc: Value = serde_json::from_str(&std::fs::read_to_string(crc_path)?)?;
    assert_eq!(crc["lastManifestCommit"], expected_last_manifest_commit);
    Ok(())
}

#[tokio::test]
async fn test_commit_info_omits_adaptive_metadata_fields_without_the_feature()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let temp_dir = tempfile::tempdir()?;
    let dir_url = Url::from_directory_path(temp_dir.path()).expect("valid directory url");
    let (store, engine, table_url) =
        engine_store_setup("commit_info_no_adaptive_metadata", Some(&dir_url));
    let schema = schema_ref! { nullable "id": INTEGER };
    create_table(store, table_url.clone(), schema, &[], true, vec![], vec![]).await?;

    test_utils::load_and_begin_transaction(table_url.as_str(), &engine)?
        .commit(&engine)?
        .unwrap_committed();

    let commit_info = commit_info_at(&table_url, 1)?;
    assert!(commit_info.get("dataChange").is_none());
    assert!(commit_info.get("lastManifestCommit").is_none());
    Ok(())
}

/// Configures one transaction's builder.
type Configure = fn(UpdateTableTransactionBuilder) -> UpdateTableTransactionBuilder;

/// Commits transactions configured by `before`, `manifest`, then `after`, the `manifest` one as a
/// manifest commit of a root manifest that is never read, and returns a freshly loaded snapshot.
fn commit_around_root_manifest(
    engine: &dyn Engine,
    table_url: &Url,
    snapshot: SnapshotRef,
    before: Configure,
    manifest: Configure,
    after: Configure,
) -> std::result::Result<SnapshotRef, Box<dyn std::error::Error>> {
    let commit = |snapshot: SnapshotRef, configure, root_manifest: Option<FileMeta>| {
        let mut txn = begin_transaction_with(
            snapshot.clone(),
            engine,
            UpdateTableOperation::Write,
            "test-engine",
            true,
            configure,
        )?;
        if let Some(file) = root_manifest {
            txn = txn.with_root_manifest_file(file, next_in_commit_timestamp(&snapshot, engine))?;
        }
        Ok::<_, Box<dyn std::error::Error>>(txn.commit(engine)?.unwrap_post_commit_snapshot())
    };
    let root_manifest = FileMeta {
        location: table_url.join("metadata/root-v2.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    let snapshot = commit(snapshot, before, None)?;
    let snapshot = commit(snapshot, manifest, Some(root_manifest))?;
    commit(snapshot, after, None)?;
    Ok(Snapshot::builder_for(table_url.clone()).build(engine)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_app_id_versions_read_across_a_root_manifest_commit()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("root_manifest_file_app_id_versions").await?;

    // End-to-end consistency with the real writer, which also writes each `txn` to its commit: the
    // manifest commit's checkpoint action holds `app-1` and `app-2`, and the commit after it
    // overrides `app-1`.
    let snapshot = commit_around_root_manifest(
        &engine,
        &table_url,
        snapshot,
        |builder| builder.with_transaction_id("app-1", 5),
        |builder| builder.with_transaction_id("app-2", 7),
        |builder| builder.with_transaction_id("app-1", 6),
    )?;

    assert_eq!(
        snapshot.reader().get_app_id_version("app-1", &engine)?,
        Some(6)
    );
    assert_eq!(
        snapshot.reader().get_app_id_version("app-2", &engine)?,
        Some(7)
    );
    assert_eq!(
        snapshot.reader().get_app_id_version("app-3", &engine)?,
        None
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_domain_metadata_read_across_a_root_manifest_commit()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let (engine, _temp_dir, table_url, snapshot) =
        setup_adaptive_metadata_table("root_manifest_file_domain_metadata").await?;

    // The manifest commit's checkpoint action holds `domain.a` and `domain.b`; the commit after it
    // updates `domain.a` and removes `domain.b`.
    let snapshot = commit_around_root_manifest(
        &engine,
        &table_url,
        snapshot,
        |builder| builder.with_domain_metadata("domain.a", "a1"),
        |builder| builder.with_domain_metadata("domain.b", "b1"),
        |builder| {
            builder
                .with_domain_metadata("domain.a", "a2")
                .with_domain_metadata_removed("domain.b")
        },
    )?;

    for (domain, expected) in [
        ("domain.a", Some("a2")),
        ("domain.b", None),
        ("domain.c", None),
    ] {
        assert_eq!(
            snapshot
                .reader()
                .get_domain_metadata(domain, &engine)?
                .as_deref(),
            expected,
            "domain {domain}"
        );
    }
    Ok(())
}
