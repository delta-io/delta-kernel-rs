//! Tests for `adaptiveMetadata-preview` manifest (content-tree) commits and root manifest file
//! commits.

use super::super::{ManifestCommitState, ManifestWrite, Transaction, UpdateTableOperation};
use super::{add_dummy_file, create_existing_table_txn};
use crate::actions::{DomainMetadata, LOG_DOMAIN_METADATA_SCHEMA};
use crate::committer::FileSystemCommitter;
use crate::engine::arrow_data::ArrowEngineData;
use crate::schema::{DataType, StructField};
use crate::snapshot::Snapshot;
use crate::table_configuration::TableConfiguration;
use crate::table_features::{TableFeature, find_max_column_id_in_schema};
use crate::table_properties::COLUMN_MAPPING_MAX_COLUMN_ID;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    minimal_checkpoint_action, setup_adaptive_metadata_table, setup_table,
    write_commit_after_manifest_commit, write_manifest_commit,
};
use crate::unit_test_utils::{
    MockProtocolBuilder, MockTableConfigurationBuilder, assert_result_error_with_message,
    create_valid_add_file_batch,
};
use crate::{Error, FileMeta, KernelError, Result, create_row};

fn adaptive_table_config() -> TableConfiguration {
    MockTableConfigurationBuilder::new()
        .with_protocol(
            MockProtocolBuilder::new()
                .with_features([TableFeature::AdaptiveMetadataPreview])
                .build(),
        )
        .build()
}

// These tests never commit, so any In-Commit Timestamp works.
const STAGED_IN_COMMIT_TIMESTAMP: i64 = 1;

/// A root manifest `FileMeta` located under the transaction's table root.
fn dummy_root_manifest_file_meta(txn: &Transaction) -> FileMeta {
    let table_root = txn.read_snapshot_opt.clone().unwrap().table_root().clone();
    FileMeta {
        location: table_root.join("metadata/root-v1.parquet").unwrap(),
        last_modified: 0,
        size: 1024,
    }
}

// === with_root_manifest_file staging ===

#[test]
fn with_root_manifest_file_rejects_non_adaptive_table() -> Result<()> {
    let (_engine, txn, _tempdir) = create_existing_table_txn()?;
    let file = dummy_root_manifest_file_meta(&txn);
    assert_result_error_with_message(
        txn.with_root_manifest_file(file, STAGED_IN_COMMIT_TIMESTAMP),
        "adaptiveMetadata-preview",
    );
    Ok(())
}

#[test]
fn root_manifest_commit_uses_a_provided_in_commit_timestamp_behind_the_kernel_clock() -> Result<()>
{
    // GIVEN: a root manifest written for a commit time just after the table's In-Commit
    // Timestamp, before the transaction was built, so the time is behind the transaction's clock.
    let (engine, table_root) = setup_adaptive_metadata_table();
    let snapshot = Snapshot::builder_for(table_root.clone()).build(&engine)?;
    let commit_time = snapshot.reader().get_in_commit_timestamp(&engine)?.unwrap() + 1;
    let txn = snapshot
        .update_table(UpdateTableOperation::Write, "test", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    assert!(commit_time < txn.commit_timestamp);
    let file = FileMeta {
        location: table_root.join("metadata/root-v1.parquet").unwrap(),
        last_modified: 0,
        size: 1024,
    };

    // WHEN: the root manifest commit provides that time.
    let post_commit = txn
        .with_root_manifest_file(file, commit_time)?
        .commit(&engine)?
        .unwrap_post_commit_snapshot();

    // THEN: kernel uses it unchanged, not its own clock.
    assert_eq!(
        post_commit.reader().get_in_commit_timestamp(&engine)?,
        Some(commit_time)
    );
    Ok(())
}

#[test]
fn validate_manifest_write_allows_root_manifest_on_adaptive_table() -> Result<()> {
    let (_engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    let file = dummy_root_manifest_file_meta(&txn);
    txn = txn.with_root_manifest_file(file, STAGED_IN_COMMIT_TIMESTAMP)?;
    txn.validate_manifest_write_semantics()?;
    Ok(())
}

#[test]
fn validate_manifest_write_rejects_root_manifest_with_file_actions() -> Result<()> {
    let (_engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    let file = dummy_root_manifest_file_meta(&txn);
    txn = txn.with_root_manifest_file(file, STAGED_IN_COMMIT_TIMESTAMP)?;
    add_dummy_file(&mut txn);
    assert_result_error_with_message(
        txn.validate_manifest_write_semantics(),
        "cannot include file actions",
    );
    Ok(())
}

// === with_manifest_commit staging ===

#[test]
fn with_manifest_commit_succeeds_on_adaptive_table() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    txn.with_manifest_commit(engine.as_ref())?;
    assert!(matches!(txn.manifest_write, Some(ManifestWrite::Commit(_))));
    Ok(())
}

#[test]
fn with_manifest_commit_rejects_non_adaptive_table() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    let result = txn.with_manifest_commit(engine.as_ref());
    assert_result_error_with_message(result, "adaptiveMetadata-preview");
    Ok(())
}

// Repeated calls reuse the state built by the first call rather than rebuild it. Proven by swapping
// in a non-adaptive config after staging: the second call succeeds only if it skips try_new (which
// rejects non-adaptive configs).
#[test]
fn with_manifest_commit_reuses_state_on_repeated_calls() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    txn.with_manifest_commit(engine.as_ref())?;
    txn.effective_table_config = MockTableConfigurationBuilder::new().build();
    assert!(
        txn.with_manifest_commit(engine.as_ref()).is_ok(),
        "repeated call must reuse the staged state instead of re-running try_new"
    );
    Ok(())
}

// === mutual exclusion (enforced when staging) ===

#[test]
fn with_manifest_commit_rejects_when_root_manifest_staged() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    let file = dummy_root_manifest_file_meta(&txn);
    txn = txn.with_root_manifest_file(file, STAGED_IN_COMMIT_TIMESTAMP)?;
    assert_result_error_with_message(
        txn.with_manifest_commit(engine.as_ref()),
        "mutually exclusive",
    );
    Ok(())
}

#[test]
fn with_root_manifest_file_rejects_when_manifest_commit_staged() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    txn.with_manifest_commit(engine.as_ref())?;
    let file = dummy_root_manifest_file_meta(&txn);
    assert_result_error_with_message(
        txn.with_root_manifest_file(file, STAGED_IN_COMMIT_TIMESTAMP),
        "mutually exclusive",
    );
    Ok(())
}

// === checkpoint-version guard (in ManifestCommitState::try_new) ===

// A `checkpoint` action covering the snapshot's own version is fine to start a manifest commit on.
#[test]
fn manifest_commit_allows_checkpoint_covering_the_snapshot() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    write_manifest_commit(
        &engine,
        &table_root,
        1,
        minimal_checkpoint_action("metadata/root-v1.parquet", 1)?,
    )?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    assert_eq!(snapshot.version(), 1);
    // Checkpoint version (1) >= snapshot version (1), so the guard passes.
    ManifestCommitState::try_new(&engine, snapshot.clone(), 2, &adaptive_table_config())?;
    Ok(())
}

// A delta commit landing after the last `checkpoint` action is not yet supported.
#[test]
fn manifest_commit_rejects_delta_commits_after_last_checkpoint() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    write_manifest_commit(
        &engine,
        &table_root,
        1,
        minimal_checkpoint_action("metadata/root-v1.parquet", 1)?,
    )?;
    // A later delta commit bumps the snapshot past the checkpoint version.
    let domain_metadata = DomainMetadata::new("test.domain".to_string(), "{}".to_string());
    write_commit_after_manifest_commit(
        &engine,
        &table_root,
        2,
        1,
        create_row(&engine, LOG_DOMAIN_METADATA_SCHEMA.clone(), domain_metadata)?,
    )?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    assert_eq!(snapshot.version(), 2);
    let result =
        ManifestCommitState::try_new(&engine, snapshot.clone(), 3, &adaptive_table_config());
    assert_result_error_with_message(result, "does not currently support delta log commits");
    Ok(())
}

// === physical schema source / schema evolution ===

// The leaf writer's physical schema must come from the effective table config passed to try_new,
// not from the read snapshot (which may predate schema evolution).
#[test]
fn new_leaf_node_writer_uses_effective_config_schema_not_snapshot() -> Result<()> {
    let (engine, table_root) = setup_table()?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let config = adaptive_table_config();
    let state = ManifestCommitState::try_new(&engine, snapshot.clone(), 1, &config)?;
    let writer = state.new_leaf_node_writer(&engine);
    assert_eq!(writer.physical_schema(), &config.physical_schema());
    Ok(())
}

#[rstest::rstest]
#[case(UpdateTableOperation::Write)]
#[case(UpdateTableOperation::AlterTable)]
fn manifest_commit_after_schema_change_uses_evolved_schema(
    #[case] operation: UpdateTableOperation,
) -> Result<()> {
    let (engine, table_root) = setup_table()?;
    let mut checkpoint = minimal_checkpoint_action("metadata/root-v1.parquet", 1)?;
    let max_column_id = find_max_column_id_in_schema(&checkpoint.metadata.parse_schema()?)
        .expect("checkpoint fixture uses column mapping");
    checkpoint.metadata = checkpoint
        .metadata
        .with_configuration_entry(COLUMN_MAPPING_MAX_COLUMN_ID, max_column_id.to_string());
    write_manifest_commit(&engine, &table_root, 1, checkpoint)?;
    let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
    let initial_schema = snapshot.table_configuration().physical_schema();
    let is_alter = operation == UpdateTableOperation::AlterTable;
    let mut txn = snapshot
        .update_table(operation, "test-engine", !is_alter)
        .add_column(StructField::nullable("fresh_column", DataType::INTEGER))
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let expected = txn.effective_table_config.physical_schema();
    assert_ne!(expected, initial_schema);
    let writer = txn
        .with_manifest_commit(&engine)?
        .new_leaf_node_writer(&engine);
    assert_eq!(writer.physical_schema(), &expected);
    if is_alter {
        let error = txn.commit(&engine).unwrap_err();
        assert!(
            matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == "ALTER TABLE cannot include manifest writes")
        );
    }
    Ok(())
}

// === commit ===

#[test]
fn commit_rejects_pending_manifest_commit() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    txn.with_manifest_commit(engine.as_ref())?;
    assert_result_error_with_message(txn.commit(engine.as_ref()), "not yet supported");
    Ok(())
}

// === leaf writer ===

#[test]
fn leaf_writer_ops_unsupported() -> Result<()> {
    let (engine, mut txn, _tempdir) = create_existing_table_txn()?;
    txn.effective_table_config = adaptive_table_config();
    let mut leaf_writer = txn
        .with_manifest_commit(engine.as_ref())?
        .new_leaf_node_writer(engine.as_ref());
    let add_batch = create_valid_add_file_batch(false /* all_nullable */);
    assert_result_error_with_message(
        leaf_writer.add_files(engine.as_ref(), Box::new(ArrowEngineData::new(add_batch))),
        "not yet supported",
    );
    assert_result_error_with_message(leaf_writer.finish(engine.as_ref()), "not yet supported");
    Ok(())
}
