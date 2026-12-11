//! Integration tests for V1 checkpoints written through both public APIs.

use std::collections::HashMap;

use delta_kernel::arrow::array::RecordBatchReader;
use delta_kernel::checkpoint::CheckpointSpec;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::transaction::prelude::*;
use test_utils::{commit_modes, test_table_setup_mt};

use crate::common::write_utils::{
    get_simple_schema, load_existing_single_file_checkpoint_path, simple_id_batch,
};

/// Both public writers produce V1 Parquet without a `checkpointMetadata` column.
/// The imperative path accepts either its default or an explicit V1 selection.
#[apply(commit_modes)]
#[case::none(None, false)]
#[case::v1(Some(CheckpointSpec::V1), false)]
#[cfg_attr(feature = "declarative-plans", case::declarative(None, true))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_checkpoint_on_v1_table(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] spec: Option<CheckpointSpec>,
    #[case] declarative: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V1 table with data committed through the public transaction API.
    let schema = get_simple_schema();
    let (_tmp_dir, table_path, engine) = test_table_setup_mt()?;
    let mut snapshot = txn_mode.create_table_and_load_snapshot(
        &table_path,
        schema.clone(),
        engine.as_ref(),
        &[],
    )?;

    snapshot = txn_mode
        .write_batch_to_table(
            &snapshot,
            engine.as_ref(),
            simple_id_batch(&schema, vec![1, 2]),
            HashMap::new(),
        )
        .await?;

    let version = snapshot.version();
    // WHEN: the selected public writer creates its checkpoint.
    #[cfg(feature = "declarative-plans")]
    if declarative {
        let checkpoint_engine = SyncEngine::new();
        snapshot
            .create_checkpoint_writer(&checkpoint_engine)?
            .write_declarative_checkpoint(&checkpoint_engine)?;
    } else {
        snapshot.checkpoint(engine.as_ref(), spec.as_ref())?;
    }
    #[cfg(not(feature = "declarative-plans"))]
    {
        let _ = declarative;
        snapshot.checkpoint(engine.as_ref(), spec.as_ref())?;
    }

    // THEN: the actual stored checkpoint has the V1 physical format.
    let ckpt_path = load_existing_single_file_checkpoint_path(&table_path, version);
    let file = std::fs::File::open(&ckpt_path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let schema = reader.schema();
    assert!(
        schema.field_with_name("checkpointMetadata").is_err(),
        "V1 checkpoint must not contain `checkpointMetadata` column, found schema: {schema:?}"
    );

    Ok(())
}
