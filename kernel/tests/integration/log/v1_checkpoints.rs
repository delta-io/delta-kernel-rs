//! Integration tests for V1 checkpoints written through both public APIs.

use std::collections::HashMap;

use delta_kernel::arrow::array::RecordBatchReader;
use delta_kernel::checkpoint::V2CheckpointOptions;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, create_table_and_load_snapshot, test_all_txn_modes, test_table_setup_mt,
    write_batch_to_table,
};

use crate::common::write_utils::{
    get_simple_schema, load_existing_single_file_checkpoint_path, simple_id_batch,
};

/// Both public writers produce V1 Parquet without a `checkpointMetadata` column.
/// V2 options have no effect on V1 tables.
#[apply(test_all_txn_modes)]
#[case::none(None, false)]
#[case::v1(Some(V2CheckpointOptions::with_sidecars(None)), false)]
#[cfg_attr(feature = "declarative-plans", case::declarative(None, true))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_snapshot_checkpoint_on_v1_table(
    helper: impl TransactionTestHelper,
    #[case] spec: Option<V2CheckpointOptions>,
    #[case] declarative: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V1 table with data committed through the public transaction API.
    let schema = get_simple_schema();
    let (_tmp_dir, table_path, engine) = test_table_setup_mt()?;
    let mut snapshot =
        create_table_and_load_snapshot(&helper, &table_path, schema.clone(), engine.as_ref(), &[])?;

    snapshot = write_batch_to_table(
        &helper,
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
        snapshot.checkpoint(
            engine.as_ref(),
            &delta_kernel::checkpoint::CheckpointSpec::UseCheckpointPolicy(
                spec.unwrap_or_default(),
            ),
        )?;
    }
    #[cfg(not(feature = "declarative-plans"))]
    {
        let _ = declarative;
        snapshot.checkpoint(
            engine.as_ref(),
            &delta_kernel::checkpoint::CheckpointSpec::UseCheckpointPolicy(
                spec.unwrap_or_default(),
            ),
        )?;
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
