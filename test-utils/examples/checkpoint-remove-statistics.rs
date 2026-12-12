//! Reproduces non-null Remove statistics in a classic V1 checkpoint after append and delete.
//!
//! Run with an optional positive engine batch size (default 1024). The example creates a temporary
//! table through public APIs and independently decodes the checkpoint's physical Parquet records.
//! It exits with an error when it reproduces the protocol discrepancy; it needs no Lean or Python.

use std::env;
use std::error::Error;
use std::fs::File;
use std::num::NonZero;
use std::sync::Arc;

use delta_kernel::arrow::array::Int64Array;
use delta_kernel::arrow::json::LineDelimitedWriter;
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::checkpoint::CheckpointSpec;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{Engine, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use serde_json::Value;
use url::Url;

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.len() > 1 {
        return Err("usage: checkpoint-remove-statistics [batch-size]".into());
    }
    let batch_size = NonZero::new(args.first().map_or(Ok(1024), |arg| arg.parse::<usize>())?)
        .ok_or("batch size must be positive")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let engine = Arc::new(
        DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_batch_size(batch_size)
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                runtime.handle().clone(),
            )))
            .build(),
    );
    let directory = tempfile::tempdir()?;
    let root = Url::from_directory_path(directory.path()).map_err(|()| "invalid table path")?;
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        "id",
        DataType::LONG,
    )])?);
    let arrow_schema = Arc::new(schema.as_ref().try_into_arrow()?);
    let transaction = create_table(root.as_str(), schema, "checkpoint-reproducer", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    let created = transaction
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();

    let mut append = created
        .update_table(UpdateTableOperation::Write, "checkpoint-reproducer", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    let state = append.write_state()?;
    let context = state.write_context_builder().build()?;
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int64Array::from(vec![None, Some(1), Some(1)]))],
    )?;
    append
        .add_files(runtime.block_on(engine.write_parquet(&ArrowEngineData::new(batch), &context))?);
    let appended = append
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();
    let before = row_count(appended.clone(), engine.clone())?;
    if before != 3 {
        return Err("expected three rows before deleting the file".into());
    }
    println!(
        "batch={batch_size}: version {} has {before} rows",
        appended.version()
    );

    let mut delete = appended
        .clone()
        .update_table(UpdateTableOperation::Delete, "checkpoint-reproducer", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    for metadata in appended
        .scan_builder()
        .build()?
        .scan_metadata(engine.as_ref())?
    {
        delete.remove_files(metadata?.scan_files);
    }
    let deleted = delete
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();
    let after = row_count(deleted.clone(), engine.clone())?;
    if after != 0 {
        return Err("expected zero rows after deleting the file".into());
    }
    println!(
        "version {} has {after} rows after delete",
        deleted.version()
    );

    deleted.checkpoint(engine.as_ref(), Some(&CheckpointSpec::V1))?;
    let fresh = Snapshot::builder_for(root.as_str())
        .at_version(deleted.version())
        .build(engine.as_ref())?;
    let reloaded = row_count(fresh, engine.clone())?;
    if reloaded != 0 {
        return Err("expected zero rows after reloading the checkpointed table".into());
    }
    println!("fresh load after checkpoint has {reloaded} rows");

    // Inspect physical output independently of Kernel's checkpoint reconciliation.
    let name = format!("{:020}.checkpoint.parquet", deleted.version());
    let path = directory.path().join("_delta_log").join(&name);
    let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut writer = LineDelimitedWriter::new(Vec::new());
    for batch in batches {
        writer.write(&batch?)?;
    }
    writer.finish()?;
    let bytes = writer.into_inner();
    let mut removes = Vec::new();
    for record in serde_json::Deserializer::from_slice(&bytes).into_iter::<Value>() {
        if let Some(remove) = record?.get("remove").filter(|value| value.is_object()) {
            removes.push(remove.clone());
        }
    }
    if removes.len() != 1 {
        return Err("expected exactly one checkpoint Remove tombstone".into());
    }
    println!(
        "physical Remove in {name}:\n{}",
        serde_json::to_string_pretty(&removes[0])?
    );
    let retains_stats = removes[0]
        .get("stats")
        .is_some_and(|stats| !stats.is_null());
    println!("checkpoint remove.stats is non-null: {retains_stats}");
    if retains_stats {
        return Err("protocol violation: checkpoint Remove contains non-null stats".into());
    }
    Ok(())
}

fn row_count(snapshot: Arc<Snapshot>, engine: Arc<dyn Engine>) -> Result<usize, Box<dyn Error>> {
    let mut rows = 0;
    for data in snapshot.scan_builder().build()?.execute(engine)? {
        rows += data?.len();
    }
    Ok(rows)
}
