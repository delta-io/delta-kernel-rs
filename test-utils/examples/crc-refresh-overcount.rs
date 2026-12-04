//! Reproduces incorrect CRC totals after a protocol-permitted refresh of an existing Add.
//!
//! Run with `full`, `incremental`, or `control`, followed by an optional engine batch size.
//! The control uses ANALYZE STATS provenance; the reproducing modes use WRITE provenance.
//! This creates its own table and data file and uses only public Kernel APIs.

use std::env;
use std::error::Error;
use std::fs::{self, File};
use std::io::Write;
use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use delta_kernel::arrow::array::Int64Array;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::parquet::arrow::ArrowWriter;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::snapshot::{ChecksumWriteResult, IncrementalReplay};
use delta_kernel::{Engine, KernelError, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use url::Url;

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let mode = args.first().map(String::as_str).unwrap_or("full");
    if !["full", "incremental", "control"].contains(&mode) || args.len() > 2 {
        return Err("usage: crc-refresh-overcount [full|incremental|control] [batch-size]".into());
    }
    let batch_size = NonZero::new(args.get(1).map_or(Ok(1024), |arg| arg.parse::<usize>())?)
        .ok_or("batch size must be positive")?;
    let engine: Arc<dyn Engine> = Arc::new(
        DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_batch_size(batch_size)
            .build(),
    );
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let table_url = Url::from_directory_path(root).map_err(|()| "invalid table path")?;
    let log = root.join("_delta_log");
    fs::create_dir(&log)?;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![0; 10]))],
    )?;
    let data_path = root.join("a.parquet");
    let mut writer = ArrowWriter::try_new(File::create(&data_path)?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    let data_bytes = fs::read(&data_path)?;
    let size = i64::try_from(data_bytes.len())?;
    let modified = i64::try_from(
        fs::metadata(&data_path)?
            .modified()?
            .duration_since(UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut add = json!({"path": "a.parquet", "size": size, "modificationTime": modified,
        "partitionValues": {}, "dataChange": true,
        "stats": json!({"numRecords": 10}).to_string()});
    publish(
        &log,
        0,
        &[
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({"metaData": {"id": "00000000-0000-0000-0000-000000000001",
            "format": {"provider": "parquet", "options": {}}, "partitionColumns": [],
            "configuration": {}, "createdTime": modified,
            "schemaString": json!({"type": "struct", "fields": [{"name": "id",
                "type": "long", "nullable": true, "metadata": {}}]}).to_string()}}),
        ],
    )?;
    publish(
        &log,
        1,
        &[
            json!({"commitInfo": {"operation": "WRITE"}}),
            json!({"add": add}),
        ],
    )?;
    let mut base = Snapshot::builder_for(table_url.as_str())
        .at_version(1)
        .build(engine.as_ref())?;
    if mode == "incremental" {
        let (_, updated) = base.write_checksum(engine.as_ref())?;
        base = updated;
        let stats = base
            .get_file_stats_if_present()
            .ok_or("missing baseline CRC totals")?;
        if stats.num_files() != 1 || stats.table_size_bytes() != size {
            return Err("initial CRC does not match the physical file".into());
        }
    }

    // Keep the physical file and logical identity unchanged; enrich only its Add metadata.
    add["dataChange"] = json!(false);
    add["stats"] = json!({"numRecords": 10, "minValues": {"id": 0},
        "maxValues": {"id": 0}, "nullCount": {"id": 0}})
    .to_string()
    .into();
    let operation = if mode == "control" {
        "ANALYZE STATS"
    } else {
        "WRITE"
    };
    publish(
        &log,
        2,
        &[
            json!({"commitInfo": {"operation": operation}}),
            json!({"add": add}),
        ],
    )?;
    let snapshot = if mode == "incremental" {
        Snapshot::builder_from(base)
            .at_version(2)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(engine.as_ref())?
    } else {
        Snapshot::builder_for(table_url.as_str())
            .at_version(2)
            .with_incremental_crc_replay(IncrementalReplay::Disabled)
            .build(engine.as_ref())?
    };

    let scan = snapshot.clone().scan_builder().build()?;
    let mut files: Vec<ScanFile> = Vec::new();
    for metadata in scan.scan_metadata(engine.as_ref())? {
        files = metadata?.visit_scan_files(files, |files, file| files.push(file))?;
    }
    let mut rows = 0;
    for data in scan.execute(engine.clone())? {
        rows += data?.len();
    }
    if files.len() != 1 || files[0].size != size || rows != 10 || fs::read(data_path)? != data_bytes
    {
        return Err("the refreshed table does not match the original data file".into());
    }
    println!("mode={mode} batch={batch_size}: scan=1 file, {size} bytes, {rows} rows");
    println!(
        "before write: {:?}",
        snapshot
            .get_file_stats_if_present()
            .map(|stats| (stats.num_files(), stats.table_size_bytes()))
    );
    match snapshot.write_checksum(engine.as_ref()) {
        Err(delta_kernel::Error::Kernel(KernelError::ChecksumWriteUnsupported(reason)))
            if mode == "control" =>
        {
            println!("control: checksum write declined: {reason}");
            return Ok(());
        }
        Err(error) => return Err(error.into()),
        Ok((result, _)) if result != ChecksumWriteResult::Written => {
            return Err("expected a newly written version-2 checksum".into());
        }
        Ok(_) => {}
    }
    let checksum: Value = serde_json::from_slice(&fs::read(log.join("00000000000000000002.crc"))?)?;
    println!(
        "persisted CRC: {} files, {} bytes",
        checksum["numFiles"], checksum["tableSizeBytes"]
    );
    let fresh = Snapshot::builder_for(table_url.as_str())
        .at_version(2)
        .with_incremental_crc_replay(IncrementalReplay::Disabled)
        .build(engine.as_ref())?;
    let stats = fresh
        .get_file_stats_if_present()
        .ok_or("fresh load did not consume the CRC")?;
    println!(
        "fresh load: {} files, {} bytes",
        stats.num_files(),
        stats.table_size_bytes()
    );
    if checksum["numFiles"] != json!(1)
        || checksum["tableSizeBytes"] != json!(size)
        || stats.num_files() != 1
        || stats.table_size_bytes() != size
    {
        return Err("CRC totals disagree with the reconciled table and physical data file".into());
    }
    Ok(())
}

fn publish(log: &Path, version: u64, actions: &[Value]) -> Result<(), Box<dyn Error>> {
    // Publish complete bytes atomically without replacing an existing commit.
    let mut staged = NamedTempFile::new_in(log)?;
    for action in actions {
        serde_json::to_writer(&mut staged, action)?;
        writeln!(staged)?;
    }
    staged.as_file().sync_all()?;
    staged.persist_noclobber(log.join(format!("{version:020}.json")))?;
    Ok(())
}
