//! Reproduces CRC-assisted snapshot loading rejecting protocol-permitted commit provenance.
//!
//! Run with `object` (default) or `array`. The table is empty; the second commit changes only
//! provenance. Ordinary replay succeeds, while enabling incremental CRC replay currently fails.

use std::error::Error;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::{env, fs};

use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::{Engine, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use url::Url;

fn main() -> Result<(), Box<dyn Error>> {
    let mode = env::args().nth(1).unwrap_or_else(|| "object".into());
    let operation = match mode.as_str() {
        "object" => json!({"name": "custom"}),
        "array" => json!(["custom"]),
        _ => return Err("usage: crc-provenance-replay [object|array]".into()),
    };
    let engine: Arc<dyn Engine> =
        Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let directory = tempfile::tempdir()?;
    let table_url =
        Url::from_directory_path(directory.path()).map_err(|()| "invalid table path")?;
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log)?;
    publish(
        &log,
        0,
        &[
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({"metaData": {"id": "00000000-0000-0000-0000-000000000001",
                "format": {"provider": "parquet", "options": {}},
                "partitionColumns": [], "configuration": {},
                "schemaString": json!({"type": "struct", "fields": [{"name": "id",
                    "type": "long", "nullable": true, "metadata": {}}]}).to_string()}}),
        ],
    )?;
    let base = Snapshot::builder_for(table_url.as_str())
        .at_version(0)
        .build(engine.as_ref())?;
    let (_, base) = base.write_checksum(engine.as_ref())?;
    let stats = base
        .get_file_stats_if_present()
        .ok_or("missing baseline CRC")?;
    if stats.num_files() != 0 || stats.table_size_bytes() != 0 {
        return Err("baseline CRC does not describe the empty table".into());
    }

    // Commit Provenance Information permits arbitrary valid JSON in commitInfo.
    // No table feature here imposes additional provenance requirements.
    publish(&log, 1, &[json!({"commitInfo": {"operation": operation}})])?;
    let cold = Snapshot::builder_for(table_url.as_str())
        .at_version(1)
        .with_incremental_crc_replay(IncrementalReplay::Disabled)
        .build(engine.as_ref())?;
    let ordinary = Snapshot::builder_from(base.clone())
        .at_version(1)
        .with_incremental_crc_replay(IncrementalReplay::Disabled)
        .build(engine.as_ref())?;
    println!("cold replay succeeds at version {}", cold.version());
    println!(
        "ordinary incremental replay succeeds at version {}",
        ordinary.version()
    );
    let advanced = Snapshot::builder_from(base)
        .at_version(1)
        .with_incremental_crc_replay(IncrementalReplay::Unlimited)
        .build(engine.as_ref())?;
    println!(
        "CRC-assisted incremental replay succeeds at version {}",
        advanced.version()
    );
    Ok(())
}

fn publish(log: &Path, version: u64, actions: &[Value]) -> Result<(), Box<dyn Error>> {
    let mut staged = NamedTempFile::new_in(log)?;
    for action in actions {
        serde_json::to_writer(&mut staged, action)?;
        writeln!(staged)?;
    }
    staged.as_file().sync_all()?;
    staged.persist_noclobber(log.join(format!("{version:020}.json")))?;
    Ok(())
}
