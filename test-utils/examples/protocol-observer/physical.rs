//! Independent Parquet/DV fixtures and public snapshot row observations.
//!
//! DV bytes and expected deleted positions are supplied by the protocol-derived driver. This
//! adapter writes those bytes verbatim; it never uses Kernel's DV encoder to construct fixtures.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::num::NonZero;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use delta_kernel::arrow::array::{Array, Int64Array};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::engine::to_json_bytes;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::parquet::arrow::ArrowWriter;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::{Engine, Snapshot};
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use url::Url;

use super::{
    ObserverResult, error_observation, json_rows, observe_snapshot, storage, string_field,
};

/// Materializes independent physical bytes, then observes cold and existing-base snapshot reads.
pub(super) fn observe(request: &Value, runtime: &tokio::runtime::Runtime) -> ObserverResult<Value> {
    let program = &request["physicalRead"];
    let directory = tempfile::tempdir()?;
    let files = materialize(program, directory.path())?;
    if program.get("describeOnly").and_then(Value::as_bool) == Some(true) {
        return Ok(json!({"physicalFiles": files}));
    }
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log)?;
    for (version, actions) in request["commits"]
        .as_array()
        .ok_or("missing commits")?
        .iter()
        .enumerate()
    {
        storage::write_json(
            &log.join(format!("{version:020}.json")),
            actions.as_array().ok_or("commit must be an array")?,
        )?;
    }
    let batch_size = NonZero::new(usize::try_from(
        request
            .get("batchSize")
            .map_or(Ok(1024), |value| value.as_u64().ok_or("invalid batchSize"))?,
    )?)
    .ok_or("batchSize must be positive")?;
    let engine: Arc<dyn Engine> = Arc::new(
        DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
            .with_batch_size(batch_size)
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                runtime.handle().clone(),
            )))
            .build(),
    );
    let root = Url::from_directory_path(directory.path()).map_err(|()| "invalid table path")?;
    let queries = request["loads"].as_array().ok_or("missing loads")?;
    let mut bases = BTreeMap::new();
    for query in queries {
        if let Some(version) = query.get("baseVersion").and_then(Value::as_u64)
            && !bases.contains_key(&version)
        {
            bases.insert(
                version,
                Snapshot::builder_for(root.as_str())
                    .at_version(version)
                    .build(engine.as_ref())?,
            );
        }
    }
    storage::install_inventory(&request["storage"], &log, 0, &mut BTreeSet::new())?;
    let mut loads = Vec::new();
    for query in queries {
        let target = query["targetVersion"].as_u64().ok_or("missing target")?;
        let base = query.get("baseVersion").and_then(Value::as_u64);
        let replay = match query.get("crcReplay") {
            None | Some(Value::Null) | Some(Value::Bool(false)) => IncrementalReplay::Disabled,
            Some(Value::Bool(true)) => IncrementalReplay::Unlimited,
            Some(value) => {
                IncrementalReplay::UpToCommits(value.as_u64().ok_or("invalid CRC replay budget")?)
            }
        };
        let observation = (|| -> ObserverResult<Value> {
            let latest = query.get("latest").and_then(Value::as_bool) == Some(true);
            let snapshot = match base {
                Some(version) => {
                    let builder = Snapshot::builder_from(
                        bases.get(&version).ok_or("missing cached base")?.clone(),
                    );
                    let builder = if latest {
                        builder
                    } else {
                        builder.at_version(target)
                    };
                    builder
                        .with_incremental_crc_replay(replay)
                        .build(engine.as_ref())?
                }
                None => {
                    let builder = Snapshot::builder_for(root.as_str());
                    let builder = if latest {
                        builder
                    } else {
                        builder.at_version(target)
                    };
                    builder
                        .with_incremental_crc_replay(replay)
                        .build(engine.as_ref())?
                }
            };
            let selected = snapshot.log_segment().checkpoint_version;
            let checksum = snapshot.crc_at_version().is_some();
            let state = observe_snapshot(
                snapshot.clone(),
                engine.as_ref(),
                &BTreeSet::new(),
                &BTreeSet::new(),
            )?;
            let scan = snapshot.scan_builder().build()?;
            let rows =
                json_rows(&to_json_bytes(scan.execute(engine.clone())?.map(|data| {
                    data.map(FilteredEngineData::with_all_rows_selected)
                }))?)?;
            Ok(json!({"snapshot": state, "rows": rows,
                "checkpointVersion": selected, "hasChecksum": checksum}))
        })();
        let mut result = match observation {
            Ok(value) => value,
            Err(error) => json!({"error": error_observation(error.as_ref())}),
        };
        result["targetVersion"] = json!(target);
        result["baseVersion"] = json!(base);
        result["crcReplay"] = query.get("crcReplay").cloned().unwrap_or(Value::Null);
        loads.push(result);
    }
    Ok(json!({"loads": loads, "physicalFiles": files}))
}

fn materialize(program: &Value, root: &Path) -> ObserverResult<Vec<Value>> {
    let mut observed = Vec::new();
    for file in program["files"]
        .as_array()
        .ok_or("missing physical files")?
    {
        let relative = string_field(file, "path")?;
        let path = fixture_path(root, &relative)?;
        let name = file
            .get("columnName")
            .and_then(Value::as_str)
            .unwrap_or("id");
        let mut field = Field::new(name, DataType::Int64, true);
        if let Some(id) = file.get("fieldId").and_then(Value::as_u64) {
            field =
                field.with_metadata(HashMap::from([("PARQUET:field_id".into(), id.to_string())]));
        }
        let schema = Arc::new(Schema::new(vec![field]));
        let rows: Vec<Option<i64>> = serde_json::from_value(file["rows"].clone())?;
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(rows))])?;
        let group_size = usize::try_from(
            file["rowGroupSize"]
                .as_u64()
                .ok_or("missing rowGroupSize")?,
        )?;
        if group_size == 0 {
            return Err("rowGroupSize must be positive".into());
        }
        let mut writer = ArrowWriter::try_new(File::create(&path)?, schema, None)?;
        for start in (0..batch.num_rows()).step_by(group_size) {
            writer.write(&batch.slice(start, group_size.min(batch.num_rows() - start)))?;
            writer.flush()?;
        }
        writer.close()?;
        let mut decoded = Vec::new();
        for batch in ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?.build()? {
            let batch = batch?;
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("fixture is not nullable long")?;
            decoded
                .extend((0..values.len()).map(|i| (!values.is_null(i)).then(|| values.value(i))));
        }
        observed
            .push(json!({"path": relative, "size": fs::metadata(path)?.len(), "rows": decoded}));
    }
    for file in program["dvFiles"].as_array().ok_or("missing dvFiles")? {
        let bytes: Vec<u8> = serde_json::from_value(file["bytes"].clone())?;
        fs::write(fixture_path(root, &string_field(file, "path")?)?, bytes)?;
    }
    Ok(observed)
}

/// Resolves a relative fixture path under the temporary table directory.
pub(super) fn fixture_path(root: &Path, relative: &str) -> ObserverResult<PathBuf> {
    let path = Path::new(relative);
    if path
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err("physical fixture paths must be relative components".into());
    }
    let path = root.join(path);
    fs::create_dir_all(path.parent().ok_or("missing fixture parent")?)?;
    Ok(path)
}
