//! Public-API write traces with physical nullable-long rows and independent replay observations.
//!
//! This adapter records actual emitted actions. Protocol acceptance and requested-row expectations
//! live in the independent Lean/Python harness; these APIs do not define the specification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use delta_kernel::arrow::array::{Array, Int64Array};
use delta_kernel::arrow::json::LineDelimitedWriter;
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::to_json_bytes;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{Engine, Snapshot};
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use test_utils::read_all_actions_from_commit;
use url::Url;

use super::{
    ObserverResult, compaction, error_observation, json_rows, observe_snapshot, string_field,
};

/// Executes a local write program and records every successful version plus typed rejections.
///
/// Physical files and tables are temporary. SQL and unsupported feature semantics are not
/// inferred here. Each trace uses a nullable long column, allowing actual row comparisons.
pub(super) fn observe(request: &Value, runtime: &tokio::runtime::Runtime) -> ObserverResult<Value> {
    let program = request.get("writeProgram").ok_or("missing writeProgram")?;
    let batch_size = request.get("batchSize").map_or(Ok(1024), |value| {
        value.as_u64().ok_or("batchSize must be positive")
    })?;
    let batch_size =
        NonZero::new(usize::try_from(batch_size)?).ok_or("batchSize must be positive")?;
    let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
        .with_batch_size(batch_size)
        .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
            runtime.handle().clone(),
        )))
        .build();
    #[cfg(feature = "declarative-plans")]
    let engine = super::declarative::PlanEngine::new(
        engine,
        request.get("declarative").and_then(Value::as_bool) == Some(true),
        true,
    );
    let engine = Arc::new(compaction::ReadEngine::new(engine));
    let directory = tempfile::tempdir()?;
    let root = Url::from_directory_path(directory.path()).map_err(|()| "invalid table path")?;
    let properties: BTreeMap<String, String> = program
        .get("properties")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()?
        .unwrap_or_default();
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        "id",
        DataType::LONG,
    )])?);
    let create_started = wall_time()?;
    let transaction = create_table(root.as_str(), schema, "protocol-conformance", true)
        .with_table_properties(properties)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    let committed = transaction.commit(engine.as_ref())?.unwrap_committed();
    let create_finished = wall_time()?;
    let mut snapshot = committed
        .post_commit_snapshot()
        .cloned()
        .ok_or("no create snapshot")?;
    let original = snapshot.clone();
    let mut applications = BTreeSet::new();
    let mut domains = BTreeSet::new();
    let steps = program
        .get("steps")
        .and_then(Value::as_array)
        .ok_or("steps must be an array")?;
    for step in steps {
        if let Some(txn) = step.get("transaction") {
            applications.insert(string_field(txn, "appId")?);
        }
        for domain in step
            .get("domains")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            domains.insert(string_field(domain, "name")?);
        }
    }
    let mut commits = vec![read_commit(&root, 0)?];
    let mut probes = vec![probe(
        snapshot.clone(),
        engine.clone(),
        &applications,
        &domains,
    )?];
    let mut outcomes = Vec::new();
    let mut checkpoints = Vec::new();
    let mut compactions = Vec::new();
    let mut write_bases = Vec::new();
    let mut immutable_compactions = BTreeMap::new();
    let mut physical_files = BTreeMap::new();
    let mut immutable_commits = BTreeMap::new();
    let log = directory.path().join("_delta_log");
    immutable_commits.insert(0_u64, fs::read(log.join("00000000000000000000.json"))?);

    for (index, step) in steps.iter().enumerate() {
        compaction::take_reads(engine.as_ref())?;
        if let Some(ranges) = step.get("compactions") {
            let generated = compaction::write_ranges(
                &json!({"writeCompactions": ranges}),
                root.as_str(),
                engine.as_ref(),
            )?;
            for output in &generated {
                if output.get("error").is_none() {
                    let start = output["startVersion"].as_u64().ok_or("bad start version")?;
                    let end = output["endVersion"].as_u64().ok_or("bad end version")?;
                    let path = log.join(format!("{start:020}.{end:020}.compacted.json"));
                    let bytes = fs::read(&path)?;
                    if immutable_compactions.insert(path, bytes).is_some() {
                        return Err("compaction overwrote an existing range".into());
                    }
                }
            }
            compactions.push(json!({"step": index, "beforeVersion": snapshot.version(),
                "outputs": generated}));
            // The next transaction starts from a newly discovered, compacted log segment.
            snapshot = Snapshot::builder_for(root.as_str()).build(engine.as_ref())?;
            write_bases.push(json!({"step": index,
                "probe": probe(snapshot.clone(), engine.clone(), &applications, &domains)?}));
        }
        let prior = snapshot.clone();
        let kind = string_field(step, "kind")?;
        let data_change = step.get("dataChange").map_or(Ok(true), |value| {
            value.as_bool().ok_or("dataChange must be a bool")
        })?;
        let operation = if kind == "rearrange" {
            UpdateTableOperation::Optimize
        } else if kind == "delete-all" {
            UpdateTableOperation::Delete
        } else {
            UpdateTableOperation::Write
        };
        let started = wall_time()?;
        let attempt = (|| -> ObserverResult<_> {
            let mut builder =
                snapshot
                    .clone()
                    .update_table(operation, "protocol-conformance", data_change);
            if let Some(txn) = step.get("transaction") {
                builder = builder.with_transaction_id(
                    string_field(txn, "appId")?,
                    txn.get("version")
                        .and_then(Value::as_i64)
                        .ok_or("bad txn version")?,
                );
            }
            for domain in step
                .get("domains")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let name = string_field(domain, "name")?;
                builder = if domain.get("removed").and_then(Value::as_bool) == Some(true) {
                    builder.with_domain_metadata_removed(name)
                } else {
                    builder.with_domain_metadata(name, string_field(domain, "configuration")?)
                };
            }
            let mut txn = builder.build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
            if matches!(kind.as_str(), "delete-all" | "replace-all" | "rearrange") {
                let scan = snapshot.clone().scan_builder().build()?;
                for metadata in scan.scan_metadata(engine.as_ref())? {
                    txn.remove_files(metadata?.scan_files);
                }
            } else if !["append", "empty"].contains(&kind.as_str()) {
                return Err("unknown write-program kind".into());
            }
            if matches!(kind.as_str(), "append" | "replace-all" | "rearrange") {
                let rows: Vec<Option<i64>> =
                    serde_json::from_value(step.get("rows").ok_or("missing write rows")?.clone())?;
                let arrow_schema = Arc::new(delta_kernel::arrow::datatypes::Schema::new(vec![
                    delta_kernel::arrow::datatypes::Field::new(
                        "id",
                        delta_kernel::arrow::datatypes::DataType::Int64,
                        true,
                    ),
                ]));
                let batch =
                    RecordBatch::try_new(arrow_schema, vec![Arc::new(Int64Array::from(rows))])?;
                let state = txn.write_state()?;
                let context = state.write_context_builder().build()?;
                let data_engine = engine.inner();
                #[cfg(feature = "declarative-plans")]
                let data_engine = data_engine.inner();
                let added = runtime
                    .block_on(data_engine.write_parquet(&ArrowEngineData::new(batch), &context))?;
                txn.add_files(added);
            }
            Ok(txn.commit(engine.as_ref())?.unwrap_committed())
        })();
        let finished = wall_time()?;
        match attempt {
            Err(error) => {
                outcomes.push(json!({"step": index, "committed": false,
                    "error": error_observation(error.as_ref()), "version": snapshot.version(),
                    "started": started, "finished": finished}));
            }
            Ok(committed) => {
                snapshot = committed
                    .post_commit_snapshot()
                    .cloned()
                    .ok_or("no write snapshot")?;
                let version = snapshot.version();
                let actions = read_commit(&root, version)?;
                for action in &actions {
                    if let Some(add) = action.get("add") {
                        let path = string_field(add, "path")?;
                        let physical = directory.path().join(&path);
                        let bytes = fs::read(&physical)?;
                        if let Some((original_bytes, _)) = physical_files.get(&path) {
                            if *original_bytes != bytes {
                                return Err(
                                    "write overwrote an immutable physical data file".into()
                                );
                            }
                        } else {
                            let rows = physical_rows(&physical)?;
                            physical_files.insert(path, (bytes, rows));
                        }
                    }
                }
                commits.push(actions);
                immutable_commits
                    .insert(version, fs::read(log.join(format!("{version:020}.json")))?);
                outcomes.push(json!({"step": index, "committed": true, "version": version,
                    "started": started, "finished": finished}));
                if step.get("checkpoint").and_then(Value::as_bool) == Some(true) {
                    // Decode the actual persisted artifact, independently of snapshot replay.
                    let v2 = step.get("checkpointSpec").and_then(Value::as_str) == Some("v2");
                    let spec = if v2 {
                        CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
                            file_actions_per_sidecar_hint: Some(1),
                        })
                    } else {
                        CheckpointSpec::V1
                    };
                    let (_, updated) = snapshot.checkpoint(engine.as_ref(), Some(&spec))?;
                    snapshot = updated;
                    checkpoints.push(observe_checkpoint(&log, version, v2)?);
                }
                if step.get("checksum").and_then(Value::as_bool) == Some(true) {
                    let (_, updated) = snapshot.write_checksum(engine.as_ref())?;
                    snapshot = updated;
                }
            }
        }
        let version = snapshot.version();
        let cold = Snapshot::builder_for(root.as_str())
            .at_version(version)
            .build(engine.as_ref())?;
        let latest = Snapshot::builder_for(root.as_str()).build(engine.as_ref())?;
        let incremental = Snapshot::builder_from(prior)
            .at_version(version)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(engine.as_ref())?;
        let original_base = Snapshot::builder_from(original.clone())
            .at_version(version)
            .with_incremental_crc_replay(IncrementalReplay::Unlimited)
            .build(engine.as_ref())?;
        probes.push(json!({
            "postCommit": probe(snapshot.clone(), engine.clone(), &applications, &domains)?,
            "cold": probe(cold, engine.clone(), &applications, &domains)?,
            "latest": probe(latest, engine.clone(), &applications, &domains)?,
            "incremental": probe(incremental, engine.clone(), &applications, &domains)?,
            "originalBase": probe(original_base, engine.clone(), &applications, &domains)?,
        }));
        for (path, (bytes, _)) in &physical_files {
            if fs::read(directory.path().join(path))? != *bytes {
                return Err("write modified a previously persisted physical file".into());
            }
        }
        for (prior_version, bytes) in &immutable_commits {
            if fs::read(log.join(format!("{prior_version:020}.json")))? != *bytes {
                return Err("write overwrote an existing atomic log entry".into());
            }
        }
        for (path, bytes) in &immutable_compactions {
            if fs::read(path)? != *bytes {
                return Err("write modified a persisted log compaction".into());
            }
        }
    }
    let mut historical = Vec::new();
    for version in 0..=snapshot.version() {
        let past = Snapshot::builder_for(root.as_str())
            .at_version(version)
            .build(engine.as_ref())?;
        historical.push(probe(past, engine.clone(), &applications, &domains)?);
    }
    let physical = physical_files
        .into_iter()
        .map(|(path, (bytes, rows))| json!({"path": path, "size": bytes.len(), "rows": rows}))
        .collect::<Vec<_>>();
    let mut checksums = Vec::new();
    for version in 0..=snapshot.version() {
        let path = log.join(format!("{version:020}.crc"));
        if path.exists() {
            let contents: Value = serde_json::from_slice(&fs::read(path)?)?;
            checksums.push(json!({"version": version, "contents": contents}));
        }
    }
    Ok(
        json!({"commits": commits, "outcomes": outcomes, "probes": probes,
              "historical": historical, "physicalFiles": physical, "checksums": checksums,
              "checkpoints": checkpoints,
              "compactions": compactions, "writeBases": write_bases,
              "creationClock": {"started": create_started, "finished": create_finished}}),
    )
}

fn read_commit(root: &Url, version: u64) -> ObserverResult<Vec<Value>> {
    Ok(read_all_actions_from_commit(root, version)?)
}

fn wall_time() -> ObserverResult<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

fn physical_rows(path: &Path) -> ObserverResult<Vec<Option<i64>>> {
    let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch?;
        let column = batch
            .column_by_name("id")
            .and_then(|value| value.as_any().downcast_ref::<Int64Array>())
            .ok_or("physical fixture must have a long id column")?;
        rows.extend(
            (0..column.len()).map(|index| (!column.is_null(index)).then(|| column.value(index))),
        );
    }
    Ok(rows)
}

fn checkpoint_rows(path: &Path) -> ObserverResult<Vec<Value>> {
    let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut writer = LineDelimitedWriter::new(Vec::new());
    for batch in batches {
        writer.write(&batch?)?;
    }
    writer.finish()?;
    json_rows(&writer.into_inner())
}

fn observe_checkpoint(log: &Path, version: u64, v2: bool) -> ObserverResult<Value> {
    if !v2 {
        let actions = checkpoint_rows(&log.join(format!("{version:020}.checkpoint.parquet")))?;
        return Ok(json!({"version": version, "spec": "v1", "parts": [actions]}));
    }
    let prefix = format!("{version:020}.checkpoint.");
    let paths = fs::read_dir(log)?
        .map(|entry| Ok(entry?.path()))
        .collect::<ObserverResult<Vec<_>>>()?;
    let path = paths
        .iter()
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    name.starts_with(&prefix)
                        && (name.ends_with(".json") || name.ends_with(".parquet"))
                })
        })
        .ok_or("missing produced V2 checkpoint")?;
    let mut main = Vec::new();
    let mut metadata_versions = Vec::new();
    let mut sidecars = Vec::new();
    let rows = if path
        .extension()
        .is_some_and(|extension| extension == "json")
    {
        json_rows(&fs::read(path)?)?
    } else {
        checkpoint_rows(path)?
    };
    for row in rows {
        if let Some(metadata) = row.get("checkpointMetadata") {
            metadata_versions.push(metadata["version"].clone());
        } else if let Some(sidecar) = row.get("sidecar") {
            let path = log.join("_sidecars").join(string_field(sidecar, "path")?);
            sidecars.push(checkpoint_rows(&path)?);
        } else {
            main.push(row);
        }
    }
    Ok(json!({"version": version, "spec": "v2", "parts": [main],
        "metadataVersions": metadata_versions, "sidecars": sidecars}))
}

fn probe(
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn Engine>,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
) -> ObserverResult<Value> {
    let observation = observe_snapshot(snapshot.clone(), engine.as_ref(), applications, domains)?;
    let scan = snapshot.scan_builder().build()?;
    let data = scan
        .execute(engine.clone())?
        .map(|batch| batch.map(FilteredEngineData::with_all_rows_selected));
    let rows = json_rows(&to_json_bytes(data)?)?
        .into_iter()
        .map(|row| {
            // The JSON encoder omits NULL cells; the physical fixture schema fixes this field.
            Ok(row.get("id").cloned().unwrap_or(Value::Null))
        })
        .collect::<ObserverResult<Vec<_>>>()?;
    Ok(json!({"snapshot": observation, "rows": rows,
        "jsonReads": compaction::take_reads(engine.as_ref())?}))
}
