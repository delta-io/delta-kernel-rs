//! JSON-lines snapshot observer for the Lean differential harness in `formal/`.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs;
use std::io::{self, BufRead, Write};
use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;

use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::engine::to_json_bytes;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::{DeltaError, Engine, KernelError, Snapshot};
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use url::Url;

#[path = "protocol-observer/change_data.rs"]
mod change_data;
#[path = "protocol-observer/commit_ranges.rs"]
mod commit_ranges;
#[path = "protocol-observer/compaction.rs"]
mod compaction;
#[cfg(feature = "declarative-plans")]
#[path = "protocol-observer/declarative.rs"]
mod declarative;
#[path = "protocol-observer/incremental.rs"]
mod incremental;
#[path = "protocol-observer/physical.rs"]
mod physical;
#[path = "protocol-observer/storage.rs"]
mod storage;
#[path = "protocol-observer/writes.rs"]
mod writes;

type ObserverResult<T> = Result<T, Box<dyn Error>>;

fn main() -> ObserverResult<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let mut output = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let response = match serde_json::from_str(&line?)
            .map_err(Into::into)
            .and_then(|request| observe(request, &runtime))
        {
            Ok(observations) => observations,
            Err(error) => json!({"error": error_observation(error.as_ref())}),
        };
        serde_json::to_writer(&mut output, &response)?;
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}

fn observe(request: Value, runtime: &tokio::runtime::Runtime) -> ObserverResult<Value> {
    if request.get("physicalRead").is_some() {
        return physical::observe(&request, runtime);
    }
    if request.get("writeProgram").is_some() {
        return writes::observe(&request, runtime);
    }
    let check_plans = request.get("declarative").map_or(Ok(false), |value| {
        value.as_bool().ok_or("declarative must be a bool")
    })?;
    #[cfg(not(feature = "declarative-plans"))]
    if check_plans {
        return Err("rebuild protocol-observer with the declarative-plans feature".into());
    }
    let commits = request
        .get("commits")
        .and_then(Value::as_array)
        .ok_or("commits must be an array")?;
    if commits.is_empty() {
        return Err("the harness requires a creation commit".into());
    }
    let batch_size = request.get("batchSize").map_or(Ok(1024), |value| {
        value.as_u64().ok_or("batchSize must be a positive integer")
    })?;
    let batch_size =
        NonZero::new(usize::try_from(batch_size)?).ok_or("batchSize must be a positive integer")?;
    let layout = request
        .get("layout")
        .and_then(Value::as_str)
        .unwrap_or("json");
    if !["json", "checkpoint", "crc", "checkpoint-crc"].contains(&layout) {
        return Err("unknown harness layout".into());
    }
    let has_checkpoint = layout.contains("checkpoint");
    let has_crc = layout.contains("crc");
    let versions = match request.get("versions") {
        None => (0..u64::try_from(commits.len())?).collect::<Vec<_>>(),
        Some(value) => value
            .as_array()
            .ok_or("versions must be an array")?
            .iter()
            .map(|v| v.as_u64().ok_or("versions must be unsigned integers"))
            .collect::<Result<Vec<_>, _>>()?,
    };
    if versions.len() != commits.len()
        || versions.first() != Some(&0)
        || versions.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err("versions must start at zero and strictly increase, one per commit".into());
    }

    let directory = tempfile::tempdir()?;
    if let Some(program) = request.get("changeData") {
        let files = change_data::materialize(program, directory.path())?;
        if program["describeOnly"] == true {
            return Ok(json!({"fileSizes": files}));
        }
    }
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log)?;
    let mut applications = BTreeSet::new();
    let mut domains = BTreeSet::new();
    for (version, commit) in versions.iter().zip(commits) {
        let rows = commit.as_array().ok_or("each commit must be an array")?;
        let mut contents = Vec::new();
        for row in rows {
            serde_json::to_writer(&mut contents, row)?;
            contents.push(b'\n');
            if let Some(app_id) = row.get("txn").and_then(|txn| txn.get("appId")) {
                applications.insert(app_id.as_str().ok_or("appId must be a string")?.to_owned());
            }
            if let Some(domain) = row.get("domainMetadata").and_then(|dm| dm.get("domain")) {
                domains.insert(domain.as_str().ok_or("domain must be a string")?.to_owned());
            }
        }
        if request.get("timeline").is_none() {
            let path = log.join(format!("{version:020}.json"));
            fs::write(&path, contents)?;
            if let Some(timestamp) = request
                .get("commitFileTimestamps")
                .and_then(|times| times.get(*version as usize))
                .and_then(Value::as_u64)
            {
                fs::File::open(path)?.set_modified(
                    std::time::UNIX_EPOCH + std::time::Duration::from_millis(timestamp),
                )?;
            }
        }
    }
    let compacted = request
        .get("compactedCommits")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for range in &compacted {
        let start = range["startVersion"]
            .as_u64()
            .ok_or("missing compaction start")?;
        let end = range["endVersion"]
            .as_u64()
            .ok_or("missing compaction end")?;
        let rows = range["actions"]
            .as_array()
            .ok_or("missing compacted actions")?;
        let mut contents = Vec::new();
        for row in rows {
            serde_json::to_writer(&mut contents, row)?;
            contents.push(b'\n');
        }
        fs::write(
            log.join(format!("{start:020}.{end:020}.compacted.json")),
            contents,
        )?;
    }

    let table_root = Url::from_directory_path(directory.path())
        .map_err(|()| "cannot construct table directory URL")?;
    let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new()))
        .with_batch_size(batch_size)
        .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
            runtime.handle().clone(),
        )))
        .build();
    #[cfg(feature = "declarative-plans")]
    let engine = declarative::PlanEngine::new(
        engine,
        check_plans,
        request
            .get("checkDeclarativeReads")
            .and_then(Value::as_bool)
            .unwrap_or(check_plans),
    );
    let engine = compaction::ReadEngine::new(engine);
    if let Some(program) = request.get("changeData") {
        if let Some(inventory) = request.get("storage") {
            storage::install_inventory(inventory, &log, 0, &mut BTreeSet::new())?;
        }
        return change_data::observe(program, table_root.as_str(), &engine);
    }
    if request.get("timeline").is_some() {
        let observed = incremental::observe_timeline(
            &request,
            &log,
            table_root.as_str(),
            &engine,
            &applications,
            &domains,
        )?;
        return Ok(plan_evidence(observed, &engine));
    }
    if let Some(storage) = request.get("storage") {
        let observed = storage::observe_inventory(
            &request,
            storage,
            &log,
            table_root.as_str(),
            &engine,
            &applications,
            &domains,
        )?;
        return Ok(plan_evidence(observed, &engine));
    }
    // Keep an earlier snapshot so updates must discover newly written checkpoint/CRC files.
    let original = Snapshot::builder_for(table_root.as_str())
        .at_version(0)
        .build(&engine)?;
    let anchor = versions[commits.len() / 2];
    if has_checkpoint {
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(anchor)
            .build(&engine)?;
        let spec = if request.get("sidecars").and_then(Value::as_bool) == Some(true) {
            Some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
                file_actions_per_sidecar_hint: Some(1),
            }))
        } else {
            None
        };
        snapshot.checkpoint(&engine, spec.as_ref())?;
    }
    if has_crc {
        // Build checksums from reconciled checkpoints. Unlike incremental file-stat accounting,
        // this remains valid for histories that update an existing Add's payload or omit sizes.
        let crc_versions = if has_checkpoint {
            vec![anchor, versions[commits.len() - 1]]
        } else {
            vec![0, versions[commits.len() - 1]]
        };
        for version in crc_versions {
            let snapshot = Snapshot::builder_for(table_root.as_str())
                .at_version(version)
                .build(&engine)?;
            write_checksum_from_checkpoint(snapshot, &engine, &log)?;
        }
    }
    if has_checkpoint {
        // Removing the prefix makes the checkpoint necessary for reconstruction.
        for version in versions.iter().take_while(|version| **version < anchor) {
            fs::remove_file(log.join(format!("{version:020}.json")))?;
        }
        for range in &compacted {
            let start = range["startVersion"]
                .as_u64()
                .ok_or("missing compaction start")?;
            let end = range["endVersion"]
                .as_u64()
                .ok_or("missing compaction end")?;
            if start <= anchor {
                fs::remove_file(log.join(format!("{start:020}.{end:020}.compacted.json")))?;
            }
        }
    }
    let mut snapshots = Vec::new();
    let mut incremental_snapshots = Vec::new();
    let mut updated_snapshots = Vec::new();
    let mut crc_replay_snapshots = Vec::new();
    let mut crc_replay_incremental_snapshots = Vec::new();
    let mut crc_replay_updated_snapshots = Vec::new();
    let mut previous = None;
    let mut previous_crc = None;
    let mut crc_resolved_versions = Vec::new();
    for &version in versions
        .iter()
        .filter(|version| !has_checkpoint || **version >= anchor)
    {
        let snapshot = Snapshot::builder_for(table_root.as_str())
            .at_version(version)
            .build(&engine)?;
        if has_checkpoint && snapshot.log_segment().checkpoint_version != Some(anchor) {
            return Err("snapshot did not load the required checkpoint".into());
        }
        if has_crc
            && (version == if has_checkpoint { anchor } else { 0 }
                || version == versions[commits.len() - 1])
            && snapshot.crc_at_version().is_none()
        {
            return Err("snapshot did not load the at-version checksum".into());
        }
        snapshots.push(observe_snapshot(
            snapshot.clone(),
            &engine,
            &applications,
            &domains,
        )?);
        let updated = match previous {
            None => snapshot,
            Some(base) => Snapshot::builder_from(base)
                .at_version(version)
                .build(&engine)?,
        };
        incremental_snapshots.push(observe_snapshot(
            updated.clone(),
            &engine,
            &applications,
            &domains,
        )?);
        previous = Some(updated);
        let updated = Snapshot::builder_from(original.clone())
            .at_version(version)
            .build(&engine)?;
        updated_snapshots.push(observe_snapshot(updated, &engine, &applications, &domains)?);
        if has_crc {
            let fresh = Snapshot::builder_for(table_root.as_str())
                .at_version(version)
                .with_incremental_crc_replay(IncrementalReplay::Unlimited)
                .build(&engine)?;
            if fresh.crc_at_version().is_some() {
                crc_resolved_versions.push(version);
            }
            crc_replay_snapshots.push(observe_snapshot(
                fresh.clone(),
                &engine,
                &applications,
                &domains,
            )?);
            let updated = match previous_crc {
                None => fresh,
                Some(base) => Snapshot::builder_from(base)
                    .at_version(version)
                    .with_incremental_crc_replay(IncrementalReplay::Unlimited)
                    .build(&engine)?,
            };
            crc_replay_incremental_snapshots.push(observe_snapshot(
                updated.clone(),
                &engine,
                &applications,
                &domains,
            )?);
            previous_crc = Some(updated);
            let updated = Snapshot::builder_from(original.clone())
                .at_version(version)
                .with_incremental_crc_replay(IncrementalReplay::Unlimited)
                .build(&engine)?;
            crc_replay_updated_snapshots.push(observe_snapshot(
                updated,
                &engine,
                &applications,
                &domains,
            )?);
        }
    }
    let latest = Snapshot::builder_for(table_root.as_str()).build(&engine)?;
    let observed = json!({
        "snapshots": snapshots,
        "incrementalSnapshots": incremental_snapshots,
        "updatedSnapshots": updated_snapshots,
        "latestSnapshot": observe_snapshot(latest, &engine, &applications, &domains)?,
        "crcReplaySnapshots": crc_replay_snapshots,
        "crcReplayIncrementalSnapshots": crc_replay_incremental_snapshots,
        "crcReplayUpdatedSnapshots": crc_replay_updated_snapshots,
        "coverage": {"layout": layout,
            "checkpointVersion": if has_checkpoint { Some(anchor) } else { None },
            "crcResolvedVersions": crc_resolved_versions},
    });
    Ok(plan_evidence(observed, &engine))
}

fn plan_evidence(observed: Value, _engine: &dyn Engine) -> Value {
    #[cfg(feature = "declarative-plans")]
    {
        declarative::evidence(observed, _engine)
    }
    #[cfg(not(feature = "declarative-plans"))]
    {
        observed
    }
}

fn write_checksum_from_checkpoint(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    log: &Path,
) -> ObserverResult<()> {
    let path = snapshot
        .clone()
        .create_checkpoint_writer(engine)?
        .checkpoint_path()?
        .to_file_path()
        .map_err(|()| "checkpoint is not a local path")?;
    let existed = path.exists();
    let hint_path = log.join("_last_checkpoint");
    let hint = if hint_path.exists() {
        Some(fs::read(&hint_path)?)
    } else {
        None
    };
    let (_, checkpointed) = snapshot.checkpoint(engine, None)?;
    checkpointed.write_checksum(engine)?;
    if !existed {
        fs::remove_file(path)?;
        if let Some(hint) = hint {
            fs::write(hint_path, hint)?;
        } else {
            fs::remove_file(hint_path)?;
        }
    }
    Ok(())
}

fn error_observation(mut error: &(dyn Error + 'static)) -> Value {
    let message = error.to_string();
    loop {
        // The transparent envelope's source skips the contained error's typed identity.
        if let Some(envelope) = error.downcast_ref::<delta_kernel::Error>() {
            match envelope {
                delta_kernel::Error::Delta(delta) => error = delta,
                delta_kernel::Error::Kernel(kernel) => error = kernel,
                _ => {}
            }
        }
        if let Some(delta) = error.downcast_ref::<DeltaError>() {
            let parameters: BTreeMap<_, _> = delta
                .parameters()
                .iter()
                .map(|parameter| (parameter.name(), parameter.value()))
                .collect();
            return json!({"kind": "delta", "code": delta.name(), "sqlState": delta.sql_state(),
                "parameters": parameters, "message": message});
        }
        if let Some(kernel) = error.downcast_ref::<KernelError>() {
            if let KernelError::UnpublishedVersion(version) = kernel {
                return json!({"kind": "kernel", "code": "UnpublishedVersion", "sqlState": null,
                    "parameters": {"version": version}, "message": message});
            }
            let (reason, code, parameters) = match kernel {
                KernelError::MissingVersion(version) => (
                    "nonContiguousVersions",
                    "MissingVersion",
                    json!({"missingVersion": version}),
                ),
                KernelError::MissingMetadata => ("missingMetadata", "MissingMetadata", json!({})),
                KernelError::MissingProtocol => ("missingProtocol", "MissingProtocol", json!({})),
                KernelError::MissingMetadataAndProtocol => (
                    "missingMetadataAndProtocol",
                    "MissingMetadataAndProtocol",
                    json!({}),
                ),
                _ => ("unclassified", "Unclassified", json!({})),
            };
            if code != "Unclassified" || kernel.source().is_none() {
                return json!({"kind": "protocol", "code": reason, "sqlState": null,
                    "parameters": parameters, "message": message,
                    "reportedError": {"kind": "kernel", "code": code, "sqlState": null}});
            }
        }
        match error.source() {
            Some(source) => error = source,
            None => return json!({"kind": "observer", "message": message}),
        }
    }
}

fn observe_snapshot(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
) -> ObserverResult<Value> {
    observe_snapshot_fields(snapshot, engine, applications, domains, true)
}

fn observe_read_snapshot(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
) -> ObserverResult<Value> {
    observe_snapshot_fields(snapshot, engine, applications, domains, false)
}

fn observe_snapshot_fields(
    snapshot: Arc<Snapshot>,
    engine: &dyn Engine,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
    reconcile_checkpoint: bool,
) -> ObserverResult<Value> {
    let configuration = snapshot.table_configuration();
    let protocol = protocol_observation(&serde_json::to_value(configuration.protocol())?);
    let metadata = metadata_observation(&serde_json::to_value(configuration.metadata())?)?;

    let scan = snapshot.clone().scan_builder().build()?;
    let scan_rows = json_rows(&to_json_bytes(
        scan.scan_metadata(engine)?
            .map(|batch| Ok(batch?.scan_files)),
    )?)?;
    let active_files = scan_rows
        .iter()
        .map(|row| file_observation(row, &snapshot))
        .collect::<ObserverResult<Vec<_>>>()?;
    #[cfg(feature = "declarative-plans")]
    let active_files = match declarative::live_files(&snapshot, engine)? {
        Some(planned) => {
            if sorted_values(&planned) != sorted_values(&active_files) {
                return Err(format!(
                    "declarative live files disagree with imperative scan: planned={planned:?}; \
                     imperative={active_files:?}"
                )
                .into());
            }
            planned
        }
        None => active_files,
    };
    let num_files = u64::try_from(active_files.len())?;
    let table_size_bytes = active_files.iter().try_fold(0_u64, |total, file| {
        total
            .checked_add(
                file["size"]
                    .as_u64()
                    .ok_or("file size must be nonnegative")?,
            )
            .ok_or("table size overflow")
    })?;
    if let Some(stats) = snapshot.get_file_stats_if_present()
        && (u64::try_from(stats.num_files())? != num_files
            || u64::try_from(stats.table_size_bytes())? != table_size_bytes)
    {
        return Err(format!(
            "CRC file metrics disagree with reconciled live files: CRC reports {} files and {} \
             bytes; replay has {num_files} files and {table_size_bytes} bytes",
            stats.num_files(),
            stats.table_size_bytes(),
        )
        .into());
    }

    // Unpublished ratified snapshots are readable but cannot create checkpoint writers.
    let checkpoint_rows = if reconcile_checkpoint {
        let writer = snapshot.clone().create_checkpoint_writer(engine)?;
        json_rows(&to_json_bytes(writer.checkpoint_data(engine)?)?)?
    } else {
        Vec::new()
    };
    let mut checkpoint_files = Vec::new();
    let mut tombstones = Vec::new();
    let mut checkpoint_transactions = BTreeMap::new();
    let mut checkpoint_domains = BTreeMap::new();
    for row in checkpoint_rows {
        if let Some(add) = non_null_field(&row, "add") {
            checkpoint_files.push(file_observation(add, &snapshot)?);
        }
        if let Some(remove) = non_null_field(&row, "remove") {
            tombstones.push(json!({
                "path": remove.get("path"), "dvId": dv_identity(remove, &snapshot)?,
                "deletionTimestamp": remove.get("deletionTimestamp"),
            }));
        }
        if let Some(txn) = non_null_field(&row, "txn") {
            let app_id = string_field(txn, "appId")?;
            if !applications.contains(&app_id)
                || checkpoint_transactions
                    .insert(app_id, txn["version"].clone())
                    .is_some()
            {
                return Err("unexpected or duplicate reconciled transaction".into());
            }
        }
        if let Some(domain) = non_null_field(&row, "domainMetadata") {
            let name = string_field(domain, "domain")?;
            if !domains.contains(&name)
                || checkpoint_domains
                    .insert(name, domain["configuration"].clone())
                    .is_some()
            {
                return Err("unexpected or duplicate reconciled domain".into());
            }
        }
    }
    if reconcile_checkpoint && sorted_values(&active_files) != sorted_values(&checkpoint_files) {
        return Err("scan and checkpoint reconciliation disagree on live files".into());
    }

    let reader = snapshot.reader();
    let mut transactions = BTreeMap::new();
    for app_id in applications {
        let actual = serde_json::to_value(reader.get_app_id_version(app_id, engine)?)?;
        let reconciled = checkpoint_transactions.get(app_id).unwrap_or(&Value::Null);
        if reconcile_checkpoint && actual != *reconciled {
            return Err(
                format!("transaction getter and reconciliation disagree for {app_id}").into(),
            );
        }
        transactions.insert(app_id, actual);
    }
    let mut domain_values = BTreeMap::new();
    for domain in domains {
        let actual = serde_json::to_value(reader.get_domain_metadata(domain, engine)?)?;
        let reconciled = checkpoint_domains.get(domain).unwrap_or(&Value::Null);
        if reconcile_checkpoint && actual != *reconciled {
            return Err(format!("domain getter and reconciliation disagree for {domain}").into());
        }
        domain_values.insert(domain, actual);
    }
    let mut result = json!({
        "version": snapshot.version(), "protocol": protocol, "metadata": metadata,
        "activeFiles": active_files, "tombstones": tombstones,
        "fileMetrics": {"numFiles": num_files, "tableSizeBytes": table_size_bytes},
        "transactions": transactions, "domains": domain_values,
    });
    if !reconcile_checkpoint {
        result
            .as_object_mut()
            .ok_or("invalid snapshot observation")?
            .remove("tombstones");
    }
    Ok(result)
}

fn protocol_observation(protocol: &Value) -> Value {
    json!({
        "minReaderVersion": protocol.get("minReaderVersion"),
        "minWriterVersion": protocol.get("minWriterVersion"),
        "readerFeatures": protocol.get("readerFeatures"),
        "writerFeatures": protocol.get("writerFeatures"),
    })
}

fn metadata_observation(metadata: &Value) -> ObserverResult<Value> {
    let mut result = serde_json::Map::new();
    for field in [
        "id",
        "name",
        "description",
        "format",
        "partitionColumns",
        "configuration",
        "createdTime",
    ] {
        result.insert(
            field.to_owned(),
            metadata.get(field).cloned().unwrap_or(Value::Null),
        );
    }
    result.insert(
        "schema".into(),
        serde_json::from_str(&string_field(metadata, "schemaString")?)?,
    );
    Ok(Value::Object(result))
}

fn file_observation(file: &Value, snapshot: &Snapshot) -> ObserverResult<Value> {
    let stats = match non_null_field(file, "stats") {
        None => Value::Null,
        Some(encoded) => serde_json::from_str(encoded.as_str().ok_or("stats must be a string")?)?,
    };
    let partitions = file.get("partitionValues").or_else(|| {
        file.get("fileConstantValues")
            .and_then(|values| values.get("partitionValues"))
    });
    Ok(json!({
        "path": file.get("path"), "dvId": dv_identity(file, snapshot)?,
        "size": file.get("size"), "modificationTime": file.get("modificationTime"),
        "partitionValues": partitions, "stats": stats,
    }))
}

fn dv_identity(action: &Value, snapshot: &Snapshot) -> ObserverResult<Option<String>> {
    non_null_field(action, "deletionVector")
        .map(|value| {
            let descriptor: DeletionVectorDescriptor = serde_json::from_value(value.clone())?;
            Ok(descriptor.unique_id_for(snapshot)?)
        })
        .transpose()
}

fn non_null_field<'a>(value: &'a Value, field: &str) -> Option<&'a Value> {
    value.get(field).filter(|value| !value.is_null())
}

fn string_field(value: &Value, field: &str) -> ObserverResult<String> {
    Ok(value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{field} must be a string"))?
        .to_owned())
}

fn json_rows(bytes: &[u8]) -> ObserverResult<Vec<Value>> {
    std::str::from_utf8(bytes)?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(Into::into))
        .collect()
}

fn sorted_values(values: &[Value]) -> Vec<String> {
    let mut sorted: Vec<_> = values.iter().map(Value::to_string).collect();
    sorted.sort();
    sorted
}

#[cfg(test)]
mod tests {
    use std::io;

    use delta_kernel::{DeltaError, Error, KernelError};
    use serde_json::json;

    use super::error_observation;

    #[rstest::rstest]
    #[case(KernelError::MissingMetadata, "missingMetadata", "MissingMetadata")]
    #[case(KernelError::MissingProtocol, "missingProtocol", "MissingProtocol")]
    #[case(
        KernelError::MissingMetadataAndProtocol,
        "missingMetadataAndProtocol",
        "MissingMetadataAndProtocol"
    )]
    fn wrapped_kernel_error_preserves_rejection_reason(
        #[case] error: KernelError,
        #[case] reason: &str,
        #[case] reported_code: &str,
    ) {
        let direct = error_observation(&error);
        let wrapped = error_observation(&Error::Kernel(error));
        assert_eq!(wrapped, direct);
        assert_eq!(wrapped["kind"], "protocol");
        assert_eq!(wrapped["code"], reason);
        assert_eq!(wrapped["reportedError"]["code"], reported_code);
    }

    #[test]
    fn wrapped_delta_error_preserves_catalog_identity_before_its_source() {
        let delta = DeltaError::path_does_not_exist(
            "file:///missing/",
            Some(Box::new(io::Error::from(io::ErrorKind::NotFound))),
        );
        let direct = error_observation(&delta);
        let wrapped = error_observation(&Error::Delta(delta));
        assert_eq!(wrapped, direct);
        assert_eq!(wrapped["kind"], "delta");
        assert_eq!(wrapped["code"], "DELTA_PATH_DOES_NOT_EXIST");
        assert_eq!(wrapped["sqlState"], "42K03");
        assert_eq!(wrapped["parameters"], json!({"path": "file:///missing/"}));
    }
}
