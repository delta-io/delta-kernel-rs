//! Retains actual snapshots while publishing an evolving protocol history and maintenance files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use delta_kernel::snapshot::{ChecksumWriteResult, IncrementalReplay, SnapshotRef};
use delta_kernel::{Engine, LogPath, Snapshot};
use serde_json::{Value, json};
use url::Url;

use super::{
    ObserverResult, error_observation, observe_read_snapshot, observe_snapshot, storage,
    string_field,
};

/// Executes ordered publication stages, branching updates from snapshots loaded in earlier stages.
pub(super) fn observe_timeline(
    request: &Value,
    log: &Path,
    table_root: &str,
    engine: &dyn Engine,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
) -> ObserverResult<Value> {
    let commits = request["commits"].as_array().ok_or("missing commits")?;
    let stages = request["timeline"].as_array().ok_or("missing timeline")?;
    let mut published_count = 0;
    let mut installed_checkpoints: Vec<(Value, Vec<PathBuf>, bool)> = Vec::new();
    let mut installed_checksums = BTreeMap::new();
    let mut active_checksums = BTreeSet::new();
    let mut known_checksums = BTreeSet::new();
    let mut snapshots: BTreeMap<String, SnapshotRef> = BTreeMap::new();
    let mut known_published = BTreeSet::new();
    let mut known_staged = BTreeSet::new();
    let mut results = Vec::new();
    for stage in stages {
        let published_through = stage["publishedThrough"]
            .as_u64()
            .ok_or("missing publishedThrough")?;
        let through = usize::try_from(
            published_through.max(
                stage
                    .get("ratifiedThrough")
                    .and_then(Value::as_u64)
                    .unwrap_or(published_through),
            ),
        )?;
        if through >= commits.len() || through + 1 < published_count {
            return Err("timeline must publish a growing history prefix".into());
        }
        let inventory = &stage["storage"];
        for version in inventory["commitVersions"]
            .as_array()
            .ok_or("missing commitVersions")?
        {
            let version = usize::try_from(version.as_u64().ok_or("invalid published version")?)?;
            if known_published.insert(version) {
                write_commit(
                    &log.join(format!("{version:020}.json")),
                    version,
                    commits
                        .get(version)
                        .and_then(Value::as_array)
                        .ok_or("invalid commit")?,
                )?;
            }
        }
        if let Some(versions) = inventory.get("stagedVersions").and_then(Value::as_array) {
            fs::create_dir_all(log.join("_staged_commits"))?;
            for version in versions {
                let version = usize::try_from(version.as_u64().ok_or("invalid staged version")?)?;
                if known_staged.insert(version) {
                    write_commit(
                        &log.join("_staged_commits")
                            .join(staged_filename(version as u64)),
                        version,
                        commits
                            .get(version)
                            .and_then(Value::as_array)
                            .ok_or("invalid staged commit")?,
                    )?;
                }
            }
        }
        published_count = through + 1;
        let checkpoints = inventory["checkpoints"]
            .as_array()
            .ok_or("missing checkpoints")?;
        let mut removed_artifacts = Vec::new();
        for checkpoint in checkpoints {
            if let Some((_, _, active)) = installed_checkpoints
                .iter()
                .find(|(prior, _, _)| prior == checkpoint)
            {
                if !active {
                    return Err("timeline cannot resurrect a deleted checkpoint".into());
                }
            } else {
                let files =
                    storage::materialize_checkpoint(log, installed_checkpoints.len(), checkpoint)?;
                installed_checkpoints.push((checkpoint.clone(), files, true));
            }
        }
        for (checkpoint, files, active) in &mut installed_checkpoints {
            if *active && !checkpoints.contains(checkpoint) {
                for path in files {
                    fs::remove_file(&*path)?;
                    removed_artifacts.push(path.strip_prefix(log)?.to_string_lossy().into_owned());
                }
                *active = false;
            }
        }
        let checksums = inventory["checksums"]
            .as_array()
            .ok_or("missing checksums")?;
        let mut retained_checksums = BTreeSet::new();
        for checksum in checksums {
            let version = checksum["version"].as_u64().ok_or("missing CRC version")?;
            if installed_checksums
                .get(&version)
                .is_some_and(|prior| prior != checksum)
            {
                return Err("timeline cannot overwrite an installed CRC".into());
            }
            if installed_checksums.contains_key(&version) && !active_checksums.contains(&version) {
                return Err("timeline cannot resurrect a deleted CRC".into());
            }
            installed_checksums.insert(version, checksum.clone());
            retained_checksums.insert(version);
        }
        for version in active_checksums.difference(&retained_checksums) {
            let name = format!("{version:020}.crc");
            fs::remove_file(log.join(&name))?;
            removed_artifacts.push(name);
        }
        active_checksums = retained_checksums;
        storage::install_inventory(inventory, log, checkpoints.len(), &mut known_checksums)?;
        let queries = stage["loads"].as_array().ok_or("missing stage loads")?;
        let mut loads = Vec::new();
        for query in queries {
            let id = string_field(query, "id")?;
            if snapshots.contains_key(&id) {
                return Err("duplicate timeline snapshot id".into());
            }
            let base_id = query.get("baseId").and_then(Value::as_str);
            let base = base_id
                .map(|id| snapshots.get(id).cloned().ok_or("unknown baseId"))
                .transpose()?;
            let base_version = base.as_ref().map(|snapshot| snapshot.version());
            let replay = match query.get("crcReplay") {
                None | Some(Value::Null) | Some(Value::Bool(false)) => IncrementalReplay::Disabled,
                Some(Value::Bool(true)) => IncrementalReplay::Unlimited,
                Some(value) => IncrementalReplay::UpToCommits(
                    value.as_u64().ok_or("invalid CRC replay budget")?,
                ),
            };
            let target = query.get("targetVersion").and_then(Value::as_u64);
            let max_catalog_version = query.get("maxCatalogVersion").and_then(Value::as_u64);
            let tail = log_tail(query, log, table_root)?;
            let snapshot = match base {
                Some(base) => {
                    let mut builder = Snapshot::builder_from(base)
                        .with_incremental_crc_replay(replay)
                        .with_log_tail(tail);
                    if let Some(bound) = max_catalog_version {
                        builder = builder.with_max_catalog_version(bound);
                    }
                    if query.get("skipCheckpoints").and_then(Value::as_bool) == Some(true) {
                        builder = builder.skip_new_checkpoints();
                    }
                    match target {
                        Some(target) => builder.at_version(target).build(engine),
                        None => builder.build(engine),
                    }
                }
                None => {
                    let mut builder = Snapshot::builder_for(table_root)
                        .with_incremental_crc_replay(replay)
                        .with_log_tail(tail);
                    if let Some(bound) = max_catalog_version {
                        builder = builder.with_max_catalog_version(bound);
                    }
                    match target {
                        Some(target) => builder.at_version(target).build(engine),
                        None => builder.build(engine),
                    }
                }
            };
            let build_succeeded = snapshot.is_ok();
            let mut build_details = json!({});
            let outcome = match snapshot {
                Ok(mut snapshot) => {
                    build_details["isBuiltAsLatest"] = json!(snapshot.is_built_as_latest());
                    if query.get("writeChecksum").and_then(Value::as_bool) == Some(true) {
                        match snapshot.write_checksum(engine) {
                            Ok((result, updated)) => {
                                build_details["checksumWriteResult"] = json!(match result {
                                    ChecksumWriteResult::Written => "written",
                                    ChecksumWriteResult::AlreadyExists => "alreadyExists",
                                });
                                let path = log.join(format!("{:020}.crc", snapshot.version()));
                                build_details["writtenChecksum"] =
                                    serde_json::from_slice(&fs::read(path)?)?;
                                known_checksums.insert(snapshot.version());
                                snapshot = updated;
                            }
                            Err(error) => {
                                build_details["checksumWriteError"] = error_observation(&error);
                            }
                        }
                    }
                    if query.get("checkCheckpoint").and_then(Value::as_bool) == Some(true) {
                        match snapshot.clone().create_checkpoint_writer(engine) {
                            Ok(_) => build_details["checkpointAllowed"] = json!(true),
                            Err(error) => {
                                build_details["checkpointAllowed"] = json!(false);
                                build_details["checkpointError"] = error_observation(&error);
                            }
                        }
                    }
                    let observe =
                        if request.get("readerOnly").and_then(Value::as_bool) == Some(true) {
                            observe_read_snapshot
                        } else {
                            observe_snapshot
                        };
                    observe(snapshot.clone(), engine, applications, domains).map(|observed| {
                        let outcome = json!({
                            "snapshot": observed,
                            "checkpointVersion": snapshot.log_segment().checkpoint_version,
                            "hasChecksum": snapshot.crc_at_version().is_some(),
                        });
                        snapshots.insert(id.to_owned(), snapshot);
                        outcome
                    })
                }
                Err(error) => Err(error.into()),
            };
            let outcome = match outcome {
                Ok(value) => value,
                Err(error) => json!({"error": error_observation(error.as_ref())}),
            };
            let mut result = outcome.as_object().ok_or("invalid load outcome")?.clone();
            result.insert("id".into(), json!(id));
            result.insert("baseId".into(), json!(base_id));
            result.insert("baseVersion".into(), json!(base_version));
            result.insert("buildSucceeded".into(), json!(build_succeeded));
            for (name, value) in build_details.as_object().ok_or("invalid build details")? {
                result.insert(name.clone(), value.clone());
            }
            result.insert(
                "targetVersion".into(),
                json!(target.or(max_catalog_version).unwrap_or(through as u64)),
            );
            result.insert(
                "crcReplay".into(),
                query.get("crcReplay").cloned().unwrap_or(Value::Null),
            );
            loads.push(Value::Object(result));
        }
        results.push(
            json!({"publishedThrough": published_through, "loads": loads,
                            "removedArtifacts": removed_artifacts}),
        );
    }
    Ok(json!({"stages": results}))
}

fn staged_filename(version: u64) -> String {
    format!("{version:020}.00000000-0000-0000-0000-{version:012}.json")
}

fn write_commit(path: &Path, version: usize, rows: &[Value]) -> ObserverResult<()> {
    storage::write_json(path, rows)?;
    // Keep fixture file times aligned with supplied LogPath metadata and ICT enablement history.
    fs::File::open(path)?
        .set_modified(UNIX_EPOCH + Duration::from_millis(1000 + version as u64))?;
    Ok(())
}

fn log_tail(query: &Value, log: &Path, table_root: &str) -> ObserverResult<Vec<LogPath>> {
    let Some(entries) = query.get("logTail").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    entries
        .iter()
        .map(|entry| {
            let version = entry["version"]
                .as_u64()
                .ok_or("missing log-tail version")?;
            let published = entry.get("published").and_then(Value::as_bool) == Some(true);
            let filename = if published {
                format!("{version:020}.json")
            } else {
                staged_filename(version)
            };
            let path = if published {
                log.join(&filename)
            } else {
                log.join("_staged_commits").join(&filename)
            };
            Ok(LogPath::from_commit_filename(
                Url::parse(table_root)?,
                version,
                &filename,
                1000 + i64::try_from(version)?,
                fs::metadata(path)?.len(),
            )?)
        })
        .collect()
}
