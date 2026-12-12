//! Materializes independent protocol artifacts and observes explicit snapshot-load queries.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::parquet::arrow::ArrowWriter;
use delta_kernel::snapshot::IncrementalReplay;
use delta_kernel::{Engine, Snapshot};
use serde_json::{Value, json};

use super::{
    ObserverResult, compaction, error_observation, observe_read_snapshot, observe_snapshot,
    string_field,
};

/// Loads targets after installing independently supplied artifacts and pruning the source log.
pub(super) fn observe_inventory(
    request: &Value,
    storage: &Value,
    log: &Path,
    table_root: &str,
    engine: &dyn Engine,
    applications: &BTreeSet<String>,
    domains: &BTreeSet<String>,
) -> ObserverResult<Value> {
    let queries = request["loads"]
        .as_array()
        .ok_or("loads must be an array")?;
    let mut bases = BTreeMap::new();
    for query in queries {
        if let Some(version) = query.get("baseVersion").and_then(Value::as_u64)
            && !bases.contains_key(&version)
        {
            bases.insert(
                version,
                Snapshot::builder_for(table_root)
                    .at_version(version)
                    .build(engine)?,
            );
        }
    }
    install_inventory(storage, log, 0, &mut BTreeSet::new())?;
    let generated = compaction::write_ranges(request, table_root, engine)?;
    let ranges = super::commit_ranges::observe(request, table_root, engine)?;
    let loads = queries
        .iter()
        .map(|query| {
            compaction::take_reads(engine)?;
            let target = query["targetVersion"]
                .as_u64()
                .ok_or("targetVersion must be unsigned")?;
            let base = query.get("baseVersion").and_then(Value::as_u64);
            let crc_replay = match query.get("crcReplay") {
                None | Some(Value::Null) | Some(Value::Bool(false)) => IncrementalReplay::Disabled,
                Some(Value::Bool(true)) => IncrementalReplay::Unlimited,
                Some(value) => IncrementalReplay::UpToCommits(
                    value
                        .as_u64()
                        .ok_or("CRC replay must be a bool or unsigned budget")?,
                ),
            };
            let snapshot = match base {
                None => Snapshot::builder_for(table_root)
                    .at_version(target)
                    .with_incremental_crc_replay(crc_replay)
                    .build(engine),
                Some(version) => Snapshot::builder_from(
                    bases.get(&version).ok_or("missing cached base")?.clone(),
                )
                .at_version(target)
                .with_incremental_crc_replay(crc_replay)
                .build(engine),
            };
            // Loading includes file reconciliation, beyond construction of the metadata handle.
            // Materialization failures propagate separately from these per-query outcomes.
            let observation = match snapshot {
                Ok(snapshot) => (|| -> ObserverResult<Value> {
                    let observe =
                        if request.get("readerOnly").and_then(Value::as_bool) == Some(true) {
                            observe_read_snapshot
                        } else {
                            observe_snapshot
                        };
                    let partitions = compaction::partition_scans(request, &snapshot, engine)?;
                    observe(snapshot.clone(), engine, applications, domains).map(|observed| {
                        json!({
                            "snapshot": observed,
                            "checkpointVersion": snapshot.log_segment().checkpoint_version,
                            "hasChecksum": snapshot.crc_at_version().is_some(),
                            "partitionScans": partitions,
                        })
                    })
                })(),
                Err(error) => Err(error.into()),
            };
            let result = match observation {
                Ok(result) => result,
                Err(error) => json!({"error": error_observation(error.as_ref())}),
            };
            let mut result = result
                .as_object()
                .ok_or("load result is not an object")?
                .clone();
            result.insert("targetVersion".into(), json!(target));
            result.insert("baseVersion".into(), json!(base));
            result.insert("jsonReads".into(), json!(compaction::take_reads(engine)?));
            result.insert(
                "crcReplay".into(),
                query.get("crcReplay").cloned().unwrap_or(Value::Null),
            );
            Ok(Value::Object(result))
        })
        .collect::<ObserverResult<Vec<_>>>()?;
    Ok(json!({"loads": loads, "generatedCompactions": generated, "commitRanges": ranges}))
}

/// Installs newly added artifacts and applies the declared retained-commit inventory.
pub(super) fn install_inventory(
    storage: &Value,
    log: &Path,
    checkpoint_start: usize,
    known_checksums: &mut BTreeSet<u64>,
) -> ObserverResult<()> {
    let checkpoints = storage["checkpoints"]
        .as_array()
        .ok_or("checkpoints must be an array")?;
    for (index, checkpoint) in checkpoints.iter().enumerate().skip(checkpoint_start) {
        materialize_checkpoint(log, index, checkpoint)?;
    }
    if let Some(checksums) = storage.get("checksums").and_then(Value::as_array) {
        for checksum in checksums {
            let version = checksum["version"]
                .as_u64()
                .ok_or("missing checksum version")?;
            if !known_checksums.insert(version) {
                continue;
            }
            let contents = checksum
                .get("contents")
                .ok_or("missing checksum contents")?;
            write_json(
                &log.join(format!("{version:020}.crc")),
                std::slice::from_ref(contents),
            )?;
        }
    }
    if let Some(hint) = storage
        .get("lastCheckpoint")
        .filter(|value| !value.is_null())
    {
        fs::write(log.join("_last_checkpoint"), serde_json::to_vec(hint)?)?;
    } else if log.join("_last_checkpoint").exists() {
        fs::remove_file(log.join("_last_checkpoint"))?;
    }
    let retained: BTreeSet<_> = storage["commitVersions"]
        .as_array()
        .ok_or("commitVersions must be an array")?
        .iter()
        .map(|value| value.as_u64().ok_or("stored version must be unsigned"))
        .collect::<Result<_, _>>()?;
    for entry in fs::read_dir(log)? {
        let path = entry?.path();
        if let Some(version) = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .filter(|stem| stem.len() == 20)
            .and_then(|stem| stem.parse::<u64>().ok())
            && path
                .extension()
                .is_some_and(|extension| extension == "json")
            && !retained.contains(&version)
        {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

/// Writes one immutable fixture and returns only the physical files actually created.
pub(super) fn materialize_checkpoint(
    log: &Path,
    index: usize,
    checkpoint: &Value,
) -> ObserverResult<Vec<PathBuf>> {
    let version = checkpoint["version"]
        .as_u64()
        .ok_or("missing checkpoint version")?;
    let spec = string_field(checkpoint, "spec")?;
    let parts = checkpoint["parts"]
        .as_array()
        .ok_or("missing checkpoint parts")?;
    let sidecars = checkpoint.get("sidecars").and_then(Value::as_array);
    let parsed_fields = match checkpoint.get("parsedPartitionFields") {
        None => &[][..],
        Some(value) => value.as_array().ok_or("invalid parsed partition fields")?,
    };
    let mut files = Vec::new();
    if spec == "v1" {
        for (part, rows) in parts.iter().enumerate().filter(|(_, rows)| !rows.is_null()) {
            let name = if parts.len() == 1 {
                format!("{version:020}.checkpoint.parquet")
            } else {
                format!(
                    "{version:020}.checkpoint.{:010}.{:010}.parquet",
                    part + 1,
                    parts.len()
                )
            };
            let path = log.join(name);
            write_parquet(
                &path,
                rows.as_array().ok_or("invalid checkpoint part")?,
                parsed_fields,
            )?;
            files.push(path);
        }
    } else if spec == "v2" {
        if parts.len() != 1 {
            return Err("V2 checkpoints require one main file".into());
        }
        if parts[0].is_null() {
            return Ok(files);
        }
        let mut rows = parts[0].as_array().ok_or("invalid V2 main file")?.clone();
        for metadata_version in checkpoint["metadataVersions"]
            .as_array()
            .ok_or("missing checkpoint metadata versions")?
        {
            rows.push(json!({"checkpointMetadata": {"version": metadata_version}}));
        }
        if let Some(sidecars) = sidecars {
            fs::create_dir_all(log.join("_sidecars"))?;
            for (sidecar, contents) in sidecars.iter().enumerate() {
                let name = format!("fixture-{index}-{sidecar}.parquet");
                let path = log.join("_sidecars").join(&name);
                let size = if contents.is_null() {
                    1
                } else {
                    write_parquet(
                        &path,
                        contents.as_array().ok_or("invalid sidecar")?,
                        parsed_fields,
                    )?;
                    files.push(path.clone());
                    fs::metadata(&path)?.len()
                };
                rows.push(json!({"sidecar": {
                    "path": name, "sizeInBytes": size, "modificationTime": 1000}}));
            }
        }
        let format = checkpoint
            .get("format")
            .and_then(Value::as_str)
            .unwrap_or("json");
        let path = log.join(format!(
            "{version:020}.checkpoint.00000000-0000-0000-0000-{index:012}.{format}"
        ));
        match format {
            "json" => write_json(&path, &rows)?,
            "parquet" => write_parquet(&path, &rows, parsed_fields)?,
            _ => return Err("unsupported checkpoint encoding".into()),
        }
        files.push(path);
    } else {
        return Err("unknown checkpoint spec".into());
    }
    Ok(files)
}

pub(super) fn write_json(path: &Path, rows: &[Value]) -> ObserverResult<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    for row in rows {
        serde_json::to_writer(&mut file, row)?;
        writeln!(file)?;
    }
    Ok(())
}

fn write_parquet(path: &Path, rows: &[Value], parsed_fields: &[Value]) -> ObserverResult<()> {
    let mut encoded = Vec::new();
    for row in rows {
        let mut row = row.clone();
        if !parsed_fields.is_empty()
            && let Some(add) = row.get_mut("add")
        {
            let mut values = serde_json::Map::new();
            for field in parsed_fields {
                let name = string_field(field, "name")?;
                let raw = &add["partitionValues"][&name];
                let parsed = match raw.as_str() {
                    None if raw.is_null() => Value::Null,
                    Some("") => Value::Null,
                    Some(value) => match string_field(field, "type")?.as_str() {
                        "string" => json!(value),
                        "integer" => json!(value.parse::<i32>()?),
                        "long" => json!(value.parse::<i64>()?),
                        "boolean" => json!(value.parse::<bool>()?),
                        "double" => json!(value.parse::<f64>()?),
                        _ => return Err("unknown parsed partition type".into()),
                    },
                    _ => return Err("partition value must be a string or null".into()),
                };
                values.insert(name, parsed);
            }
            add["partitionValues_parsed"] = Value::Object(values);
            if let Some(stats) = add.get("stats").and_then(Value::as_str) {
                add["stats_parsed"] = serde_json::from_str(stats)?;
            }
        }
        serde_json::to_writer(&mut encoded, &row)?;
        encoded.push(b'\n');
    }
    let schema = Arc::new(checkpoint_schema(parsed_fields)?);
    let reader = ReaderBuilder::new(schema.clone()).build(Cursor::new(encoded))?;
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    for batch in reader {
        writer.write(&batch?)?;
    }
    writer.close()?;
    Ok(())
}

// The schema follows the pinned protocol's Checkpoint Schema and action field tables.
// It uses Arrow/Parquet codecs directly, without a production checkpoint writer or action schema.
fn checkpoint_schema(parsed_fields: &[Value]) -> ObserverResult<Schema> {
    let text = DataType::Utf8;
    let long = DataType::Int64;
    let boolean = DataType::Boolean;
    let dv = record(vec![
        field("storageType", text.clone()),
        field("pathOrInlineDv", text.clone()),
        field("offset", DataType::Int32),
        field("sizeInBytes", DataType::Int32),
        field("cardinality", long.clone()),
    ]);
    let mut add_fields = vec![
        field("path", text.clone()),
        field("partitionValues", string_map()),
        field("size", long.clone()),
        field("modificationTime", long.clone()),
        field("dataChange", boolean.clone()),
        field("stats", text.clone()),
        field("tags", string_map()),
        field("deletionVector", dv.clone()),
    ];
    if !parsed_fields.is_empty() {
        let partitions = parsed_fields
            .iter()
            .map(|value| {
                let data_type = match string_field(value, "type")?.as_str() {
                    "string" => DataType::Utf8,
                    "integer" => DataType::Int32,
                    "long" => DataType::Int64,
                    "boolean" => DataType::Boolean,
                    "double" => DataType::Float64,
                    _ => return Err("unknown parsed partition type".into()),
                };
                Ok(field(&string_field(value, "name")?, data_type))
            })
            .collect::<ObserverResult<Vec<_>>>()?;
        add_fields.push(field("partitionValues_parsed", record(partitions)));
        add_fields.push(field(
            "stats_parsed",
            record(vec![field("numRecords", long.clone())]),
        ));
    }
    Ok(Schema::new(vec![
        field(
            "protocol",
            record(vec![
                field("minReaderVersion", DataType::Int32),
                field("minWriterVersion", DataType::Int32),
                field("readerFeatures", strings()),
                field("writerFeatures", strings()),
            ]),
        ),
        field(
            "metaData",
            record(vec![
                field("id", text.clone()),
                field("name", text.clone()),
                field("description", text.clone()),
                field(
                    "format",
                    record(vec![
                        field("provider", text.clone()),
                        field("options", string_map()),
                    ]),
                ),
                field("schemaString", text.clone()),
                field("partitionColumns", strings()),
                field("createdTime", long.clone()),
                field("configuration", string_map()),
            ]),
        ),
        field("add", record(add_fields)),
        field(
            "remove",
            record(vec![
                field("path", text.clone()),
                field("deletionTimestamp", long.clone()),
                field("dataChange", boolean.clone()),
                field("extendedFileMetadata", boolean),
                field("partitionValues", string_map()),
                field("size", long.clone()),
                field("deletionVector", dv),
            ]),
        ),
        field(
            "txn",
            record(vec![
                field("appId", text.clone()),
                field("version", long.clone()),
                field("lastUpdated", long.clone()),
            ]),
        ),
        field(
            "domainMetadata",
            record(vec![
                field("domain", text.clone()),
                field("configuration", text.clone()),
                field("removed", DataType::Boolean),
            ]),
        ),
        field(
            "checkpointMetadata",
            record(vec![field("version", long.clone())]),
        ),
        field(
            "sidecar",
            record(vec![
                field("path", text),
                field("sizeInBytes", long.clone()),
                field("modificationTime", long),
            ]),
        ),
    ]))
}

fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

fn record(fields: Vec<Field>) -> DataType {
    DataType::Struct(fields.into())
}

fn strings() -> DataType {
    DataType::List(Arc::new(field("element", DataType::Utf8)))
}

fn string_map() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            record(vec![
                Field::new("key", DataType::Utf8, false),
                field("value", DataType::Utf8),
            ]),
            false,
        )),
        false,
    )
}
