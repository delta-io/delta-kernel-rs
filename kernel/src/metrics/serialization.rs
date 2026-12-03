//! Field encodings for serialized metric observations.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::ser::SerializeSeq;
use serde::{Serialize, Serializer};

use crate::FileMeta;
use crate::checkpoint::{CheckpointInfo, SelectedCheckpointType};
use crate::expressions::ColumnName;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::scan::{PartitionValuesOptions, StatsOptions, StructStats};
use crate::schema::SchemaRef;

pub(super) fn serialize_display<T: fmt::Display, S: Serializer>(
    value: &T,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

pub(super) fn serialize_optional_display<T: fmt::Display, S: Serializer>(
    value: &Option<T>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value.as_ref().map(DisplayValue).serialize(serializer)
}

pub(super) fn serialize_duration_ns<S: Serializer>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
}

pub(super) fn serialize_stats_options<S: Serializer>(
    options: &StatsOptions,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    StatsOptionsRecord::serialize(options, serializer)
}

pub(super) fn serialize_partition_values_options<S: Serializer>(
    options: &PartitionValuesOptions,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    PartitionValuesOptionsRecord::serialize(options, serializer)
}

pub(super) fn serialize_checkpoint_info<S: Serializer>(
    info: &Option<Arc<CheckpointInfo>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    info.as_deref().map(CheckpointInfoRef).serialize(serializer)
}

struct DisplayValue<'a, T>(&'a T);

impl<T: fmt::Display> Serialize for DisplayValue<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self.0)
    }
}

// Remote derives borrow non-metric types without changing their serialization contracts.
#[derive(Serialize)]
#[serde(remote = "StatsOptions")]
struct StatsOptionsRecord {
    synthesize_json: bool,
    #[serde(with = "StructStatsRecord")]
    struct_stats: StructStats,
    variant_min_max: bool,
    #[cfg(feature = "geo-type-in-dev")]
    geometry_min_max: bool,
}

#[derive(Serialize)]
#[serde(remote = "StructStats", tag = "type", rename_all = "snake_case")]
enum StructStatsRecord {
    None,
    AllIndexed { extra_indexed: Vec<ColumnName> },
    Columns { requested: Vec<ColumnName> },
}

#[derive(Serialize)]
#[serde(remote = "PartitionValuesOptions")]
struct PartitionValuesOptionsRecord {
    parsed_struct: bool,
    timestamp_timezone: Option<String>,
}

#[derive(Serialize)]
struct CheckpointInfoRef<'a>(#[serde(with = "CheckpointInfoRecord")] &'a CheckpointInfo);

#[derive(Serialize)]
#[serde(remote = "CheckpointInfo")]
struct CheckpointInfoRecord {
    #[serde(serialize_with = "serialize_checkpoint_type")]
    checkpoint_type: SelectedCheckpointType,
    #[serde(serialize_with = "serialize_schema")]
    leaf_checkpoint_schema: SchemaRef,
    #[serde(serialize_with = "serialize_sidecars")]
    sidecars: Arc<[FileMeta]>,
    size_in_bytes: u64,
    last_checkpoint: Box<LastCheckpointHint>,
}

fn serialize_checkpoint_type<S: Serializer>(
    checkpoint_type: &SelectedCheckpointType,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(match checkpoint_type {
        SelectedCheckpointType::V1 => "v1",
        SelectedCheckpointType::V2 => "v2",
    })
}

fn serialize_schema<S: Serializer>(schema: &SchemaRef, serializer: S) -> Result<S::Ok, S::Error> {
    schema.serialize(serde_stacker::Serializer::new(serializer))
}

fn serialize_sidecars<S: Serializer>(
    sidecars: &[FileMeta],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut sequence = serializer.serialize_seq(Some(sidecars.len()))?;
    for file in sidecars {
        sequence.serialize_element(&FileMetaRef(file))?;
    }
    sequence.end()
}

#[derive(Serialize)]
struct FileMetaRef<'a>(#[serde(with = "FileMetaRecord")] &'a FileMeta);

#[derive(Serialize)]
#[serde(remote = "FileMeta")]
struct FileMetaRecord {
    location: url::Url,
    last_modified: i64,
    size: u64,
}
