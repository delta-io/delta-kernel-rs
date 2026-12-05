//! Checkpoint discovery metrics shared by scan planning and checkpoint writing.

use std::sync::Arc;

use serde::Deserialize;
#[cfg(any(feature = "declarative-plans", test))]
use serde::Serialize;
use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::Field;
#[cfg(any(feature = "declarative-plans", test))]
use tracing::warn;

use crate::checkpoint::{CheckpointInfo, SelectedCheckpointType};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::schema::SchemaRef;
use crate::{FileMeta, Version};

/// Checkpoint discovery path reached by an attempt, independently of success or failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointSource {
    /// Completed checkpoint information was reused from the snapshot cache.
    SnapshotCache,
    /// Applicable `_last_checkpoint` metadata was used without checkpoint I/O.
    LastCheckpoint,
    /// At least one checkpoint footer or metadata-query invocation was attempted.
    /// Applicable hint metadata may also have been used.
    Resolved,
}

/// Checkpoint selection and work observed during one planning attempt.
#[derive(Debug, Clone, Default)]
pub struct CheckpointMetrics {
    /// Selected checkpoint version, retained on failure.
    pub version: Version,
    /// Shared resolved information, absent if discovery failed.
    pub info: Option<Arc<CheckpointInfo>>,
    /// Discovery path reached by this attempt, absent until a source is reached.
    pub source: Option<CheckpointSource>,
    /// Root-footer engine invocations in this attempt.
    pub root_footer_calls: u64,
    /// Sidecar-footer engine invocations in this attempt.
    pub sidecar_footer_calls: u64,
    /// Checkpoint-metadata query engine invocations in this attempt.
    pub metadata_query_calls: u64,
    /// Elapsed lookup time in nanoseconds, including waiting for shared resolution.
    pub duration_ns: u64,
}

pub(super) fn record_checkpoint_u64(
    checkpoint: &mut Option<CheckpointMetrics>,
    field: &Field,
    value: u64,
) {
    match field.name() {
        "checkpoint_version" => checkpoint.get_or_insert_default().version = value,
        "root_footer_calls" => checkpoint.get_or_insert_default().root_footer_calls = value,
        "sidecar_footer_calls" => checkpoint.get_or_insert_default().sidecar_footer_calls = value,
        "metadata_query_calls" => checkpoint.get_or_insert_default().metadata_query_calls = value,
        "checkpoint_duration_ns" => checkpoint.get_or_insert_default().duration_ns = value,
        _ => {}
    }
}

pub(super) fn record_checkpoint_text(
    checkpoint: &mut Option<CheckpointMetrics>,
    name: &str,
    value: &str,
) -> Result<(), ()> {
    match name {
        "checkpoint_source" => {
            checkpoint.get_or_insert_default().source = Some(value.parse().map_err(|_| ())?)
        }
        "checkpoint_info" => {
            checkpoint.get_or_insert_default().info =
                Some(Arc::new(checkpoint_info_from_json(value).map_err(|_| ())?))
        }
        _ => {}
    }
    Ok(())
}

#[cfg(any(feature = "declarative-plans", test))]
pub(super) fn json_field<T: Serialize + ?Sized>(value: &T) -> Option<String> {
    serde_json::to_string(value)
        .map_err(|error| {
            warn!(%error, "Failed to encode scan-plan metric field");
        })
        .ok()
}

// Only compound fields use JSON; this private tuple preserves the complete checkpoint information
// without adding serialization to its public API or introducing another checkpoint summary type.
#[cfg(any(feature = "declarative-plans", test))]
pub(super) fn checkpoint_info_json(info: &CheckpointInfo) -> Option<String> {
    let sidecars: Vec<_> = info
        .sidecars
        .iter()
        .map(|file| (&file.location, file.last_modified, file.size))
        .collect();
    json_field(&(
        info.checkpoint_type() == SelectedCheckpointType::V2,
        info.leaf_schema(),
        sidecars,
        info.size_in_bytes(),
        info.last_checkpoint(),
    ))
}

fn checkpoint_info_from_json(value: &str) -> serde_json::Result<CheckpointInfo> {
    type Fields = (
        bool,
        SchemaRef,
        Vec<(url::Url, i64, u64)>,
        u64,
        Box<LastCheckpointHint>,
    );
    let mut deserializer = serde_json::Deserializer::from_str(value);
    deserializer.disable_recursion_limit();
    let (v2, leaf_checkpoint_schema, sidecars, size_in_bytes, last_checkpoint) =
        Fields::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(CheckpointInfo {
        checkpoint_type: if v2 {
            SelectedCheckpointType::V2
        } else {
            SelectedCheckpointType::V1
        },
        leaf_checkpoint_schema,
        sidecars: sidecars
            .into_iter()
            .map(|(location, last_modified, size)| FileMeta {
                location,
                last_modified,
                size,
            })
            .collect(),
        size_in_bytes,
        last_checkpoint,
    })
}
