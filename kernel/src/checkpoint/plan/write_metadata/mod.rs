//! Complete `_last_checkpoint` metadata for single-part V1 checkpoints.

use std::sync::LazyLock;

mod write;

use super::super::{CheckpointWriter, LastCheckpointHintStats};
use crate::actions::{Metadata, Protocol};
use crate::expressions::TryFromStructRows;
use crate::last_checkpoint_hint::{CheckpointFileStatus, LastCheckpointHint};
use crate::path::{CheckpointInstance, ParsedLogPath};
use crate::schema::{SchemaRef, ToSchema};
use crate::{FileMeta, KernelError, KernelResult};

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
// Delta-Spark's checkpointSchema.writeThresholdLength default, measured in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

static STATISTICS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| LastCheckpointHintStats::schema_ref().clone());

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct CheckpointRoot {
    location: String,
    size: i64,
    last_modified: i64,
    checkpoint_schema: String,
}

impl CheckpointRoot {
    fn into_parts(self) -> KernelResult<(FileMeta, SchemaRef)> {
        let root = FileMeta::new(
            url::Url::parse(&self.location)?,
            self.last_modified,
            self.size
                .try_into()
                .map_err(|_| KernelError::checkpoint_write("Negative root size"))?,
        );
        Ok((root, serde_json::from_str(&self.checkpoint_schema)?))
    }
}

#[derive(delta_kernel_derive::TryFromStructRows)]
struct CheckpointResult {
    statistics: LastCheckpointHintStats,
    root: CheckpointRoot,
    protocol: Protocol,
    meta_data: Metadata,
}

static ROOT_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| CheckpointRoot::schema_ref().clone());
static RESULT_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    <<CheckpointResult as TryFromStructRows>::Row as ToSchema>::schema_ref().clone()
});

impl CheckpointWriter {
    fn serialize_checkpoint_hint(
        &self,
        stats: &LastCheckpointHintStats,
        root_file: &FileMeta,
        checkpoint_schema: SchemaRef,
    ) -> KernelResult<Vec<u8>> {
        if stats.num_actions < stats.num_of_add_files
            || stats.num_of_add_files < 0
            || stats.size_in_bytes < 0
        {
            return Err(KernelError::checkpoint_write(
                "Invalid checkpoint statistics",
            ));
        }
        let root = ParsedLogPath::new(root_file.clone())
            .ok_or_else(|| KernelError::checkpoint_write("Invalid checkpoint root file"))?;
        if !matches!(
            CheckpointInstance::of(&root),
            Some(CheckpointInstance::Classic)
        ) || root.version != self.snapshot.version()
            || root_file.location != self.snapshot.log_segment().log_root.join(&root.filename)?
        {
            return Err(KernelError::checkpoint_write(
                "Checkpoint root does not match this writer",
            ));
        }
        let root_size = i64::try_from(root_file.size)
            .map_err(|_| KernelError::checkpoint_write("Checkpoint root size exceeds i64"))?;
        if stats.size_in_bytes != root_size {
            return Err(KernelError::checkpoint_write(
                "Checkpoint byte count does not match root file",
            ));
        }
        let hint = LastCheckpointHint {
            version: self.snapshot.version(),
            size: stats.num_actions,
            parts: None,
            size_in_bytes: Some(stats.size_in_bytes),
            num_of_add_files: Some(stats.num_of_add_files),
            checkpoint_schema: checkpoint_schema_json(&checkpoint_schema)?
                .map(|_| checkpoint_schema),
            checkpoint_files: Some(vec![CheckpointFileStatus {
                path: root.filename,
                length: root_size,
                is_dir: false,
                modification_time: root_file.last_modified,
            }]),
            checksum: None,
            tags: None,
            v2_checkpoint: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        };
        Ok(serde_json::to_vec(&hint)?)
    }
}

fn checkpoint_schema_json(schema: &SchemaRef) -> KernelResult<Option<String>> {
    let json = serde_json::to_string(schema)?;
    Ok((json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD).then_some(json))
}

#[cfg(test)]
mod tests;
