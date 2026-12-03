//! Complete `_last_checkpoint` metadata for single-part V1 checkpoints.

mod write;

use super::super::{CheckpointWriter, LastCheckpointHintStats};
use super::result::{
    CheckpointResult, CheckpointRoot, RESULT_SCHEMA, ROOT_SCHEMA, STATISTICS_SCHEMA,
};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::path::{CheckpointInstance, ParsedLogPath};
use crate::schema::SchemaRef;
use crate::{DeltaError, FileMeta, KernelError, KernelResult, Result, Version};

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
// Delta-Spark's checkpointSchema.writeThresholdLength default, measured in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

impl CheckpointRoot {
    fn into_parts(self, version: Version) -> Result<(FileMeta, SchemaRef)> {
        let root = FileMeta::new(
            url::Url::parse(&self.location).map_err(KernelError::from)?,
            self.last_modified,
            self.size
                .try_into()
                .map_err(|_| DeltaError::log_failed_integrity(version, "Negative root size"))?,
        );
        Ok((
            root,
            serde_json::from_str(&self.checkpoint_schema).map_err(KernelError::from)?,
        ))
    }
}

impl CheckpointWriter {
    fn serialize_checkpoint_hint(
        &self,
        stats: &LastCheckpointHintStats,
        root_file: &FileMeta,
        checkpoint_schema: SchemaRef,
    ) -> Result<Vec<u8>> {
        let root = ParsedLogPath::new(root_file.clone()).ok_or_else(|| {
            DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Invalid checkpoint root file",
            )
        })?;
        if !matches!(
            CheckpointInstance::of(&root),
            Some(CheckpointInstance::Classic)
        ) || root.version != self.snapshot.version()
            || root_file.location
                != self
                    .snapshot
                    .log_segment()
                    .log_root
                    .join(&root.filename)
                    .map_err(KernelError::from)?
        {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        let root_size = i64::try_from(root_file.size).map_err(|_| {
            DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint root size exceeds i64",
            )
        })?;
        if stats.size_in_bytes != root_size {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Checkpoint byte count does not match root file",
            )
            .into());
        }
        let hint = LastCheckpointHint {
            version: self.snapshot.version(),
            size: stats.num_actions,
            parts: None,
            size_in_bytes: Some(stats.size_in_bytes),
            num_of_add_files: Some(stats.num_of_add_files),
            checkpoint_schema: checkpoint_schema_fits(&checkpoint_schema)?
                .then_some(checkpoint_schema),
            checksum: None,
            tags: None,
            v2_checkpoint: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        };
        Ok(serde_json::to_vec(&hint).map_err(KernelError::from)?)
    }
}

fn checkpoint_schema_fits(schema: &SchemaRef) -> KernelResult<bool> {
    let json = serde_json::to_string(schema)?;
    Ok(json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD)
}

#[cfg(test)]
mod tests;
