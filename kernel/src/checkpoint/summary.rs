//! Advisory statistics for choosing a checkpoint strategy without reading the checkpoint.

use super::SelectedCheckpointType;
use crate::Version;
use crate::actions::{
    CHECKPOINT_NUM_ADD_FILES_TAG, SIDECAR_NUM_ACTIONS_TAG, SIDECAR_SIZE_IN_BYTES_TAG,
};
use crate::last_checkpoint_hint::{HintAction, LastCheckpointHint, LastCheckpointV2};
use crate::path::{LogPathFileType, ParsedLogPath};

/// Best-effort statistics for the checkpoint selected by a snapshot.
///
/// These statistics exclude subsequent commits. A classic checkpoint can be replaced at the
/// same path, so use the summary for scheduling only. Scans and sidecar reuse must resolve
/// the actual checkpoint independently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointSummary {
    pub(crate) version: Version,
    pub(crate) checkpoint_type: Option<SelectedCheckpointType>,
    pub(crate) num_sidecars: Option<usize>,
    pub(crate) num_add_files: Option<u64>,
    pub(crate) num_remove_files: Option<u64>,
    pub(crate) size_in_bytes: Option<u64>,
    pub(crate) sidecar_size_in_bytes: Option<u64>,
    pub(crate) oldest_sidecar_modification_time: Option<i64>,
}

impl CheckpointSummary {
    pub(crate) fn from_parts(
        parts: &[ParsedLogPath],
        hint: Option<&LastCheckpointHint>,
        checkpoint_type: Option<SelectedCheckpointType>,
    ) -> Option<Self> {
        let root = parts.first()?;
        let hint = hint.filter(|hint| {
            // A classic path in v2Checkpoint is useful for estimates. Keep the stronger
            // identity check in LogSegment::checkpoint_hint for replay and scan planning.
            hint.applies_to(parts)
                || (parts.len() == 1
                    && root.file_type == LogPathFileType::ClassicCheckpoint
                    && hint.version == root.version
                    && hint.parts.is_none()
                    && hint.v2_checkpoint.as_ref().is_some_and(|v2| {
                        v2.path == root.filename
                            && v2
                                .modification_time
                                .is_none_or(|t| t == root.location.last_modified)
                    }))
        });
        let hint = hint.filter(|h| matches_root_size(h, root));
        let mut summary = CheckpointSummary {
            version: root.version,
            checkpoint_type,
            num_sidecars: None,
            num_add_files: hint.and_then(|h| h.num_of_add_files?.try_into().ok()),
            num_remove_files: None,
            size_in_bytes: hint.and_then(|h| h.size_in_bytes?.try_into().ok()),
            sidecar_size_in_bytes: None,
            oldest_sidecar_modification_time: None,
        };
        if summary.checkpoint_type == Some(SelectedCheckpointType::V1) {
            summary.num_sidecars = Some(0);
            summary.sidecar_size_in_bytes = Some(0);
            summary.size_in_bytes = parts
                .iter()
                .try_fold(0u64, |n, p| n.checked_add(p.location.size));
        } else if let Some(hint) = hint
            && let Some(v2) = &hint.v2_checkpoint
        {
            summary.checkpoint_type = Some(SelectedCheckpointType::V2);
            summary.add_v2_stats(v2, hint.size, root.location.size);
        }
        Some(summary)
    }
}

fn matches_root_size(hint: &LastCheckpointHint, root: &ParsedLogPath) -> bool {
    hint.v2_checkpoint
        .as_ref()
        .and_then(|v2| v2.size_in_bytes)
        .is_none_or(|size| u64::try_from(size) == Ok(root.location.size))
}

impl CheckpointSummary {
    /// Returns the checkpoint version, which can precede the snapshot version.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Returns the V1 or V2 specification when known.
    pub fn checkpoint_type(&self) -> Option<SelectedCheckpointType> {
        self.checkpoint_type
    }

    /// Returns the number of sidecars, or zero for a known inline checkpoint.
    ///
    /// When the reference list was omitted, this can be an estimate based on the DBR
    /// convention of counting each sidecar reference in the total number of actions.
    pub fn num_sidecars(&self) -> Option<usize> {
        self.num_sidecars
    }

    /// Returns the number of Add actions.
    pub fn num_add_files(&self) -> Option<u64> {
        self.num_add_files
    }

    /// Returns the number of Remove actions, including retained tombstones.
    pub fn num_remove_files(&self) -> Option<u64> {
        self.num_remove_files
    }

    /// Returns the total bytes in the root or parts and all referenced sidecars.
    pub fn size_in_bytes(&self) -> Option<u64> {
        self.size_in_bytes
    }

    /// Returns the total bytes in sidecars alone.
    pub fn sidecar_size_in_bytes(&self) -> Option<u64> {
        self.sidecar_size_in_bytes
    }

    /// Returns the oldest sidecar modification time in milliseconds since the Unix epoch.
    pub fn oldest_sidecar_modification_time(&self) -> Option<i64> {
        self.oldest_sidecar_modification_time
    }

    /// Returns the mean number of file actions per sidecar for a known, nonempty layout.
    pub fn average_file_actions_per_sidecar(&self) -> Option<f64> {
        let count = self.num_sidecars.filter(|n| *n > 0)?;
        Some((self.num_add_files? as f64 + self.num_remove_files? as f64) / count as f64)
    }

    fn add_v2_stats(&mut self, v2: &LastCheckpointV2, size: i64, root_bytes: u64) {
        let refs = v2.sidecar_files.as_deref();
        self.num_sidecars = refs.map(<[_]>::len);
        self.oldest_sidecar_modification_time =
            refs.and_then(|files| files.iter().map(|f| f.modification_time).min());
        let bytes = refs.and_then(|files| {
            files.iter().try_fold(0u64, |sum, f| {
                sum.checked_add(f.size_in_bytes.try_into().ok()?)
            })
        });
        self.sidecar_size_in_bytes = bytes;
        if let Some(bytes) = bytes {
            self.size_in_bytes = root_bytes.checked_add(bytes);
        }
        let Some(actions) = v2.non_file_actions.as_ref() else {
            return;
        };
        let Some(tags) = actions.iter().find_map(|action| match action {
            HintAction::CheckpointMetadata(m) if u64::try_from(m.version) == Ok(self.version) => {
                m.tags.as_ref()
            }
            _ => None,
        }) else {
            return;
        };
        let tag = |key: &str| tags.get(key)?.parse::<u64>().ok();
        self.sidecar_size_in_bytes = self
            .sidecar_size_in_bytes
            .or_else(|| tag(SIDECAR_SIZE_IN_BYTES_TAG));
        if self.size_in_bytes.is_none() {
            self.size_in_bytes = self
                .sidecar_size_in_bytes
                .and_then(|n| root_bytes.checked_add(n));
        }
        let Some(total) = tag(SIDECAR_NUM_ACTIONS_TAG) else {
            return;
        };
        // DBR counts each sidecar reference as one root row. Its two action lists are
        // trimmed independently, so this estimate can survive an omitted sidecar list.
        if refs.is_none() {
            self.num_sidecars = u64::try_from(size)
                .ok()
                .and_then(|n| n.checked_sub(total))
                .and_then(|n| usize::try_from(n).ok()?.checked_sub(actions.len()))
                .filter(|count| *count > 0 && *count as u64 <= total);
        }
        if let Some(adds) = tag(CHECKPOINT_NUM_ADD_FILES_TAG)
            && self.num_add_files.is_none_or(|n| n == adds)
            && self.num_sidecars != Some(0)
        {
            self.num_add_files = Some(adds);
            self.num_remove_files = total.checked_sub(adds);
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::unit_test_utils::load_test_table;

    const PARQUET: &str = "v2-parquet-sidecars-struct-stats-only";

    #[rstest]
    #[case(PARQUET)]
    #[case("v2-json-sidecars-struct-stats-only")]
    fn reads_dbr_hint_from_snapshot(#[case] name: &str) {
        let (_, snapshot, _dir) = load_test_table(name).unwrap();
        let summary = snapshot.checkpoint_summary().unwrap();
        let hint = snapshot.log_segment().checkpoint_hint().unwrap();
        let v2 = hint.v2_checkpoint.as_ref().unwrap();
        let sidecar = &v2.sidecar_files.as_ref().unwrap()[0];
        assert_eq!(summary.version(), 5);
        assert_eq!(summary.checkpoint_type(), Some(SelectedCheckpointType::V2));
        assert_eq!(summary.num_sidecars(), Some(1));
        assert_eq!(summary.num_add_files(), Some(5));
        assert_eq!(summary.num_remove_files(), Some(0));
        assert_eq!(summary.average_file_actions_per_sidecar(), Some(5.0));
        assert_eq!(
            summary.sidecar_size_in_bytes(),
            Some(sidecar.size_in_bytes as u64)
        );
        assert_eq!(
            summary.size_in_bytes(),
            Some(hint.size_in_bytes.unwrap() as u64)
        );
        assert_eq!(
            summary.oldest_sidecar_modification_time(),
            Some(sidecar.modification_time)
        );
    }

    #[test]
    fn omitted_lists_are_independent() {
        let (_, snapshot, _dir) = load_test_table(PARQUET).unwrap();
        let segment = snapshot.log_segment();
        let parts = &segment.listed.checkpoint_parts;
        let mut hint = segment.checkpoint_hint().unwrap().clone();
        let summarize = |hint: &LastCheckpointHint| {
            CheckpointSummary::from_parts(parts, Some(hint), Some(SelectedCheckpointType::V2))
                .unwrap()
        };
        let v2 = hint.v2_checkpoint.as_mut().unwrap();
        let refs = v2.sidecar_files.take();
        let HintAction::CheckpointMetadata(metadata) =
            v2.non_file_actions.as_mut().unwrap().last_mut().unwrap()
        else {
            panic!()
        };
        metadata
            .tags
            .as_mut()
            .unwrap()
            .insert(SIDECAR_NUM_ACTIONS_TAG.into(), "40".into());
        hint.size = 40 + 31 + 3;
        let summary = summarize(&hint);
        assert_eq!(summary.num_sidecars(), Some(31));
        assert_eq!(summary.num_remove_files(), Some(35));
        assert_eq!(summary.sidecar_size_in_bytes(), Some(12588));
        assert_eq!(summary.oldest_sidecar_modification_time(), None);

        hint.size = -1;
        assert_eq!(summarize(&hint).num_sidecars(), None);
        hint.v2_checkpoint.as_mut().unwrap().non_file_actions = None;
        let summary = summarize(&hint);
        assert_eq!(summary.num_add_files(), Some(5));
        assert_eq!(summary.num_remove_files(), None);
        assert_eq!(summary.num_sidecars(), None);
        assert_eq!(summary.average_file_actions_per_sidecar(), None);

        hint.v2_checkpoint.as_mut().unwrap().sidecar_files = refs;
        assert_eq!(summarize(&hint).num_sidecars(), Some(1));
        hint.v2_checkpoint.as_mut().unwrap().sidecar_files = Some(vec![]);
        assert_eq!(summarize(&hint).num_sidecars(), Some(0));
    }

    #[test]
    fn classic_estimates_require_a_matching_root_and_do_not_enable_replay() {
        let (_, snapshot, _dir) = load_test_table(PARQUET).unwrap();
        let segment = snapshot.log_segment();
        let mut parts = segment.listed.checkpoint_parts.clone();
        let root = &mut parts[0];
        root.file_type = LogPathFileType::ClassicCheckpoint;
        root.filename = "00000000000000000005.checkpoint.parquet".into();
        let mut hint = segment.checkpoint_hint().unwrap().clone();
        let v2 = hint.v2_checkpoint.as_mut().unwrap();
        v2.path = root.filename.clone();
        v2.modification_time = Some(root.location.last_modified);
        let summarize = |hint: Option<&LastCheckpointHint>| {
            CheckpointSummary::from_parts(&parts, hint, None).unwrap()
        };
        assert!(!hint.applies_to(&parts));
        assert_eq!(summarize(Some(&hint)).num_sidecars(), Some(1));
        let unknown = summarize(None);
        assert_eq!(unknown.num_sidecars(), None);
        assert_eq!(unknown.checkpoint_type(), None);
        for field in ["version", "path", "size", "mtime"] {
            let mut stale = hint.clone();
            let v2 = stale.v2_checkpoint.as_mut().unwrap();
            match field {
                "version" => stale.version += 1,
                "path" => v2.path.push('x'),
                "size" => v2.size_in_bytes = Some(-1),
                _ => v2.modification_time = Some(-1),
            }
            assert_eq!(summarize(Some(&stale)), unknown);
        }
        assert!(CheckpointSummary::from_parts(&[], Some(&hint), None).is_none());
    }
}
