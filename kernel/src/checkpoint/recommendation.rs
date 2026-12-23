use super::{
    CheckpointMode, CheckpointSummary, DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT, SidecarOptions,
};

impl CheckpointMode {
    /// Recommends full construction or preferred incremental reuse from base statistics.
    ///
    /// Recommends Full when no sidecars exist or their count is at least twice the estimated
    /// count after packing toward the configured sizing hint. Missing action counts recommend
    /// PreferIncremental, leaving eligibility to the writer. Never recommends IncrementalOnly.
    ///
    /// Performs no I/O. The estimate excludes tail actions, tombstone pruning, and batching
    /// effects. It does not establish reuse eligibility or evaluate the maximum sidecar age.
    pub fn recommend(
        summary: Option<&CheckpointSummary>,
        sidecar_options: &SidecarOptions,
    ) -> Self {
        let Some(summary) = summary else {
            return Self::Full;
        };
        let existing_sidecar_count = summary.num_sidecars();
        if existing_sidecar_count == 0 {
            return Self::Full;
        }
        // Unknown counts do not establish a benefit from consolidation.
        let (Some(num_add_files), Some(num_remove_files)) =
            (summary.num_add_files(), summary.num_remove_files())
        else {
            return Self::PreferIncremental;
        };
        let target = sidecar_options
            .file_actions_per_sidecar_hint
            .map_or(DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT, |hint| hint.get());
        // Wide arithmetic preserves estimates when the individual counters approach u64::MAX.
        let total_actions = u128::from(num_add_files) + u128::from(num_remove_files);
        let packed_sidecars = total_actions.div_ceil(target as u128).max(1);
        if existing_sidecar_count as u128 >= 2 * packed_sidecars {
            Self::Full
        } else {
            Self::PreferIncremental
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use rstest::rstest;

    use super::*;
    use crate::checkpoint::SelectedCheckpointType;

    #[test]
    fn no_base_recommends_full() {
        assert_eq!(
            CheckpointMode::recommend(None, &SidecarOptions::default()),
            CheckpointMode::Full
        );
    }

    #[rstest]
    #[case::inline(0, None, None, None, CheckpointMode::Full)]
    #[case::one_small_sidecar(1, Some(5000), Some(0), None, CheckpointMode::PreferIncremental)]
    #[case::below_threshold(3, Some(100000), Some(0), None, CheckpointMode::PreferIncremental)]
    #[case::at_threshold(4, Some(100000), Some(0), None, CheckpointMode::Full)]
    #[case::round_up(5, Some(100001), Some(0), None, CheckpointMode::PreferIncremental)]
    #[case::rounded_threshold(6, Some(100001), Some(0), None, CheckpointMode::Full)]
    #[case::removes_count(4, Some(50000), Some(50000), None, CheckpointMode::Full)]
    #[case::larger_target(4, Some(100000), Some(100000), Some(200000), CheckpointMode::Full)]
    #[case::smaller_target(
        4,
        Some(100000),
        Some(0),
        Some(10000),
        CheckpointMode::PreferIncremental
    )]
    #[case::missing_adds(100, None, Some(0), None, CheckpointMode::PreferIncremental)]
    #[case::missing_removes(100, Some(0), None, None, CheckpointMode::PreferIncremental)]
    #[case::zero_actions(2, Some(0), Some(0), None, CheckpointMode::Full)]
    #[case::wide_counts(
        usize::MAX,
        Some(u64::MAX),
        Some(u64::MAX),
        Some(1),
        CheckpointMode::PreferIncremental
    )]
    fn recommendation_uses_base_counts_and_output_target(
        #[case] count: usize,
        #[case] adds: Option<u64>,
        #[case] removes: Option<u64>,
        #[case] target: Option<usize>,
        #[case] expected: CheckpointMode,
    ) {
        let summary = CheckpointSummary {
            version: 100,
            checkpoint_type: SelectedCheckpointType::V2,
            num_sidecars: count,
            num_add_files: adds,
            num_remove_files: removes,
            size_in_bytes: 0,
            sidecar_size_in_bytes: 0,
            oldest_sidecar_modification_time: None,
        };
        let options = SidecarOptions {
            file_actions_per_sidecar_hint: target.map(|value| NonZeroUsize::new(value).unwrap()),
            ..Default::default()
        };
        assert_eq!(
            CheckpointMode::recommend(Some(&summary), &options),
            expected
        );
    }
}
