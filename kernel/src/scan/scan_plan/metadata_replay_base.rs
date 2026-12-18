use std::sync::Arc;

use crate::actions::Add;
use crate::checkpoint::CheckpointInfo;
use crate::metrics::{ReplayBase, ScanPlanReport};
use crate::scan::ScanMetadataReplayBase;
use crate::{Engine, KernelResult, Snapshot, Version};

/// Borrowed zero-I/O decision for the metadata replay base.
pub(crate) enum MetadataReplayBaseSelection<'a> {
    /// Complete live file state from a CRC at least as new as the checkpoint.
    Crc {
        version: Version,
        tail_commit_count: u64,
        files: &'a [Add],
    },
    /// Checkpoint replay base.
    Checkpoint { version: Version },
    /// Empty base when no checkpoint exists.
    LogOnly,
}

impl MetadataReplayBaseSelection<'_> {
    pub(crate) fn signal(&self) -> ScanMetadataReplayBase {
        match self {
            Self::Crc {
                version,
                tail_commit_count,
                ..
            } => ScanMetadataReplayBase::CrcWithAllFiles {
                version: *version,
                tail_commit_count: *tail_commit_count,
            },
            Self::Checkpoint { .. } => ScanMetadataReplayBase::Checkpoint,
            Self::LogOnly => ScanMetadataReplayBase::LogOnly,
        }
    }

    fn metrics_replay_base(&self) -> ReplayBase {
        match self {
            Self::Crc { .. } => ReplayBase::Crc,
            Self::Checkpoint { .. } => ReplayBase::Checkpoint,
            Self::LogOnly => ReplayBase::Empty,
        }
    }

    fn base_version(&self) -> Option<Version> {
        match self {
            Self::Crc { version, .. } | Self::Checkpoint { version } => Some(*version),
            Self::LogOnly => None,
        }
    }
}

/// Whether declarative metadata scan planning may use log compaction files for commit replay.
pub(crate) fn scan_uses_compactions(snapshot: &Snapshot) -> bool {
    !snapshot.has_adaptive_metadata()
}

/// Select the metadata replay base using only state already retained by the snapshot.
pub(crate) fn select_metadata_replay_base(
    snapshot: &Snapshot,
    _use_compactions: bool,
) -> MetadataReplayBaseSelection<'_> {
    let checkpoint_version = snapshot.log_segment().checkpoint_version;
    // Keep replay eligibility independent of SnapshotCrc's validation.
    if let Some((version, files)) = snapshot
        .base_crc()
        .and_then(|crc| Some((crc.version, crc.all_files()?)))
        .filter(|(version, _)| {
            checkpoint_version.is_none_or(|checkpoint| *version >= checkpoint)
                && snapshot.log_segment().has_replay_after(*version)
        })
    {
        return MetadataReplayBaseSelection::Crc {
            version,
            tail_commit_count: snapshot.version().saturating_sub(version),
            files,
        };
    }

    match checkpoint_version {
        Some(version) => MetadataReplayBaseSelection::Checkpoint { version },
        None => MetadataReplayBaseSelection::LogOnly,
    }
}

/// Reconciled table state from which metadata replay starts.
pub(in crate::scan) enum ResolvedMetadataReplayBase {
    /// Complete live file state from a CRC at least as new as the checkpoint.
    Crc { version: Version, files: Vec<Add> },
    /// Checkpoint replay base, or an empty base when no checkpoint exists.
    Checkpoint {
        version: Option<Version>,
        info: Option<Arc<CheckpointInfo>>,
    },
}

impl ResolvedMetadataReplayBase {
    /// Select the newest eligible metadata base and resolve checkpoint information only when
    /// needed.
    pub(in crate::scan) fn try_new(
        snapshot: &Snapshot,
        engine: &dyn Engine,
        use_compactions: bool,
        report: &mut ScanPlanReport,
    ) -> KernelResult<Self> {
        let selection = select_metadata_replay_base(snapshot, use_compactions);
        report.metadata_planning.replay_base = Some(selection.metrics_replay_base());
        report.metadata_planning.base_version = selection.base_version();

        let version = match selection {
            MetadataReplayBaseSelection::Crc { version, files, .. } => {
                return Ok(Self::Crc {
                    version,
                    files: files.to_vec(),
                });
            }
            MetadataReplayBaseSelection::Checkpoint { version } => Some(version),
            MetadataReplayBaseSelection::LogOnly => None,
        };
        let info = if let Some(resolved) = snapshot.checkpoint_info_with_metrics(engine) {
            report.checkpoint = Some(resolved.metrics);
            Some(resolved.result?)
        } else {
            None
        };
        Ok(Self::Checkpoint { version, info })
    }

    /// Starting state selected for metadata replay.
    pub(in crate::scan) fn kind(&self) -> ReplayBase {
        match self {
            Self::Crc { .. } => ReplayBase::Crc,
            Self::Checkpoint {
                version: Some(_), ..
            } => ReplayBase::Checkpoint,
            Self::Checkpoint { version: None, .. } => ReplayBase::Empty,
        }
    }

    /// Exclusive lower bound for commit replay; `None` replays all available commits.
    pub(in crate::scan) fn version(&self) -> Option<Version> {
        match self {
            Self::Crc { version, .. } => Some(*version),
            Self::Checkpoint { version, .. } => *version,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use url::Url;

    use super::*;
    use crate::Result;
    use crate::crc::Crc;
    use crate::engine::DelegatingEngine;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::engine::sync::SyncEngine;
    use crate::plans::Operation as PlanOperation;
    use crate::plans::ir::nodes::Operator;
    use crate::scan::ScanMetadataReplayBase;
    use crate::scan::scan_plan::tests::log_segment;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::unit_test_utils::adaptive_metadata_fixtures::{
        commit_files, create_adaptive_metadata_table,
    };
    use crate::unit_test_utils::{assert_scan_plan_metrics, load_test_table};

    type ReplayBaseFixture = (Arc<dyn Engine>, Arc<Snapshot>, Option<tempfile::TempDir>);

    fn assert_replay_base_signal_matches_report(
        snapshot: &Snapshot,
        engine: &dyn Engine,
        use_compactions: bool,
    ) -> Result<ScanPlanReport> {
        let signal = snapshot.reader().get_scan_metadata_replay_base();
        let (expected_replay_base, expected_base_version) = match signal {
            ScanMetadataReplayBase::CrcWithAllFiles { version, .. } => {
                (ReplayBase::Crc, Some(version))
            }
            ScanMetadataReplayBase::Checkpoint => (
                ReplayBase::Checkpoint,
                snapshot.log_segment().checkpoint_version,
            ),
            ScanMetadataReplayBase::LogOnly => (ReplayBase::Empty, None),
            ScanMetadataReplayBase::Unsupported => {
                panic!("unsupported snapshots are tested separately")
            }
        };
        let mut report = ScanPlanReport::new();
        let base =
            ResolvedMetadataReplayBase::try_new(snapshot, engine, use_compactions, &mut report)?;
        assert_eq!(base.kind(), expected_replay_base);
        assert_eq!(base.version(), expected_base_version);
        assert_eq!(
            report.metadata_planning.replay_base,
            Some(expected_replay_base)
        );
        assert_eq!(report.metadata_planning.base_version, expected_base_version);
        Ok(report)
    }

    fn compacted_snapshot(crc_version: Version, keep_commit_5: bool) -> Result<ReplayBaseFixture> {
        let (engine, latest, tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let base = Snapshot::builder_for(latest.table_root())
            .at_version(crc_version)
            .build(engine.as_ref())?;
        let crc = base.crc_at_version().expect("fixture CRC").clone();
        assert!(crc.all_files().is_some());
        let log_root = latest.log_segment().log_root.clone();
        let commits: Vec<_> = (0..=5).map(|v| format!("{log_root}{v:020}.json")).collect();
        let paths: Vec<_> = commits.iter().map(String::as_str).collect();
        let compacted = format!("{log_root}{:020}.{:020}.compacted.json", 4, 5);
        let mut segment = log_segment(log_root.clone(), &paths, None);
        segment.listed.ascending_compaction_files =
            vec![crate::unit_test_utils::create_log_path(&compacted)];
        segment
            .listed
            .ascending_commit_files
            .retain(|p| p.version < 4 || (keep_commit_5 && p.version == 5));
        let segment =
            crate::log_segment::LogSegment::try_new(segment.listed, log_root, Some(5), None)?;
        let target = Snapshot::builder_for(latest.table_root())
            .at_version(5)
            .build(engine.as_ref())?;
        let snapshot = Arc::new(Snapshot::new_with_crc(
            segment,
            target.table_configuration().clone(),
            Some(crc),
            false,
            false,
        )?);
        Ok((engine, snapshot, tempdir))
    }

    #[rstest]
    #[case::without_checkpoint(4, None, true)]
    #[case::equal_to_checkpoint(5, Some(5), true)]
    #[case::without_all_files(5, Some(5), false)]
    fn crc_selection_and_checkpoint_fallback(
        #[case] version: Version,
        #[case] checkpoint_version: Option<Version>,
        #[case] has_all_files: bool,
    ) -> Result<()> {
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let snapshot = Snapshot::builder_for(latest.table_root().clone())
            .at_version(version)
            .build(engine.as_ref())?;
        assert_eq!(
            snapshot.log_segment().checkpoint_version,
            checkpoint_version
        );
        let mut crc = snapshot.crc_at_version().expect("fixture CRC").clone();
        let mut engine = DelegatingEngine::new(engine);
        if has_all_files {
            engine = engine.without_plan_executor();
        } else {
            Arc::make_mut(&mut crc).all_files = None;
        }
        let segment = snapshot.log_segment().clone();
        let config = snapshot.table_configuration().clone();
        let crc = Some(crc);
        let snapshot = Arc::new(Snapshot::new_with_crc(segment, config, crc, false, false)?);
        let scan = snapshot.scan_builder().build()?;
        assert_eq!(
            scan.snapshot.reader().get_scan_metadata_replay_base(),
            if has_all_files {
                ScanMetadataReplayBase::CrcWithAllFiles {
                    version,
                    tail_commit_count: 0,
                }
            } else {
                ScanMetadataReplayBase::Checkpoint
            }
        );
        assert!(scan.snapshot.cached_checkpoint_info().is_none());
        let mut report = ScanPlanReport::new();
        let base = ResolvedMetadataReplayBase::try_new(&scan.snapshot, &engine, true, &mut report)?;
        let kind = if has_all_files {
            ReplayBase::Crc
        } else {
            ReplayBase::Checkpoint
        };
        assert_eq!(base.kind(), kind);
        assert_eq!(report.metadata_planning.replay_base, Some(kind));
        assert_eq!(report.metadata_planning.base_version, Some(version));
        assert_eq!(base.version(), Some(version));
        assert_eq!(
            scan.snapshot.cached_checkpoint_info().is_some(),
            !has_all_files
        );
        Ok(())
    }

    #[test]
    fn replay_base_signal_reports_log_only_without_checkpoint_or_crc() -> Result<()> {
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let loaded = Snapshot::builder_for(latest.table_root().clone())
            .at_version(4)
            .build(engine.as_ref())?;
        assert_eq!(loaded.log_segment().checkpoint_version, None);
        let snapshot = Snapshot::new(
            loaded.log_segment().clone(),
            loaded.table_configuration().clone(),
        )?;

        assert_eq!(
            snapshot.reader().get_scan_metadata_replay_base(),
            ScanMetadataReplayBase::LogOnly
        );
        assert!(snapshot.cached_checkpoint_info().is_none());
        Ok(())
    }

    #[test]
    fn replay_base_signal_reports_stale_crc_with_tail_count() -> Result<()> {
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let target = Snapshot::builder_for(latest.table_root().clone())
            .at_version(5)
            .build(engine.as_ref())?;
        let base = Snapshot::builder_for(latest.table_root().clone())
            .at_version(4)
            .build(engine.as_ref())?;
        let crc = base.base_crc().expect("version 4 CRC").clone();
        assert!(crc.all_files().is_some());
        let log_root = latest.log_segment().log_root.clone();
        let commits: Vec<_> = (0..=5)
            .map(|version| format!("{log_root}{version:020}.json"))
            .collect();
        let paths: Vec<_> = commits.iter().map(String::as_str).collect();
        let segment = log_segment(log_root, &paths, None);
        let snapshot = Snapshot::new_with_crc(
            segment,
            target.table_configuration().clone(),
            Some(crc),
            false,
            false,
        )?;

        assert_eq!(
            snapshot.reader().get_scan_metadata_replay_base(),
            ScanMetadataReplayBase::CrcWithAllFiles {
                version: 4,
                tail_commit_count: 1,
            }
        );
        assert!(snapshot.cached_checkpoint_info().is_none());
        Ok(())
    }

    #[rstest]
    #[case::exact_crc("exact_crc", true)]
    #[case::stale_crc_with_tail("stale_crc_with_tail", true)]
    #[case::crc_without_all_files("crc_without_all_files", true)]
    #[case::checkpoint_only("checkpoint_only", true)]
    #[case::log_only("log_only", true)]
    #[case::tail_covered_only_by_compaction("tail_covered_only_by_compaction", false)]
    #[case::compaction_spans_crc("compaction_spans_crc", false)]
    fn replay_base_signal_matches_planner_report(
        #[case] fixture: &str,
        #[case] use_compactions: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = match fixture {
            "exact_crc" => {
                let (engine, latest, tempdir) =
                    load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
                let snapshot = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(5)
                    .build(engine.as_ref())?;
                (engine, snapshot, tempdir)
            }
            "stale_crc_with_tail" => {
                let (engine, latest, tempdir) =
                    load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
                let target = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(5)
                    .build(engine.as_ref())?;
                let base = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(4)
                    .build(engine.as_ref())?;
                let crc = base.base_crc().expect("version 4 CRC").clone();
                let log_root = latest.log_segment().log_root.clone();
                let commits: Vec<_> = (0..=5)
                    .map(|version| format!("{log_root}{version:020}.json"))
                    .collect();
                let paths: Vec<_> = commits.iter().map(String::as_str).collect();
                let segment = log_segment(log_root, &paths, None);
                let snapshot = Arc::new(Snapshot::new_with_crc(
                    segment,
                    target.table_configuration().clone(),
                    Some(crc),
                    false,
                    false,
                )?);
                (engine, snapshot, tempdir)
            }
            "crc_without_all_files" => {
                let (engine, latest, tempdir) =
                    load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
                let loaded = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(5)
                    .build(engine.as_ref())?;
                let mut crc = loaded.crc_at_version().expect("fixture CRC").clone();
                Arc::make_mut(&mut crc).all_files = None;
                let snapshot = Arc::new(Snapshot::new_with_crc(
                    loaded.log_segment().clone(),
                    loaded.table_configuration().clone(),
                    Some(crc),
                    false,
                    false,
                )?);
                (engine, snapshot, tempdir)
            }
            "checkpoint_only" => {
                let (engine, latest, tempdir) =
                    load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
                let loaded = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(5)
                    .build(engine.as_ref())?;
                let snapshot = Arc::new(Snapshot::new(
                    loaded.log_segment().clone(),
                    loaded.table_configuration().clone(),
                )?);
                (engine, snapshot, tempdir)
            }
            "log_only" => {
                let (engine, latest, tempdir) =
                    load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
                let loaded = Snapshot::builder_for(latest.table_root().clone())
                    .at_version(4)
                    .build(engine.as_ref())?;
                let snapshot = Arc::new(Snapshot::new(
                    loaded.log_segment().clone(),
                    loaded.table_configuration().clone(),
                )?);
                (engine, snapshot, tempdir)
            }
            "tail_covered_only_by_compaction" => compacted_snapshot(3, false)?,
            "compaction_spans_crc" => compacted_snapshot(4, false)?,
            _ => unreachable!("unknown fixture"),
        };
        let report =
            assert_replay_base_signal_matches_report(&snapshot, engine.as_ref(), use_compactions)?;
        if matches!(
            snapshot.reader().get_scan_metadata_replay_base(),
            ScanMetadataReplayBase::CrcWithAllFiles { .. }
        ) {
            assert!(report.checkpoint.is_none());
        }
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn replay_base_signal_is_unsupported_for_adaptive_metadata() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let table_root = Url::parse("memory:///scan-replay-base-amt/").unwrap();
        create_adaptive_metadata_table(engine.as_ref(), &table_root, &[]);
        commit_files(engine.as_ref(), &table_root, &["a.parquet"], &[]);
        let snapshot = Snapshot::builder_for(table_root).build(engine.as_ref())?;
        assert!(snapshot.has_adaptive_metadata());
        assert_eq!(
            snapshot.reader().get_scan_metadata_replay_base(),
            ScanMetadataReplayBase::Unsupported
        );
        Ok(())
    }

    #[rstest]
    #[case::crc_before_compaction(3, true)]
    #[case::crc_inside_compaction(4, false)]
    fn compacted_hint_crc_base_requires_a_replayable_tail(
        #[case] crc_version: Version,
        #[case] use_crc: bool,
    ) -> Result<()> {
        // Given a CRC with allFiles and a compaction covering versions 4 and 5.
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let base = Snapshot::builder_for(latest.table_root())
            .at_version(crc_version)
            .build(engine.as_ref())?;
        let crc = base.crc_at_version().expect("fixture CRC").clone();
        assert!(crc.all_files().is_some());
        let log_root = latest.log_segment().log_root.clone();
        let commits: Vec<_> = (0..=5).map(|v| format!("{log_root}{v:020}.json")).collect();
        let paths: Vec<_> = commits.iter().map(String::as_str).collect();
        let compacted = format!("{log_root}{:020}.{:020}.compacted.json", 4, 5);
        let mut segment = log_segment(log_root.clone(), &paths, None);
        segment.listed.ascending_compaction_files =
            vec![crate::unit_test_utils::create_log_path(&compacted)];
        segment
            .listed
            .ascending_commit_files
            .retain(|p| p.version < 4);
        let segment =
            crate::log_segment::LogSegment::try_new(segment.listed, log_root, Some(5), None)?;
        let target = Snapshot::builder_for(latest.table_root())
            .at_version(5)
            .build(engine.as_ref())?;
        let snapshot = Snapshot::new_with_crc(
            segment,
            target.table_configuration().clone(),
            Some(crc),
            false,
            false,
        )?;
        // When selecting the scan replay base.
        let selected = ResolvedMetadataReplayBase::try_new(
            &snapshot,
            engine.as_ref(),
            true,
            &mut ScanPlanReport::new(),
        )?;
        // Then the CRC is usable only when its tail does not split the compaction.
        assert_eq!(
            matches!(selected, ResolvedMetadataReplayBase::Crc { .. }),
            use_crc
        );
        Ok(())
    }

    #[rstest]
    #[case::base_only(4, false, 4)]
    #[case::base_plus_commit(5, false, 5)]
    #[case::empty_base_only(4, true, 0)]
    #[case::empty_base_plus_commit(5, true, 1)]
    fn crc_bounds_replay_to_newer_commits(
        #[case] target_version: Version,
        #[case] empty_crc: bool,
        #[case] expected_rows: usize,
    ) -> Result<()> {
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let target = Snapshot::builder_for(latest.table_root().clone())
            .at_version(target_version)
            .build(engine.as_ref())?;
        let base = Snapshot::builder_for(latest.table_root().clone())
            .at_version(4)
            .build(engine.as_ref())?;
        let base_crc = base.base_crc().expect("version 4 CRC");
        let version = base_crc.version;
        let files = base_crc.all_files().expect("CRC allFiles");
        let crc = Some(Arc::new(Crc {
            version,
            all_files: Some(if empty_crc { vec![] } else { files.to_vec() }),
            ..Default::default()
        }));
        let log_root = latest.log_segment().log_root.clone();
        let commits: Vec<_> = (0..=target_version)
            .map(|version| format!("{log_root}{version:020}.json"))
            .collect();
        let paths: Vec<_> = commits.iter().map(String::as_str).collect();
        let segment = log_segment(log_root, &paths, None);
        let config = target.table_configuration().clone();
        let snapshot = Arc::new(Snapshot::new_with_crc(segment, config, crc, false, false)?);
        let scan = snapshot.scan_builder().build()?;
        let mut num_plan_nodes = 0;
        let plan = assert_scan_plan_metrics(
            || {
                scan.declarative_metadata_scan_plan(
                    &DelegatingEngine::new(engine.clone()).without_plan_executor(),
                )
            },
            |event| {
                num_plan_nodes = event.num_plan_nodes;
                let report = &event.metadata_planning;
                assert_eq!(report.replay_base, Some(ReplayBase::Crc));
                assert_eq!(report.base_version, Some(version));
                assert!(event.checkpoint.is_none());
                let bounds = (target_version > version).then_some((version + 1, target_version));
                assert_eq!(
                    report.commit_start_version.zip(report.commit_end_version),
                    bounds
                );
            },
        )?;
        assert_eq!(
            num_plan_nodes,
            plan.as_ref().map_or(0, |plan| plan.nodes.len() as u64)
        );
        if expected_rows == 0 {
            assert!(plan.is_none());
            return Ok(());
        }
        let plan = plan.expect("non-empty");

        let json_paths: Vec<_> = plan
            .nodes
            .iter()
            .flat_map(|node| match &node.op {
                Operator::ScanJson(scan) => scan.files.as_slice(),
                _ => &[],
            })
            .map(|file| file.meta.location.to_string())
            .collect();
        assert_eq!(json_paths, commits[(version + 1) as usize..]);

        let row_count = engine
            .plan_executor()
            .expect("plan executor")
            .execute_op(PlanOperation::QueryPlan(plan))?
            .into_data()?
            .try_fold(0, |count, batch| -> KernelResult<_> {
                Ok(count + batch?.try_into_record_batch()?.num_rows())
            })?;
        assert_eq!(row_count, expected_rows);
        Ok(())
    }
}
