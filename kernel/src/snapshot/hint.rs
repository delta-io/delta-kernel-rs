//! Connector-provided state for constructing snapshots without engine I/O.

use std::sync::Arc;

use delta_kernel_derive::internal_api;

use crate::actions::{Metadata, Protocol};
use crate::checkpoint::SelectedCheckpointType;
use crate::crc::{Crc, CrcWithProvenance};
use crate::error::SnapshotHintError;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::log_path::LogPath;
use crate::log_segment::{LogSegment, validate_catalog_version_bounds};
use crate::log_segment_files::{CheckpointHandling, LogSegmentFiles};
use crate::path::{DELTA_LOG_DIR_WITH_SLASH, ParsedLogPath};
use crate::snapshot::{IncrementalReplay, SnapshotCrc, SnapshotCrcProvenance, SnapshotRef};
use crate::table_configuration::TableConfiguration;
use crate::utils::{require, try_parse_uri};
use crate::{KernelError, KernelResult, Result, Snapshot, Version};

/// The freshness claim for the version carried by a [`SnapshotHint`].
///
/// Kernel trusts this value: [`Latest`](Self::Latest) makes
/// [`Snapshot::is_built_as_latest`] true unless a supplied catalog bound is newer than the hinted
/// version, while [`Unverified`](Self::Unverified) makes it false.
/// Connector inputs supply this claim; exports preserve the snapshot's build-time claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
#[internal_api]
pub(crate) enum SnapshotHintFreshness {
    /// The hinted version was not established as latest.
    Unverified,
    /// The hinted version was established as latest when the claim was made.
    Latest,
}

/// Publication state supplied when constructing a [`SnapshotHint`].
///
/// Publication is separate from ratification: staged commits can belong to a snapshot without
/// having been published. Neither the snapshot version nor its freshness establishes publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
#[internal_api]
pub(crate) enum PublicationWatermark {
    /// Infer the highest published commit version from the supplied log paths.
    ///
    /// Staged paths do not count. If no published commit path is supplied, the watermark is
    /// absent.
    InferFromLogPaths,
    /// Record that no published commits were observed, without inferring from paths.
    NoPublishedCommits,
    /// Preserve the highest observed published version independently of the supplied paths.
    ///
    /// Retained paths may omit published commits or still name their staged locations.
    PublishedThrough(Version),
}

/// Complete state for constructing a [`Snapshot`] without engine I/O.
///
/// Kernel validates the log-segment shape, table configuration, and optional CRC consistency
/// before constructing the snapshot. It does not replay the log to verify the supplied state's
/// provenance. It trusts connector-provided freshness unless a supplied catalog bound is newer.
/// The caller must ensure that retained staged commits were ratified. Staged paths in a hint do not
/// by themselves require the caller to supply `max_catalog_version`. Without an explicit target, a
/// catalog-managed snapshot still requires that bound. Explicit targets must not exceed a supplied
/// bound.
///
/// Compaction commits may replace covered original commits when the selected files form a complete,
/// non-overlapping replay cover from a checkpoint or version zero. Such hints support scans and
/// preserve the supplied protocol and metadata without replay. Other state queries may use a
/// current CRC, but log replay for protocol, metadata, transactions, domains, and checkpoints
/// requires original commits. Advancing the snapshot also requires original commits; callers can
/// load a fresh snapshot from storage instead. Incremental scans fall back when their original
/// commits are absent. Original commit file statistics and CRC advancement require the
/// corresponding original commits. Timestamp lookup may require the original commit at the snapshot
/// version because compaction commits do not preserve `commitInfo`. Hints that omit original
/// commits are not supported for adaptive metadata tables (AMT).
///
/// Operations requiring omitted original replay files return
/// [`KernelError::OriginalCommitsUnavailable`], separately from storage read failures.
/// An exception is `Snapshot::compact_log`, which reports gaps in listed original commits as
/// `DELTA_VERSIONS_NOT_CONTIGUOUS`.
#[derive(Debug, Clone)]
#[internal_api]
pub(crate) struct SnapshotHint {
    /// The target table version to construct.
    ///
    /// Historical commits and checkpoints in [`Self::log_segment_files`] may describe earlier
    /// versions.
    version: Version,
    /// The complete set of log files required by the snapshot.
    ///
    /// `latest_crc_file` identifies the latest CRC present in storage and may be older than
    /// `version`.
    log_segment_files: LogSegmentFiles,
    /// The table protocol at `version`.
    protocol: Protocol,
    /// The table metadata at `version`.
    metadata: Metadata,
    /// Optional portable metadata for the selected checkpoint, supplied or resolved.
    last_checkpoint_hint: Option<LastCheckpointHint>,
    /// The optional CRC state resolved at `version`.
    ///
    /// This may have been advanced from an older `latest_crc_file`.
    crc: Option<CrcWithProvenance>,
    /// Whether `version` was established as latest when the hint was captured.
    freshness: SnapshotHintFreshness,
    /// The spec of the checkpoint selected from `log_segment_files`, when the hint's source knew
    /// it. `None` means unknown, not that no checkpoint was selected.
    checkpoint_type: Option<SelectedCheckpointType>,
}

impl SnapshotHint {
    /// Creates a hint for `table_root` at `version` from connector-provided log paths and table
    /// state.
    ///
    /// Every path is validated beneath the table's `_delta_log` root before sorting and grouping
    /// using the same checkpoint-selection logic as storage listing. The connector must
    /// canonicalize every path into the same URL form as `table_root`; Kernel preserves the
    /// supplied locations. Snapshot construction performs the remaining consistency and
    /// table-configuration validation.
    ///
    /// Local table roots, including `file:` URLs, are resolved and canonicalized through the
    /// local filesystem and must refer to an existing directory.
    ///
    /// `publication_watermark` selects path-based inference or an explicit observation that may
    /// no longer be represented by a retained path.
    ///
    /// `checkpoint_type` is the spec of the checkpoint selected from `log_paths`, if known. Pass
    /// `None` when unknown. It is used only when the checkpoint's naming and the table protocol do
    /// not decide the type, and the checkpoint's contents replace it once discovery reads them.
    ///
    /// A snapshot hint can supply a current CRC or omit it. Omitting the status with a CRC
    /// leaves its disk version unspecified. Without a CRC, an omitted, `Absent`, or `Unusable`
    /// status supplies no CRC provenance. Constructing the snapshot hint rejects a stale
    /// status or a status inconsistent with the supplied CRC. Every imported CRC has
    /// [`SnapshotHint`](super::CrcProvenance::SnapshotHint) provenance and keeps the claimed
    /// checksum-file version, if supplied. A matching checksum path in `log_paths` is optional.
    ///
    /// # Errors
    ///
    /// Returns an error if `table_root` is invalid,
    /// [`SnapshotHintError::LogPathOutsideRoot`] if any path is outside `table_root`'s `_delta_log`
    /// root. Returns an error when the supplied paths cannot be grouped into a valid log-segment
    /// file set. Snapshot construction checks that commits and compaction commits cover the replay
    /// range; it rejects gaps and overlapping ranges that cannot be selected as a complete
    /// cover.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        table_root: impl AsRef<str>,
        version: Version,
        publication_watermark: PublicationWatermark,
        log_paths: Vec<LogPath>,
        protocol: Protocol,
        metadata: Metadata,
        last_checkpoint_hint: Option<LastCheckpointHint>,
        crc: Option<Arc<Crc>>,
        freshness: SnapshotHintFreshness,
        checkpoint_type: Option<SelectedCheckpointType>,
        crc_provenance: Option<SnapshotCrcProvenance>,
    ) -> KernelResult<Self> {
        let log_root = try_parse_uri(table_root)?.join(DELTA_LOG_DIR_WITH_SLASH)?;
        let mut parsed_paths: Vec<ParsedLogPath> = log_paths.into_iter().map(Into::into).collect();
        validate_snapshot_hint_paths(parsed_paths.iter(), &log_root)?;
        parsed_paths
            .sort_unstable_by(|a, b| (a.version, &a.filename).cmp(&(b.version, &b.filename)));
        let parsed_paths = parsed_paths.into_iter().map(Ok);
        let mut log_segment_files = LogSegmentFiles::build_log_segment_files(
            parsed_paths,
            Vec::new(),
            0,
            None,
            CheckpointHandling::Adopt,
        )?;
        match publication_watermark {
            PublicationWatermark::InferFromLogPaths => {}
            PublicationWatermark::NoPublishedCommits => {
                log_segment_files.max_published_version = None;
            }
            PublicationWatermark::PublishedThrough(version) => {
                log_segment_files.max_published_version = Some(version);
            }
        }
        Ok(Self {
            version,
            log_segment_files,
            protocol,
            metadata,
            last_checkpoint_hint,
            crc: crc_from_hint(crc, crc_provenance)?,
            freshness,
            checkpoint_type,
        })
    }

    /// Replaces the selected checkpoint's spec.
    #[cfg(all(test, feature = "declarative-plans"))]
    pub(crate) fn with_checkpoint_type(
        mut self,
        checkpoint_type: Option<SelectedCheckpointType>,
    ) -> Self {
        self.checkpoint_type = checkpoint_type;
        self
    }

    /// Returns the selected checkpoint's spec, if the hint's source knew it.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn checkpoint_type(&self) -> Option<SelectedCheckpointType> {
        self.checkpoint_type
    }

    /// Returns the provenance of the current CRC carried by this snapshot hint, if present.
    ///
    /// A CRC supplied without a claim has `SnapshotHint` provenance and no known disk version.
    /// Building the snapshot verifies that a connector-supplied CRC is at the snapshot hint
    /// version.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn crc_provenance(&self) -> Option<SnapshotCrcProvenance> {
        self.crc
            .as_ref()
            .map(|pair| SnapshotCrcProvenance::Current(pair.provenance()))
    }

    /// Returns the version described by this hint.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn version(&self) -> Version {
        self.version
    }

    /// Returns the retained log files, including the observed publication watermark.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn log_segment_files(&self) -> &LogSegmentFiles {
        &self.log_segment_files
    }

    /// Returns the resolved publication observation, never a request for inference.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn publication_watermark(&self) -> PublicationWatermark {
        match self.log_segment_files.max_published_version {
            Some(version) => PublicationWatermark::PublishedThrough(version),
            None => PublicationWatermark::NoPublishedCommits,
        }
    }

    /// Returns the protocol at the hinted version.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn protocol(&self) -> &Protocol {
        &self.protocol
    }

    /// Returns the metadata at the hinted version.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Returns the retained checkpoint hint, if present.
    ///
    /// Hints exported by [`Snapshot::to_snapshot_hint`] retain only a matching checkpoint hint.
    /// Connector-provided inputs are checked when the snapshot is built.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn last_checkpoint_hint(&self) -> Option<&LastCheckpointHint> {
        self.last_checkpoint_hint.as_ref()
    }

    /// Returns the in-memory CRC state, if present.
    ///
    /// Hints exported by [`Snapshot::to_snapshot_hint`] retain only CRC state at the snapshot
    /// version. Connector-provided inputs are checked when the snapshot is built.
    /// See [`Self::crc_provenance`] for its on-disk origin.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn crc(&self) -> Option<&Crc> {
        self.crc.as_ref().map(|pair| pair.crc().as_ref())
    }

    /// Returns the freshness established when the hint was captured.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn freshness(&self) -> SnapshotHintFreshness {
        self.freshness
    }

    pub(crate) fn from_snapshot(snapshot: &Snapshot) -> KernelResult<Self> {
        let segment = snapshot.log_segment();
        let last_checkpoint_hint = segment.checkpoint_hint();
        #[cfg(feature = "declarative-plans")]
        let last_checkpoint_hint = snapshot
            .cached_checkpoint_info()
            .and_then(Option::as_deref)
            .map(|info| info.last_checkpoint())
            .or(last_checkpoint_hint);
        Ok(Self {
            version: snapshot.version(),
            log_segment_files: segment.listed.clone(),
            protocol: snapshot.table_configuration().protocol().clone(),
            metadata: snapshot.table_configuration().metadata().clone(),
            last_checkpoint_hint: last_checkpoint_hint.cloned(),
            crc: match snapshot.crc_provenance() {
                SnapshotCrcProvenance::Current(_) => snapshot.crc.base_with_provenance(),
                _ => None,
            },
            checkpoint_type: snapshot.known_checkpoint_type(),
            freshness: if snapshot.is_built_as_latest() {
                SnapshotHintFreshness::Latest
            } else {
                SnapshotHintFreshness::Unverified
            },
        })
    }

    /// Constructs a snapshot from this hint and the supplied builder settings.
    ///
    /// Returns an error for conflicting settings, invalid table roots, or inconsistent hint state.
    pub(super) fn build(
        self: Box<Self>,
        table_root: Option<String>,
        requested_version: Option<Version>,
        log_tail: Vec<LogPath>,
        max_catalog_version: Option<Version>,
        incremental_replay: IncrementalReplay,
    ) -> Result<SnapshotRef> {
        require!(
            log_tail.is_empty(),
            KernelError::from(SnapshotHintError::LogTail).into()
        );
        require!(
            incremental_replay.is_disabled(),
            KernelError::from(SnapshotHintError::IncrementalReplay).into()
        );
        if let Some(version) = requested_version {
            require!(
                version == self.version,
                KernelError::from(SnapshotHintError::VersionMismatch {
                    requested: version,
                    hint: self.version,
                })
                .into()
            );
        } else if let Some(max_catalog_version) = max_catalog_version {
            require!(
                max_catalog_version == self.version,
                KernelError::from(SnapshotHintError::MaxCatalogVersionMismatch {
                    max_catalog_version,
                    hint: self.version,
                })
                .into()
            );
        }

        let table_root = table_root.ok_or_else(|| {
            KernelError::internal_error(
                "SnapshotBuilder with a snapshot hint must have a table root",
            )
        })?;
        let table_url = try_parse_uri(table_root)?;
        let log_root = table_url
            .join(DELTA_LOG_DIR_WITH_SLASH)
            .map_err(KernelError::from)?;
        let SnapshotHint {
            version,
            log_segment_files,
            protocol,
            metadata,
            last_checkpoint_hint,
            crc,
            freshness,
            checkpoint_type,
            ..
        } = *self;
        let built_as_latest = freshness == SnapshotHintFreshness::Latest
            && max_catalog_version.is_none_or(|max| max <= version);
        // Retained staged paths can remain after a published downgrade. Their presence alone does
        // not impose the MCV requirement for newly supplied catalog tails.
        validate_catalog_version_bounds(requested_version, max_catalog_version, Some(version))?;

        // Construction validates every path against one root, and grouping preserves locations.
        // One retained path suffices to reject a hint attached to a different table's builder.
        // LogSegment::try_new below rejects empty replay history.
        validate_snapshot_hint_paths(log_segment_files.iter_all_paths().take(1), &log_root)?;
        let log_segment = LogSegment::try_new(
            log_segment_files,
            log_root,
            Some(version),
            last_checkpoint_hint,
        )
        .map_err(|source| SnapshotHintError::LogSegment {
            source: Box::new(source),
        })
        .map_err(KernelError::from)?;
        // Regular construction derives this field from storage listing. A hint supplies it, so
        // only the hint path needs to validate it explicitly.
        require!(
            log_segment
                .listed
                .max_published_version
                .is_none_or(|published_version| published_version <= version),
            KernelError::from(SnapshotHintError::MaxPublishedVersion { hint: version }).into()
        );
        require!(
            log_segment.checkpoint_version.is_some()
                || log_segment
                    .listed
                    .ascending_commit_files
                    .first()
                    .is_some_and(|p| p.version == 0)
                || log_segment
                    .listed
                    .ascending_compaction_files
                    .first()
                    .is_some_and(|p| p.version == 0),
            KernelError::from(SnapshotHintError::MissingHistoryAnchor).into()
        );
        let table_configuration =
            TableConfiguration::try_new(metadata, protocol, table_url, version)?;
        let crc = match crc {
            Some(pair) => {
                let (crc, provenance) = pair.into_parts();
                require!(
                    crc.version == version,
                    KernelError::from(SnapshotHintError::CrcVersion {
                        crc: crc.version,
                        hint: version,
                    })
                    .into()
                );
                require!(
                    crc.protocol == *table_configuration.protocol(),
                    KernelError::from(SnapshotHintError::CrcProtocol).into()
                );
                require!(
                    crc.metadata == *table_configuration.metadata(),
                    KernelError::from(SnapshotHintError::CrcMetadata).into()
                );
                CrcWithProvenance::from_snapshot_hint(crc, provenance.on_disk_version()).into()
            }
            None => SnapshotCrc::ABSENT,
        };
        let mut snapshot = Snapshot::new_with_crc(
            log_segment,
            table_configuration,
            crc,
            built_as_latest,
            false, /* skipped_new_checkpoints */
        )?;
        snapshot.retained_checkpoint_type = checkpoint_type;
        Ok(snapshot.into())
    }
}

/// Validates a snapshot hint's status against its optional in-memory CRC.
///
/// - Case 1: No CRC. An omitted, `Absent`, or `Unusable` status leaves the snapshot hint empty.
/// - Case 2: CRC with no status. Record `SnapshotHint` provenance with no known disk version.
/// - Case 3: CRC with `Current` status. Its claimed CRC version must match, and any known
///   checksum-file version must be at or before it. Keep the supplied origin until the snapshot is
///   built.
/// - Case 4: Reject all other combinations, including `Stale`. Snapshot construction checks that
///   the CRC describes the snapshot hint's version.
fn crc_from_hint(
    crc: Option<Arc<Crc>>,
    status: Option<SnapshotCrcProvenance>,
) -> KernelResult<Option<CrcWithProvenance>> {
    let crc_version = crc.as_ref().map(|crc| crc.version);
    match (crc, status) {
        (None, None | Some(SnapshotCrcProvenance::Absent | SnapshotCrcProvenance::Unusable)) => {
            Ok(None)
        }
        (Some(crc), None) => Ok(Some(CrcWithProvenance::from_snapshot_hint(crc, None))),
        (Some(crc), Some(SnapshotCrcProvenance::Current(provenance)))
            if crc.version == provenance.crc_version()
                && provenance
                    .on_disk_version()
                    .is_none_or(|disk| disk <= crc.version) =>
        {
            Ok(Some(CrcWithProvenance::from_parts(crc, provenance)))
        }
        (_, Some(claim)) => {
            Err(SnapshotHintError::CrcProvenanceMismatch { claim, crc_version }.into())
        }
    }
}

/// Validates that hinted log locations are beneath the given log root.
fn validate_snapshot_hint_paths<'a>(
    mut paths: impl Iterator<Item = &'a ParsedLogPath>,
    log_root: &url::Url,
) -> KernelResult<()> {
    let log_root = log_root.as_str();
    if let Some(path) = paths.find(|path| !path.location.location.as_str().starts_with(log_root)) {
        return Err(SnapshotHintError::LogPathOutsideRoot {
            path: path.location.location.to_string(),
            log_root: log_root.to_string(),
        }
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::sync::Arc;
    #[cfg(feature = "declarative-plans")]
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use itertools::Itertools;
    #[cfg(feature = "declarative-plans")]
    use test_utils::log_compaction::write_compaction_from_commits;
    #[cfg(feature = "declarative-plans")]
    use test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
    use test_utils::{
        TestAction, actions_to_string, actions_to_string_catalog_managed, add_commit,
        add_staged_commit, assert_result_error_with_message,
    };

    use super::*;
    use crate::cancellation::CancellationTokenRef;
    use crate::engine::CountingEngine;
    #[cfg(feature = "declarative-plans")]
    use crate::engine::DelegatingEngine;
    use crate::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use crate::metrics::ProtocolMetadataSource;
    use crate::metrics::{MeteredDeltaEngine, MetricEvent, SnapshotLoadType};
    use crate::path::LogPathFileType;
    use crate::schema::schema_ref;
    #[cfg(feature = "declarative-plans")]
    use crate::snapshot::IncrementalReplay;
    use crate::snapshot::builder::tests::catalog_managed_tests::{
        create_log_path as create_catalog_log_path, setup_catalog_managed_test,
    };
    use crate::snapshot::builder::tests::{
        create_table, measuring_reporter, scan_paths, setup_test,
    };
    use crate::snapshot::{CrcProvenance, FromTableRoot, SnapshotBuilder};
    use crate::table_features::TableFeature;
    use crate::table_properties::{LOG_RETENTION_DURATION, ParseIntervalError};
    #[cfg(feature = "declarative-plans")]
    use crate::unit_test_utils::load_test_table;
    use crate::unit_test_utils::{
        TestCancellationToken, create_log_path, create_log_path_with_size, is_io_event,
    };
    use crate::utils::FoldWithOption;
    use crate::{Engine, Error, Result};

    fn hint_from_snapshot(
        snapshot: &SnapshotRef,
        freshness: SnapshotHintFreshness,
    ) -> SnapshotHint {
        let mut hint = snapshot.to_snapshot_hint().unwrap();
        hint.freshness = freshness;
        hint
    }

    async fn snapshot_and_hint(
        freshness: SnapshotHintFreshness,
    ) -> KernelResult<
        (Arc<SyncEngine>, String, SnapshotRef, SnapshotHint),
        Box<dyn std::error::Error>,
    > {
        let (engine, store, table_root) = setup_test();
        create_table(&store, &table_root).await?;
        let snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        let _ = snapshot.write_checksum(engine.as_ref())?;
        let snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        let hint = hint_from_snapshot(&snapshot, freshness);
        Ok((engine, table_root, snapshot, hint))
    }

    fn assert_hint_error(
        builder: SnapshotBuilder<FromTableRoot>,
        hint: SnapshotHint,
        engine: &dyn Engine,
        expected: &str,
    ) {
        let error = builder.with_snapshot_hint(hint).build(engine).unwrap_err();
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::SnapshotHint(_))
        ));
        assert!(
            error.to_string().contains(expected),
            "expected error to contain {expected:?}, got {error}"
        );
    }

    fn assert_log_segment_hint_error(result: Result<SnapshotRef>, expected_source: &str) {
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid snapshot hint: supplied log files do not form a valid log segment"
        );
        let Error::Kernel(KernelError::SnapshotHint(source)) = error else {
            panic!("expected SnapshotHint")
        };
        let source = source
            .source()
            .expect("LogSegment error must preserve its source");
        assert!(source.to_string().contains(expected_source));
    }

    #[rstest::rstest]
    #[case::latest(None, SnapshotHintFreshness::Latest)]
    #[case::historical(Some(0), SnapshotHintFreshness::Unverified)]
    #[test_log::test(tokio::test)]
    async fn snapshot_to_hint_preserves_build_time_freshness(
        #[case] version: Option<Version>,
        #[case] expected: SnapshotHintFreshness,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_test();
        create_table(&store, &table_root).await?;
        let mut builder = Snapshot::builder_for(&table_root);
        if let Some(version) = version {
            builder = builder.at_version(version);
        }
        let snapshot = builder.build(engine.as_ref())?;
        let hint = snapshot.to_snapshot_hint()?;
        assert_eq!(hint.freshness, expected);
        assert_eq!(hint.log_segment_files, snapshot.log_segment().listed);
        assert!(hint.crc().is_none());
        Ok(())
    }

    #[rstest::rstest]
    #[case::matching(1, true)]
    #[case::stale(0, false)]
    #[test_log::test(tokio::test)]
    async fn snapshot_to_hint_retains_only_matching_checkpoint_hint(
        #[case] hint_version: Version,
        #[case] expected_present: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.log_segment_files.checkpoint_parts = vec![create_log_path(&format!(
            "{table_root}_delta_log/00000000000000000001.checkpoint.parquet"
        ))];
        hint.last_checkpoint_hint = Some(LastCheckpointHint {
            version: hint_version,
            ..Default::default()
        });
        let snapshot = Snapshot::new_with_crc(
            LogSegment::try_new(
                hint.log_segment_files,
                snapshot.log_segment().log_root.clone(),
                Some(snapshot.version()),
                hint.last_checkpoint_hint,
            )?,
            snapshot.table_configuration().clone(),
            snapshot.crc.clone(),
            false,
            false,
        )?;
        let exported = snapshot.to_snapshot_hint()?;
        assert_eq!(exported.last_checkpoint_hint.is_some(), expected_present);
        assert_eq!(exported.crc(), snapshot.crc_at_version().map(Arc::as_ref));
        let rebuilt = Snapshot::builder_for(table_root)
            .with_snapshot_hint(exported)
            .build(engine.as_ref())?;
        assert_eq!(rebuilt.version(), snapshot.version());
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest::rstest]
    #[case::classic_manifest("v2-classic-checkpoint-parquet")]
    #[case::uuid_manifest("v2-checkpoints-json-with-sidecars")]
    #[case::inline("v2-checkpoints-parquet-without-sidecars")]
    #[case::multipart("v1-multi-part-struct-stats-only")]
    fn resolved_checkpoint_hint_exports_and_rebuilds(
        #[case] table: &str,
        #[values(false, true)] omit_hint: bool,
    ) -> crate::Result<()> {
        // Given: an unresolved snapshot with or without a writer hint.
        let (engine, original, _tempdir) = load_test_table(table)?;
        let mut segment = original.log_segment().clone();
        if omit_hint {
            segment.last_checkpoint_metadata = None;
        }
        let snapshot = Arc::new(Snapshot::new(
            segment,
            original.table_configuration().clone(),
        )?);
        let exported = snapshot.to_snapshot_hint()?;
        assert_eq!(
            exported.last_checkpoint_hint(),
            snapshot.log_segment().checkpoint_hint()
        );
        assert!(snapshot.cached_checkpoint_info().is_none());

        // When: scan planning resolves the checkpoint and its hint is exported.
        snapshot
            .clone()
            .scan_builder()
            .build()?
            .declarative_metadata_scan_plan(engine.as_ref())?;
        let resolved = snapshot
            .cached_checkpoint_info()
            .expect("scan populated checkpoint cache")
            .as_ref()
            .unwrap();
        let mut exported = snapshot.to_snapshot_hint()?;

        // Then: export retains the resolved metadata, which remains readable without an executor.
        assert_eq!(
            exported.last_checkpoint_hint(),
            Some(resolved.last_checkpoint())
        );
        let no_executor = DelegatingEngine::new(engine.clone()).without_plan_executor();
        let cached = snapshot
            .reader()
            .get_checkpoint_info(&no_executor)?
            .unwrap();
        assert!(Arc::ptr_eq(resolved, &cached));
        let portable = serde_json::to_value(exported.last_checkpoint_hint().unwrap()).unwrap();
        let parsed: LastCheckpointHint = serde_json::from_value(portable.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), portable);

        // When: a new snapshot is built using only the portable hint.
        exported.last_checkpoint_hint = Some(parsed);
        let rebuilt = Snapshot::builder_for(snapshot.table_root().clone())
            .with_snapshot_hint(exported)
            .build(&no_executor)?;

        // Then: construction leaves resolution lazy and a getter recovers the complete layout.
        assert!(rebuilt.cached_checkpoint_info().is_none());
        let recovered = rebuilt
            .reader()
            .get_checkpoint_info(engine.as_ref())?
            .unwrap();
        assert_eq!(recovered.kind(), resolved.kind());
        assert_eq!(recovered.leaf_schema(), resolved.leaf_schema());
        assert_eq!(recovered.leaf_file_count(), resolved.leaf_file_count());
        assert_eq!(
            serde_json::to_value(recovered.last_checkpoint()).unwrap(),
            portable
        );
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_to_hint_preserves_log_compaction()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (_engine, table_root, snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.log_segment_files
            .ascending_compaction_files
            .push(create_log_path(&format!(
                "{table_root}_delta_log/00000000000000000000.\
                 00000000000000000001.compacted.json"
            )));
        let snapshot = Snapshot::new_with_crc(
            LogSegment::try_new(
                hint.log_segment_files,
                snapshot.log_segment().log_root.clone(),
                Some(snapshot.version()),
                None,
            )?,
            snapshot.table_configuration().clone(),
            None,
            false,
            false,
        )?;
        let exported = snapshot.to_snapshot_hint()?;
        assert_eq!(
            exported.log_segment_files.ascending_compaction_files,
            snapshot.log_segment().listed.ascending_compaction_files,
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::infer_published(PublicationWatermark::InferFromLogPaths, false, Some(1))]
    #[case::infer_staged_only(PublicationWatermark::InferFromLogPaths, true, None)]
    #[case::explicit_absence(PublicationWatermark::NoPublishedCommits, false, None)]
    #[case::explicit_version(PublicationWatermark::PublishedThrough(0), true, Some(0))]
    fn snapshot_hint_resolves_publication_watermark(
        #[case] watermark: PublicationWatermark,
        #[case] staged: bool,
        #[case] expected: Option<Version>,
    ) {
        let path = if staged {
            "memory:///target/_delta_log/_staged_commits/\
             00000000000000000001.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json"
        } else {
            "memory:///target/_delta_log/00000000000000000001.json"
        };
        let hint = SnapshotHint::try_new(
            "memory:///target/",
            1,
            watermark,
            vec![LogPath::try_new(create_log_path(path).location).unwrap()],
            Protocol::default(),
            Metadata::default(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .unwrap();

        assert_eq!(hint.log_segment_files().max_published_version, expected);
        assert_eq!(
            hint.publication_watermark(),
            expected.map_or(
                PublicationWatermark::NoPublishedCommits,
                PublicationWatermark::PublishedThrough,
            )
        );
    }

    #[rstest::rstest]
    fn snapshot_hint_sorts_caller_supplied_log_paths(
        #[values("memory:///target/", "memory:///target")] table_root: &str,
    ) {
        let log_paths = [
            "memory:///target/_delta_log/00000000000000000001.json",
            "memory:///target/_delta_log/00000000000000000000.00000000000000000001.compacted.json",
            "memory:///target/_delta_log/00000000000000000000.json",
        ]
        .into_iter()
        .map(|path| LogPath::try_new(create_log_path_with_size(path, 1).location))
        .collect::<KernelResult<Vec<_>>>()
        .unwrap();
        let hint = SnapshotHint::try_new(
            table_root,
            1,
            PublicationWatermark::InferFromLogPaths,
            log_paths,
            Protocol::default(),
            Metadata::default(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .unwrap();

        assert_eq!(
            hint.log_segment_files
                .ascending_commit_files
                .iter()
                .map(|path| path.version)
                .collect_vec(),
            vec![0, 1]
        );
        assert_eq!(hint.log_segment_files.ascending_compaction_files.len(), 1);
    }

    #[rstest::rstest]
    #[case::originals(&[0, 1, 2, 3], &[], None, 3, true)]
    #[case::prefix(&[], &[(0, 3)], None, 3, true)]
    #[case::suffix(&[0], &[(1, 3)], None, 3, true)]
    #[case::interior(&[0, 3], &[(1, 2)], None, 3, true)]
    #[case::interior_with_overlapping_originals(&[0, 2], &[(0, 2)], None, 2, true)]
    #[case::after_checkpoint(&[], &[(2, 3)], Some(1), 3, true)]
    #[case::checkpoint_original(&[1], &[(2, 3)], Some(1), 3, true)]
    #[case::adjacent(&[], &[(0, 1), (2, 3)], None, 3, true)]
    #[case::shorter_compaction_completes_cover(&[], &[(0, 2), (0, 3), (3, 5)], None, 5, true)]
    #[case::original_completes_cover(&[0], &[(0, 2), (1, 4)], None, 4, true)]
    #[case::gap(&[0], &[(2, 3)], None, 3, false)]
    #[case::checkpoint_gap(&[], &[(3, 4)], Some(1), 4, false)]
    #[case::overlap_without_suffix(&[], &[(0, 2), (2, 4)], None, 4, false)]
    #[case::overlap_with_suffix(&[3, 4], &[(0, 2), (2, 4)], None, 4, true)]
    #[case::missing_anchor(&[], &[(1, 3)], None, 3, false)]
    #[case::past_target(&[0], &[(1, 3)], None, 2, false)]
    fn compacted_hint_requires_complete_replay_coverage(
        #[case] commits: &[Version],
        #[case] compactions: &[(Version, Version)],
        #[case] checkpoint: Option<Version>,
        #[case] version: Version,
        #[case] valid: bool,
        #[values(false, true)] with_catalog_bound: bool,
    ) -> Result<()> {
        // Given a hint inventory with original commits, compaction commits, and an optional
        // checkpoint.
        let root = "memory:///target/";
        let names = commits
            .iter()
            .map(|v| format!("{v:020}.json"))
            .chain(
                compactions
                    .iter()
                    .map(|(lo, hi)| format!("{lo:020}.{hi:020}.compacted.json")),
            )
            .chain(checkpoint.map(|v| format!("{v:020}.checkpoint.parquet")));
        let paths = names
            .map(|name| {
                LogPath::try_new(
                    create_log_path_with_size(&format!("{root}_delta_log/{name}"), 1).location,
                )
            })
            .try_collect()?;
        let hint = SnapshotHint::try_new(
            root,
            version,
            PublicationWatermark::InferFromLogPaths,
            paths,
            Protocol::try_new_legacy(1, 2)?,
            Metadata::default().with_schema(schema_ref! { nullable "id": INTEGER })?,
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )?;
        // When constructing the snapshot without I/O, with or without a catalog bound.
        let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        let result = Snapshot::builder_for(root)
            .fold_with(
                with_catalog_bound.then_some(version),
                SnapshotBuilder::with_max_catalog_version,
            )
            .with_snapshot_hint(hint.clone())
            .build(&no_io);
        // Then only complete replay coverage is accepted and survives export/rebuild.
        assert_eq!(result.is_ok(), valid, "{result:?}");
        if let Ok(snapshot) = result {
            assert_eq!(snapshot.version(), version);
            let rebuilt = Snapshot::builder_for(root)
                .with_snapshot_hint(snapshot.to_snapshot_hint()?)
                .build(&no_io)?;
            assert_eq!(rebuilt.log_segment(), snapshot.log_segment());

            // When an explicit target or a different bound is supplied, then catalog limits hold.
            if with_catalog_bound {
                for bound in [version, version + 1] {
                    let bounded = Snapshot::builder_for(root)
                        .at_version(version)
                        .with_max_catalog_version(bound)
                        .with_snapshot_hint(hint.clone())
                        .build(&no_io)?;
                    assert_eq!(bounded.log_segment(), snapshot.log_segment());
                }
                assert_result_error_with_message(
                    Snapshot::builder_for(root)
                        .at_version(version)
                        .with_max_catalog_version(version - 1)
                        .with_snapshot_hint(hint.clone())
                        .build(&no_io),
                    "exceeds max catalog version",
                );
                for bound in [version - 1, version + 1] {
                    assert_hint_error(
                        Snapshot::builder_for(root).with_max_catalog_version(bound),
                        hint.clone(),
                        &no_io,
                        "does not match snapshot hint version",
                    );
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    fn compacted_hint_amt_requires_original_commits(#[values(false, true)] originals: bool) {
        // Given an AMT hint with compaction commits and optionally all original commits.
        let root = "memory:///target/";
        let config = crate::unit_test_utils::adaptive_metadata_table_configuration(
            crate::unit_test_utils::test_schema_flat_with_column_mapping(),
            &[],
        );
        let names =
            std::iter::once("00000000000000000000.00000000000000000002.compacted.json".into())
                .chain(
                    (0..=2)
                        .filter(|_| originals)
                        .map(|v| format!("{v:020}.json")),
                );
        let paths = names
            .map(|name| {
                LogPath::try_new(
                    create_log_path_with_size(&format!("{root}_delta_log/{name}"), 1).location,
                )
                .unwrap()
            })
            .collect();
        let hint = SnapshotHint::try_new(
            root,
            2,
            PublicationWatermark::InferFromLogPaths,
            paths,
            config.protocol().clone(),
            config.metadata().clone(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .unwrap();
        // When the hint is built without I/O.
        let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        let result = Snapshot::builder_for(root)
            .with_snapshot_hint(hint)
            .build(&no_io);
        // Then AMT requires the complete original-commit inventory.
        if originals {
            assert!(result.is_ok(), "{result:?}");
        } else {
            assert_result_error_with_message(result, "compaction-only hints for adaptive metadata");
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest::rstest]
    #[case::prefix(&[(0, 3)], false, false, false)]
    #[case::suffix(&[(2, 3)], false, false, false)]
    #[case::after_checkpoint(&[(2, 3)], true, false, false)]
    #[case::adjacent(&[(0, 1), (2, 3)], false, false, false)]
    #[case::overlapping_alternatives(&[(0, 1), (0, 2), (2, 3)], false, false, false)]
    #[case::ict(&[(0, 3)], false, true, false)]
    #[case::prefix_then_originals(&[(0, 1)], false, false, true)]
    #[tokio::test(flavor = "multi_thread")]
    async fn compacted_hint_scans_with_seeded_pm_and_guards_original_only_operations(
        #[case] compactions: &[(Version, Version)],
        #[case] checkpoint: bool,
        #[case] ict: bool,
        #[case] original_tail: bool,
        #[values(false, true)] use_plan: bool,
        #[values(false, true)] retain_latest_commit: bool,
        #[values(None, Some(2), Some(3))] crc_version: Option<Version>,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // Given a table with adds, a remove, transaction/domain state, and optional ICT/checkpoint.
        let table = TestTableBuilder::new()
            .with_log_state(
                LogState::with_latest_version(1).maybe_with_checkpoint_at(checkpoint.then_some(1)),
            )
            .with_features(if ict {
                FeatureSet::new().domain_metadata().ict()
            } else {
                FeatureSet::new().domain_metadata()
            })
            .build()?;
        let root = table.table_root();
        let store = table.store().as_ref();
        let timestamp = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )? + 100;
        for version in [2, 3] {
            let actions = [
                serde_json::json!({"commitInfo": {
                    "operation": "WRITE", "inCommitTimestamp": timestamp + version as i64
                }})
                .to_string(),
                actions_to_string(if version == 3 {
                    vec![
                        TestAction::Add("probe-3.parquet".into()),
                        TestAction::Remove("probe-2.parquet".into()),
                    ]
                } else {
                    vec![TestAction::Add("probe-2.parquet".into())]
                }),
                serde_json::json!({"txn": {"appId": "probe", "version": version}}).to_string(),
                serde_json::json!({"domainMetadata": {
                    "domain": "probe", "configuration": version.to_string(), "removed": false
                }})
                .to_string(),
            ];
            add_commit(root, store, version, actions.join("\n")).await?;
        }
        for &(start, end) in compactions {
            write_compaction_from_commits(root, store, start, end).await?;
        }
        let inner = Arc::new(SyncEngine::new_with_store(table.store().clone()));
        let engine: Arc<dyn Engine> = if use_plan {
            inner
        } else {
            Arc::new(DelegatingEngine::new(inner).without_plan_executor())
        };
        let engine = engine.as_ref();
        let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        let original = Snapshot::builder_for(root).build(engine)?;
        let config = original.table_configuration();
        let mut hint = original.to_snapshot_hint()?;
        hint.crc = None;
        hint.log_segment_files
            .ascending_commit_files
            .retain(|file| {
                !compactions
                    .iter()
                    .any(|&(start, end)| (start..=end).contains(&file.version))
            });
        if !retain_latest_commit && !original_tail {
            hint.log_segment_files.latest_commit_file = None;
        }
        // When covered original commits are omitted from the hint and it is built without I/O.
        let hinted = Snapshot::builder_for(root)
            .with_snapshot_hint(hint)
            .build(&no_io)?;
        // Then the snapshot and its exported hint retain the supplied version and configuration.
        assert_eq!(hinted.version(), 3);
        assert_eq!(hinted.table_configuration(), config);
        let restored = Snapshot::builder_for(root)
            .with_snapshot_hint(hinted.to_snapshot_hint()?)
            .build(&no_io)?;
        assert_eq!(restored.table_configuration(), config);

        // Given an optional CRC base, including stale CRCs injected through the internal API.
        let hinted = if let Some(version) = crc_version {
            let base = Snapshot::builder_for(root)
                .at_version(version)
                .build(engine)?
                .write_checksum(engine)?
                .1;
            Arc::new(Snapshot::new_with_crc(
                hinted.log_segment().clone(),
                hinted.table_configuration().clone(),
                base.crc_at_version().cloned(),
                false,
                false,
            )?)
        } else {
            hinted
        };
        // When both inventories are scanned, then compaction replay preserves adds and removes.
        let expected_paths = scan_paths(original.clone(), engine)?;
        assert!(expected_paths.contains(&"probe-3.parquet".to_owned()));
        assert!(!expected_paths.contains(&"probe-2.parquet".to_owned()));
        assert_eq!(scan_paths(hinted.clone(), engine)?, expected_paths);

        let missing_originals = "original commit metadata is unavailable";
        let scan = hinted.clone().scan_builder().build()?;
        for cached_version in [0, 1, 3] {
            // GIVEN: cached metadata before/at the optional checkpoint, or at the snapshot version.
            let previous = Snapshot::builder_for(root)
                .at_version(cached_version)
                .build(engine)?;
            let cached = previous
                .scan_builder()
                .build()?
                .scan_metadata(engine)?
                .map(|batch| Ok(batch?.scan_files.apply_selection_vector()?))
                .collect::<Result<Vec<_>>>()?;
            if cached_version > 0 {
                assert!(!cached.is_empty());
            }
            let cache_used = Arc::new(AtomicBool::new(false));
            let cache_used_by_scan = cache_used.clone();
            let mut cached = cached.into_iter();
            let cached = std::iter::from_fn(move || {
                cache_used_by_scan.store(true, Ordering::Relaxed);
                cached.next()
            });
            // WHEN: supplying cached metadata to the hinted scan.
            let result = scan.scan_metadata_from(engine, cached_version, cached, None);
            let expect_reuse = cached_version == 3 || (original_tail && cached_version == 1);
            let checkpoint_fallback = checkpoint && cached_version == 0;
            // THEN: reuse needs no replay at the same version, or a complete original commit tail.
            // A newer checkpoint preserves full replay; other missing original commits are errors.
            if expect_reuse || checkpoint_fallback {
                let mut from_cached = Vec::new();
                for batch in result? {
                    from_cached = batch?
                        .visit_scan_files(from_cached, |paths, file| paths.push(file.path))?;
                }
                from_cached.sort();
                assert_eq!(from_cached, expected_paths);
            } else {
                assert_result_error_with_message(result, missing_originals);
            }
            assert_eq!(cache_used.load(Ordering::Relaxed), expect_reuse);
        }
        let incremental = hinted.clone().incremental_scan_builder(1).build(engine)?;
        assert_eq!(incremental.is_some(), original_tail);

        // When state is requested, then a CRC or retained original commits must supply it.
        let segment = hinted.log_segment();
        let reader = hinted.reader();
        let crc = hinted.base_crc();
        let crc_with_provenance = hinted.crc.base_with_provenance();
        if crc_version == Some(3) {
            let pm = segment.read_protocol_metadata_opt(&no_io, crc)?;
            assert_eq!(pm.protocol.as_ref(), Some(config.protocol()));
            assert_eq!(pm.metadata.as_ref(), Some(config.metadata()));
            assert_eq!(reader.get_app_id_version("probe", &no_io)?, Some(3));
            assert_eq!(
                reader.get_domain_metadata("probe", &no_io)?,
                Some("3".to_owned())
            );
        } else {
            assert_result_error_with_message(
                segment.read_protocol_metadata_opt(&no_io, crc),
                missing_originals,
            );
        }
        if original_tail && crc_version == Some(2) {
            assert_eq!(reader.get_app_id_version("probe", engine)?, Some(3));
            assert_eq!(
                reader.get_domain_metadata("probe", engine)?,
                Some("3".to_owned())
            );
            let (advanced, source) = segment
                .try_build_crc_within_budget(
                    engine,
                    crc_with_provenance.as_ref(),
                    IncrementalReplay::Unlimited,
                )?
                .expect("retained original commits advance the CRC beyond the compacted prefix");
            assert_eq!(advanced.version(), 3);
            assert_eq!(source, ProtocolMetadataSource::CrcAdvancedByReplay);
            let written = hinted.write_checksum(engine)?.1;
            assert_eq!(written.crc_at_version(), Some(advanced.crc()));
        } else if crc_version != Some(3) {
            assert_result_error_with_message(
                reader.get_app_id_version("probe", engine),
                missing_originals,
            );
            assert_result_error_with_message(
                reader.get_domain_metadata("probe", engine),
                missing_originals,
            );
            assert!(
                segment
                    .try_build_crc_within_budget(
                        engine,
                        crc_with_provenance.as_ref(),
                        IncrementalReplay::Unlimited
                    )?
                    .is_none()
            );
            assert_result_error_with_message(hinted.write_checksum(engine), missing_originals);
        }
        // Then whole-segment operations still reject missing original commits.
        assert!(matches!(
            hinted.log_segment_stats().unwrap_err().without_backtrace(),
            KernelError::OriginalCommitsUnavailable { end_version: 3, .. }
        ));
        assert_result_error_with_message(hinted.checkpoint(engine, None), missing_originals);
        // When reading the timestamp, then the latest original commit or a current ICT CRC is
        // needed.
        if original_tail || retain_latest_commit || (ict && crc_version == Some(3)) {
            assert_eq!(
                reader.get_timestamp(engine)?,
                original.reader().get_timestamp(engine)?
            );
        } else {
            let error = reader.get_timestamp(engine).unwrap_err();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::OriginalCommitsUnavailable {
                    start_version: 3,
                    end_version: 3
                }
            ));
        }
        // When rebuilding from this snapshot, then only explicit same-version reuse succeeds.
        let reused = Snapshot::builder_from(hinted.clone())
            .at_version(3)
            .build(&no_io)?;
        assert_eq!(reused.table_configuration(), config);
        let (reporter, _guard) = measuring_reporter();
        for (index, version) in [None, Some(4)].into_iter().enumerate() {
            assert_result_error_with_message(
                Snapshot::builder_from(hinted.clone())
                    .fold_with(version, |builder, version| builder.at_version(version))
                    .build(&no_io),
                missing_originals,
            );
            assert_eq!(
                reporter
                    .events()
                    .iter()
                    .filter(|event| matches!(event, MetricEvent::LogSegmentLoadFailure(_)))
                    .count(),
                index + 1,
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::invalid_local_root("file:///invalid%00table/", "Invalid table location")]
    #[case::non_hierarchical_root(
        "mailto:table@example.com",
        "relative URL with a cannot-be-a-base base"
    )]
    fn snapshot_hint_rejects_invalid_table_roots(
        #[case] table_root: &str,
        #[case] expected_error: &str,
    ) {
        let result = SnapshotHint::try_new(
            table_root,
            0,
            PublicationWatermark::InferFromLogPaths,
            Vec::new(),
            Protocol::default(),
            Metadata::default(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        );
        assert_result_error_with_message(result, expected_error);
    }

    #[rstest::rstest]
    #[case::published_commit("00000000000000000008.json", Some(8))]
    #[case::staged_commit(
        "_staged_commits/00000000000000000008.11111111-1111-1111-1111-111111111111.json",
        None
    )]
    #[case::checkpoint("00000000000000000008.checkpoint.parquet", None)]
    #[case::incomplete_checkpoint(
        "00000000000000000008.checkpoint.0000000001.0000000002.parquet",
        None
    )]
    #[case::crc("00000000000000000008.crc", None)]
    #[case::compacted("00000000000000000007.00000000000000000008.compacted.json", None)]
    fn snapshot_hint_validates_paths_discarded_by_checkpoint_selection(
        #[case] filename: &str,
        #[case] expected_published_version: Option<Version>,
        #[values(false, true)] foreign_table: bool,
        #[values(false, true)] reverse_paths: bool,
    ) -> Result<()> {
        const TABLE_ROOT: &str = "memory:///target/";
        const LOG_ROOT: &str = "memory:///target/_delta_log/";

        let supplied_root = if foreign_table {
            "memory:///other/_delta_log/"
        } else {
            LOG_ROOT
        };
        let supplied = format!("{supplied_root}{filename}");
        let mut log_paths = [
            supplied.as_str(),
            "memory:///target/_delta_log/00000000000000000010.checkpoint.parquet",
        ]
        .into_iter()
        .map(|path| LogPath::try_new(create_log_path_with_size(path, 1).location))
        .collect::<KernelResult<Vec<_>>>()?;
        if reverse_paths {
            log_paths.reverse();
        }
        let (engine, _store, _table_root) = setup_test();
        let result = SnapshotHint::try_new(
            TABLE_ROOT,
            10,
            PublicationWatermark::InferFromLogPaths,
            log_paths,
            Protocol::try_new_legacy(1, 2)?,
            Metadata::default().with_schema(schema_ref! { nullable "id": INTEGER })?,
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .map_err(Error::from)
        .and_then(|hint| {
            SnapshotBuilder::new_for(TABLE_ROOT)
                .with_snapshot_hint(hint)
                .build(engine.as_ref())
        });

        if foreign_table {
            assert!(matches!(
                result.unwrap_err(),
                Error::Kernel(KernelError::SnapshotHint(source))
                    if matches!(
                        &*source,
                        SnapshotHintError::LogPathOutsideRoot { path, log_root }
                            if path == &supplied && log_root == LOG_ROOT
                    )
            ));
        } else {
            let snapshot = result?;
            let segment = snapshot.log_segment();
            assert_eq!(segment.checkpoint_version, Some(10));
            assert!(segment.listed.ascending_commit_files.is_empty());
            assert!(segment.listed.latest_commit_file.is_none());
            assert!(segment.listed.latest_crc_file.is_none());
            assert_eq!(
                segment.listed.max_published_version,
                expected_published_version
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::commit_only(0, &["00000000000000000000.json"])]
    #[case::checkpoint_only(10, &["00000000000000000010.checkpoint.parquet"])]
    #[case::checkpoint_and_commit(
        11,
        &[
            "00000000000000000010.checkpoint.parquet",
            "00000000000000000011.json",
        ]
    )]
    fn snapshot_hint_build_validates_the_hint_table_root(
        #[case] version: Version,
        #[case] filenames: &[&str],
        #[values("memory:///target/", "memory:///other/")] builder_table_root: &str,
    ) {
        const TABLE_ROOT: &str = "memory:///target/";
        let log_paths = filenames
            .iter()
            .map(|filename| {
                let supplied = format!("{TABLE_ROOT}_delta_log/{filename}");
                LogPath::try_new(create_log_path_with_size(&supplied, 1).location).unwrap()
            })
            .collect_vec();
        let hint = SnapshotHint::try_new(
            TABLE_ROOT,
            version,
            PublicationWatermark::InferFromLogPaths,
            log_paths,
            Protocol::try_new_legacy(1, 2).unwrap(),
            Metadata::default()
                .with_schema(schema_ref! { nullable "id": INTEGER })
                .unwrap(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .unwrap();
        let first_retained_path = hint
            .log_segment_files
            .iter_all_paths()
            .next()
            .unwrap()
            .location
            .location
            .to_string();
        let (engine, _store, _table_root) = setup_test();
        let result = SnapshotBuilder::new_for(builder_table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref());
        if builder_table_root == TABLE_ROOT {
            let snapshot = result.unwrap();
            assert_eq!(snapshot.version(), version);
            assert_eq!(snapshot.table_root().as_str(), TABLE_ROOT);
        } else {
            assert!(matches!(
                result.unwrap_err(),
                Error::Kernel(KernelError::SnapshotHint(source))
                    if matches!(
                        &*source,
                        SnapshotHintError::LogPathOutsideRoot { path, log_root }
                            if path == &first_retained_path
                                && log_root == "memory:///other/_delta_log/"
                    )
            ));
        }
    }

    #[rstest::rstest]
    fn snapshot_hint_build_rejects_empty_replay_history(
        #[values("memory:///target/", "memory:///other/")] builder_table_root: &str,
    ) {
        let hint = SnapshotHint::try_new(
            "memory:///target/",
            0,
            PublicationWatermark::InferFromLogPaths,
            Vec::new(),
            Protocol::default(),
            Metadata::default(),
            None,
            None,
            SnapshotHintFreshness::Unverified,
            None,
            None,
        )
        .unwrap();
        let (engine, _store, _table_root) = setup_test();
        assert_log_segment_hint_error(
            SnapshotBuilder::new_for(builder_table_root)
                .with_snapshot_hint(hint)
                .build(engine.as_ref()),
            "No table version found",
        );
    }

    #[derive(Clone, Copy)]
    enum SnapshotHintPathField {
        AscendingCommit,
        AscendingCompaction,
        CheckpointPart,
        LatestCrc,
        LatestCommit,
    }

    #[rstest::rstest]
    #[case::commit(
        SnapshotHintPathField::AscendingCommit,
        "memory:///target/_delta_log/00000000000000000001.json",
        true
    )]
    #[case::checkpoint(
        SnapshotHintPathField::CheckpointPart,
        "memory:///target/_delta_log/00000000000000000001.checkpoint.parquet",
        true
    )]
    #[case::crc(
        SnapshotHintPathField::LatestCrc,
        "memory:///target/_delta_log/00000000000000000001.crc",
        true
    )]
    #[case::staged_commit(
        SnapshotHintPathField::LatestCommit,
        concat!(
            "memory:///target/_delta_log/_staged_commits/",
            "00000000000000000001.11111111-1111-1111-1111-111111111111.json"
        ),
        true
    )]
    #[case::different_table(
        SnapshotHintPathField::AscendingCommit,
        "memory:///other/_delta_log/00000000000000000001.json",
        false
    )]
    #[case::different_scheme(
        SnapshotHintPathField::AscendingCommit,
        "s3a://target/_delta_log/00000000000000000001.json",
        false
    )]
    #[case::root_prefix_collision(
        SnapshotHintPathField::AscendingCommit,
        "memory:///target/_delta_log_suffix/00000000000000000001.json",
        false
    )]
    #[case::compaction_outside_root(
        SnapshotHintPathField::AscendingCompaction,
        concat!(
            "memory:///other/_delta_log/",
            "00000000000000000001.00000000000000000002.compacted.json"
        ),
        false
    )]
    #[case::checkpoint_outside_root(
        SnapshotHintPathField::CheckpointPart,
        "memory:///other/_delta_log/00000000000000000001.checkpoint.parquet",
        false
    )]
    #[case::crc_outside_root(
        SnapshotHintPathField::LatestCrc,
        "memory:///other/_delta_log/00000000000000000001.crc",
        false
    )]
    #[case::latest_commit_outside_root(
        SnapshotHintPathField::LatestCommit,
        "memory:///other/_delta_log/00000000000000000001.json",
        false
    )]
    fn snapshot_hint_paths_must_be_beneath_the_builder_log_root(
        #[case] field: SnapshotHintPathField,
        #[case] supplied: &str,
        #[case] expected_valid: bool,
    ) {
        const LOG_ROOT: &str = "memory:///target/_delta_log/";

        let path = create_log_path(supplied);
        let mut files = LogSegmentFiles::default();
        match field {
            SnapshotHintPathField::AscendingCommit => files.ascending_commit_files.push(path),
            SnapshotHintPathField::AscendingCompaction => {
                files.ascending_compaction_files.push(path)
            }
            SnapshotHintPathField::CheckpointPart => files.checkpoint_parts.push(path),
            SnapshotHintPathField::LatestCrc => files.latest_crc_file = Some(path),
            SnapshotHintPathField::LatestCommit => files.latest_commit_file = Some(path),
        }

        let result = validate_snapshot_hint_paths(
            files.iter_all_paths(),
            &url::Url::parse(LOG_ROOT).unwrap(),
        );
        if expected_valid {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert!(matches!(
                error,
                KernelError::SnapshotHint(source)
                    if matches!(
                        &*source,
                        SnapshotHintError::LogPathOutsideRoot { path, log_root }
                            if path == supplied && log_root == LOG_ROOT
                    )
            ));
        }
        assert_eq!(
            files
                .iter_all_paths()
                .next()
                .unwrap()
                .location
                .location
                .as_str(),
            supplied
        );
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_build_rejects_a_log_path_outside_the_table_log_root()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        let path = hint
            .log_segment_files
            .ascending_commit_files
            .first_mut()
            .unwrap();
        let supplied = format!("memory:///other/_delta_log/{}", path.filename);
        path.location.location = url::Url::parse(&supplied)?;
        let expected_log_root = format!("{table_root}_delta_log/");

        let result = SnapshotBuilder::new_for(&table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref());

        let error = result.unwrap_err();
        assert!(matches!(
            error,
            Error::Kernel(KernelError::SnapshotHint(source))
                if matches!(
                    &*source,
                    SnapshotHintError::LogPathOutsideRoot { path, log_root }
                        if path == &supplied && log_root == &expected_log_root
                )
        ));
        Ok(())
    }

    #[rstest::rstest]
    #[case::latest(SnapshotHintFreshness::Latest, true)]
    #[case::unverified(SnapshotHintFreshness::Unverified, false)]
    #[test_log::test(tokio::test)]
    async fn complete_snapshot_hint_matches_storage_snapshot_without_child_loads(
        #[case] freshness: SnapshotHintFreshness,
        #[case] expected_built_as_latest: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, storage_snapshot, hint) = snapshot_and_hint(freshness).await?;
        assert!(storage_snapshot.crc_at_version().is_some());

        let token: CancellationTokenRef = Arc::new(TestCancellationToken::cancelled());
        let (reporter, _guard) = measuring_reporter();
        let hinted_snapshot = SnapshotBuilder::new_for(&table_root)
            .with_snapshot_hint(hint)
            .with_correlation_id("hint-request")
            .with_cancellation_token(token)
            .build(engine.as_ref())?;

        assert_eq!(hinted_snapshot.version(), storage_snapshot.version());
        assert_eq!(hinted_snapshot.schema(), storage_snapshot.schema());
        assert_eq!(
            hinted_snapshot.table_configuration().protocol(),
            storage_snapshot.table_configuration().protocol()
        );
        assert_eq!(
            hinted_snapshot.table_configuration().metadata(),
            storage_snapshot.table_configuration().metadata()
        );
        assert_eq!(
            hinted_snapshot.log_segment(),
            storage_snapshot.log_segment()
        );
        assert_eq!(
            hinted_snapshot.crc_at_version(),
            storage_snapshot.crc_at_version()
        );
        assert_eq!(hinted_snapshot.table_root(), storage_snapshot.table_root());
        assert_eq!(
            hinted_snapshot.is_built_as_latest(),
            expected_built_as_latest
        );

        let events = reporter.events();
        assert_eq!(
            events.len(),
            1,
            "hint build must emit only its completion event"
        );
        let MetricEvent::SnapshotBuildSuccess(success) = &events[0] else {
            panic!("expected SnapshotBuildSuccess");
        };
        assert_eq!(success.load_type, SnapshotLoadType::SnapshotHint);
        assert_eq!(success.ctx.correlation_id.as_deref(), Some("hint-request"));
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn complete_snapshot_hint_without_crc_succeeds()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.crc = None;

        let hinted = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())?;
        assert!(hinted.crc_at_version().is_none());
        Ok(())
    }

    #[rstest::rstest]
    #[case::invalid("interval 30 days foo", None)]
    #[case::compound_nanoseconds("interval 1 day 1 nanosecond", Some(Duration::new(86_400, 1)))]
    #[test_log::test(tokio::test)]
    async fn snapshot_hint_validates_retention_properties(
        #[case] value: &str,
        #[case] expected: Option<Duration>,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // GIVEN: a complete hint whose retention property must be validated without log replay.
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.crc = None;
        hint.metadata = hint
            .metadata
            .with_configuration_entry(LOG_RETENTION_DURATION, value);

        // WHEN: the connector supplies the hint directly to snapshot construction.
        let result = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref());

        // THEN: invalid metadata retains its typed diagnostic, while valid nanos retain precision.
        if let Some(expected) = expected {
            assert_eq!(
                result?.table_properties().log_retention_duration,
                Some(expected)
            );
        } else {
            let error = result.unwrap_err();
            let expected = ParseIntervalError::InvalidProperty {
                key: LOG_RETENTION_DURATION.into(),
                value: value.into(),
                source: Box::new(ParseIntervalError::ParseIntError("foo".into())),
            };
            assert!(
                matches!(&error, Error::Kernel(error)
                    if matches!(error.without_backtrace(), KernelError::ParseIntervalError(reason)
                        if reason == &expected)),
                "unexpected snapshot hint error: {error:?}",
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::supported(
        Protocol::try_new_modern(["deletionVectors"], ["deletionVectors"]).unwrap(),
        None,
    )]
    #[case::future_reader_version(
        Protocol::try_new_legacy(4, 2).unwrap(),
        Some("Unsupported minimum reader version 4"),
    )]
    #[case::unknown_reader_feature(
        Protocol::try_new_modern(["futureFeature"], ["futureFeature"]).unwrap(),
        Some("Feature 'futureFeature' is not supported"),
    )]
    #[case::missing_feature_requirement(
        Protocol::try_new_modern(["catalogManaged"], ["catalogManaged"]).unwrap(),
        Some("Feature 'catalogManaged' requires 'inCommitTimestamp' to be enabled"),
    )]
    #[test_log::test(tokio::test)]
    async fn snapshot_hint_validates_reader_protocol(
        #[case] protocol: Protocol,
        #[case] expected_error: Option<&str>,
        #[values(false, true)] with_crc: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.protocol = protocol.clone();
        if with_crc {
            let mut crc = hint.crc().unwrap().clone();
            crc.protocol = protocol;
            hint.crc = crc_from_hint(Some(Arc::new(crc)), hint.crc_provenance())?;
        } else {
            hint.crc = None;
        }

        let result = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref());
        if let Some(expected_error) = expected_error {
            assert_result_error_with_message(result, expected_error);
        } else {
            assert_eq!(result?.version(), snapshot.version());
        }
        Ok(())
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn complete_snapshot_hint_preserves_checkpoint_state()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_test();
        create_table(&store, &table_root).await?;
        let snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        let _ = snapshot.checkpoint(engine.as_ref(), None)?;
        let storage_snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        assert!(
            !storage_snapshot
                .log_segment()
                .listed
                .checkpoint_parts
                .is_empty()
        );
        assert!(
            storage_snapshot
                .log_segment()
                .last_checkpoint_metadata
                .is_some()
        );

        let mut hint = hint_from_snapshot(&storage_snapshot, SnapshotHintFreshness::Unverified);
        hint.log_segment_files.ascending_commit_files.clear();
        hint.log_segment_files.latest_commit_file = None;
        let hinted_snapshot = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())?;
        assert_eq!(
            hinted_snapshot.log_segment().checkpoint_version,
            storage_snapshot.log_segment().checkpoint_version
        );
        assert_eq!(
            hinted_snapshot.log_segment().listed.checkpoint_parts,
            storage_snapshot.log_segment().listed.checkpoint_parts
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::replay_and_latest(true)]
    #[case::latest_only(false)]
    #[test_log::test(tokio::test)]
    async fn snapshot_hint_trusts_retained_staged_ratification_without_catalog_version(
        #[case] include_replay_commit: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        let staged = create_log_path(concat!(
            "memory:///_delta_log/_staged_commits/00000000000000000000.",
            "11111111-1111-1111-1111-111111111111.json"
        ));
        hint.version = 0;
        hint.crc = None;
        hint.last_checkpoint_hint = None;
        let (ascending_commit_files, checkpoint_parts) = if include_replay_commit {
            (vec![staged.clone()], vec![])
        } else {
            (
                vec![],
                vec![create_log_path(
                    "memory:///_delta_log/00000000000000000000.checkpoint.parquet",
                )],
            )
        };
        hint.log_segment_files = LogSegmentFiles {
            ascending_commit_files,
            checkpoint_parts,
            latest_commit_file: Some(staged),
            ..Default::default()
        };

        let snapshot = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref())?;
        assert_eq!(snapshot.version(), 0);
        assert_eq!(snapshot.log_segment().listed, hint.log_segment_files);
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_rejects_published_version_after_hint_version()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.log_segment_files.max_published_version = Some(Version::MAX);

        let err = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())
            .unwrap_err();
        assert!(matches!(err, Error::Kernel(KernelError::SnapshotHint(_))));
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_rejects_malformed_log_segment_and_incompatible_table_state()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;

        let mut gapped = hint.clone();
        gapped.log_segment_files.ascending_commit_files[1] =
            create_log_path("memory:///_delta_log/00000000000000000003.json");
        gapped.log_segment_files.latest_commit_file = Some(create_log_path(
            "memory:///_delta_log/00000000000000000003.json",
        ));
        assert_log_segment_hint_error(
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(gapped)
                .build(engine.as_ref()),
            "Table version 1 is missing",
        );

        let mut inconsistent_path = hint.clone();
        inconsistent_path.log_segment_files.ascending_commit_files[0].version = 1;
        assert_log_segment_hint_error(
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(inconsistent_path)
                .build(engine.as_ref()),
            "Parsed log path fields do not match its location",
        );

        let mut compacted = hint.clone();
        compacted
            .log_segment_files
            .ascending_compaction_files
            .push(create_log_path(
                "memory:///_delta_log/00000000000000000000.00000000000000000001.compacted.json",
            ));
        let rebuilt = SnapshotBuilder::new_for(&table_root)
            .with_snapshot_hint(compacted)
            .build(engine.as_ref())?;
        assert_eq!(rebuilt.version(), hint.version);

        let mut incompatible = hint;
        incompatible.metadata = incompatible
            .metadata
            .with_schema(schema_ref! { nullable "ts": TIMESTAMP_NTZ })?;
        assert_result_error_with_message(
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(incompatible)
                .build(engine.as_ref()),
            "does not have the required 'timestampNtz' feature",
        );
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_rejects_checkpoint_free_history_not_starting_at_version_zero()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.crc = None;
        hint.log_segment_files.ascending_commit_files.remove(0);

        assert_hint_error(
            SnapshotBuilder::new_for(table_root),
            hint,
            engine.as_ref(),
            "snapshot history does not start at version 0",
        );
        Ok(())
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn snapshot_hint_internal_log_invariant_preserves_source()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_test();
        create_table(&store, &table_root).await?;
        let snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        let _ = snapshot.checkpoint(engine.as_ref(), None)?;
        let snapshot = SnapshotBuilder::new_for(&table_root).build(engine.as_ref())?;
        let mut hint = hint_from_snapshot(&snapshot, SnapshotHintFreshness::Unverified);
        hint.log_segment_files.latest_commit_file = Some(create_log_path(
            "memory:///_delta_log/00000000000000000000.json",
        ));

        let err = SnapshotBuilder::new_for(table_root)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())
            .unwrap_err();
        let Error::Kernel(KernelError::SnapshotHint(source)) = err else {
            panic!("expected SnapshotHint")
        };
        let source = source
            .source()
            .expect("LogSegment error must preserve its source");
        assert!(
            source
                .to_string()
                .contains("latest_commit_file version 0 does not match end_version 1")
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::future_disk_version(
        Some(5),
        SnapshotCrcProvenance::Current(CrcProvenance::File { crc_version: 5, on_disk_version: 6 }),
    )]
    #[case::absent_with_crc(Some(5), SnapshotCrcProvenance::Absent)]
    #[case::unusable_with_crc(Some(3), SnapshotCrcProvenance::Unusable)]
    #[case::current_without_crc(
        None,
        SnapshotCrcProvenance::Current(CrcProvenance::SnapshotHint {
            crc_version: 5,
            on_disk_version: None,
        }),
    )]
    #[case::stale_with_crc(
        Some(5),
        SnapshotCrcProvenance::Stale(CrcProvenance::File { crc_version: 5, on_disk_version: 3 }),
    )]
    #[case::stale_without_crc(
        None,
        SnapshotCrcProvenance::Stale(CrcProvenance::File { crc_version: 5, on_disk_version: 3 }),
    )]
    #[case::wrong_crc_version(
        Some(5),
        SnapshotCrcProvenance::Current(CrcProvenance::File { crc_version: 4, on_disk_version: 1 }),
    )]
    fn hint_rejects_inconsistent_crc_provenance(
        #[case] crc_version: Option<Version>,
        #[case] status: SnapshotCrcProvenance,
    ) {
        let err = crc_from_hint(
            crc_version.map(|version| {
                Arc::new(Crc {
                    version,
                    ..Default::default()
                })
            }),
            Some(status),
        )
        .unwrap_err();
        let KernelError::SnapshotHint(err) = err else {
            panic!("expected invalid snapshot hint")
        };
        assert!(matches!(
            *err, SnapshotHintError::CrcProvenanceMismatch { claim, crc_version: actual }
                if claim == status && actual == crc_version
        ));
    }

    #[rstest::rstest]
    #[test_log::test(tokio::test)]
    async fn snapshot_hint_rejects_mismatched_crc_state(
        #[values(false, true)] with_telemetry: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // Given a valid hint with or without telemetry.
        let (engine, table_root, _snapshot, hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        let matching_crc = hint.crc().unwrap().clone();

        // When the CRC version, protocol, or metadata is inconsistent with the hint,
        // then construction reports the same upstream validation errors regardless of telemetry.
        let claim = if with_telemetry {
            hint.crc_provenance()
        } else {
            None
        };
        let wrong_version = Arc::new(Crc {
            version: hint.version - 1,
            ..matching_crc.clone()
        });
        let wrong_version_claim = with_telemetry.then_some(SnapshotCrcProvenance::Current(
            CrcProvenance::SnapshotHint {
                crc_version: wrong_version.version,
                on_disk_version: None,
            },
        ));
        let paths = hint
            .log_segment_files
            .iter_all_paths()
            .unique_by(|path| path.location.location.as_str())
            .map(|p| LogPath::try_new(p.location.clone()))
            .collect::<KernelResult<Vec<_>>>()?;
        let wrong_version_hint = SnapshotHint::try_new(
            &table_root,
            hint.version,
            hint.publication_watermark(),
            paths,
            hint.protocol.clone(),
            hint.metadata.clone(),
            hint.last_checkpoint_hint.clone(),
            Some(wrong_version),
            hint.freshness,
            hint.checkpoint_type,
            wrong_version_claim,
        )?;
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root),
            wrong_version_hint,
            engine.as_ref(),
            "does not match snapshot hint version",
        );

        let mut wrong_protocol = hint.clone();
        wrong_protocol.crc = crc_from_hint(
            Some(Arc::new(Crc {
                protocol: Protocol::try_new_legacy(1, 1)?,
                ..matching_crc.clone()
            })),
            claim,
        )?;
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root),
            wrong_protocol,
            engine.as_ref(),
            "CRC protocol does not match",
        );

        let mut wrong_metadata = hint.clone();
        wrong_metadata.crc = crc_from_hint(
            Some(Arc::new(Crc {
                metadata: Metadata::default(),
                ..matching_crc
            })),
            claim,
        )?;
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root),
            wrong_metadata,
            engine.as_ref(),
            "CRC metadata does not match",
        );

        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_rejects_conflicting_builder_options_and_reports_failure()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, snapshot, hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        let log_path = LogPath::try_new(
            snapshot
                .log_segment()
                .listed
                .latest_commit_file
                .as_ref()
                .unwrap()
                .location
                .clone(),
        )?;

        assert_hint_error(
            SnapshotBuilder::new_for(&table_root).at_version(hint.version - 1),
            hint.clone(),
            engine.as_ref(),
            "does not match snapshot hint version",
        );
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root).with_log_tail(vec![log_path]),
            hint.clone(),
            engine.as_ref(),
            "cannot be combined with a log tail",
        );
        let zero_budget = SnapshotBuilder::new_for(&table_root)
            .with_incremental_crc_replay(IncrementalReplay::UpToCommits(0))
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref())?;
        assert_eq!(zero_budget.version(), hint.version);
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root)
                .with_incremental_crc_replay(IncrementalReplay::UpToCommits(1)),
            hint.clone(),
            engine.as_ref(),
            "cannot be combined with incremental CRC replay",
        );
        let bounded = SnapshotBuilder::new_for(&table_root)
            .with_max_catalog_version(hint.version)
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref())?;
        assert_eq!(bounded.version(), hint.version);

        let (reporter, _guard) = measuring_reporter();
        let result = SnapshotBuilder::new_for(table_root)
            .with_max_catalog_version(hint.version + 1)
            .with_snapshot_hint(hint)
            .build(engine.as_ref());
        assert!(matches!(
            &result,
            Err(Error::Kernel(KernelError::SnapshotHint(_)))
        ));
        assert_result_error_with_message(result, "does not match snapshot hint version");
        let events = reporter.events();
        assert_eq!(events.len(), 1);
        let MetricEvent::SnapshotBuildFailure(failure) = &events[0] else {
            panic!("expected SnapshotBuildFailure");
        };
        assert_eq!(failure.load_type, SnapshotLoadType::SnapshotHint);
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn snapshot_hint_version_must_match_log_segment_end_version()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, table_root, _snapshot, mut hint) =
            snapshot_and_hint(SnapshotHintFreshness::Unverified).await?;
        hint.version -= 1;
        hint.crc = None;

        assert_log_segment_hint_error(
            SnapshotBuilder::new_for(table_root)
                .with_snapshot_hint(hint)
                .build(engine.as_ref()),
            "newer than requested end version",
        );
        Ok(())
    }

    #[test_log::test(tokio::test)]
    async fn time_travel_snapshot_hint_accepts_later_max_catalog_version()
    -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_test();
        add_commit(
            &table_root,
            store.as_ref(),
            0,
            actions_to_string_catalog_managed(vec![TestAction::Metadata]),
        )
        .await?;
        add_commit(
            &table_root,
            store.as_ref(),
            1,
            actions_to_string(vec![TestAction::Add("part-00000-test.parquet".into())]),
        )
        .await?;
        let snapshot = SnapshotBuilder::new_for(&table_root)
            .with_max_catalog_version(1)
            .build(engine.as_ref())?;
        let hint = hint_from_snapshot(&snapshot, SnapshotHintFreshness::Unverified);

        assert_result_error_with_message(
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(hint.clone())
                .build(engine.as_ref()),
            "Max catalog version is required",
        );
        assert_hint_error(
            SnapshotBuilder::new_for(&table_root).with_max_catalog_version(2),
            hint.clone(),
            engine.as_ref(),
            "Max catalog version 2 does not match snapshot hint version 1",
        );
        let latest = SnapshotBuilder::new_for(&table_root)
            .with_max_catalog_version(1)
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref())?;
        assert_eq!(latest.version(), 1);
        assert!(!latest.is_built_as_latest());

        let mut lower_bound_hint = hint.clone();
        lower_bound_hint.freshness = SnapshotHintFreshness::Latest;
        let result = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .with_max_catalog_version(0)
            .with_snapshot_hint(lower_bound_hint)
            .build(engine.as_ref());
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::MaxCatalogVersion(_)))
        ));

        let hinted = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .with_max_catalog_version(2)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())?;
        assert_eq!(hinted.version(), 1);
        assert!(!hinted.is_built_as_latest());

        let originally_latest = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .with_max_catalog_version(2)
            .with_snapshot_hint(snapshot.to_snapshot_hint()?)
            .build(engine.as_ref())?;
        assert_eq!(originally_latest.version(), 1);
        assert!(!originally_latest.is_built_as_latest());
        Ok(())
    }

    #[rstest::rstest]
    #[case::before_downgrade(5)]
    #[case::at_downgrade(4)]
    #[case::after_downgrade(3)]
    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn snapshot_hint_round_trip_after_incremental_downgrade_and_reupgrade(
        #[case] downgrade_version: Version,
        #[values(false, true)] explicit_version: bool,
        #[values(None, Some(2), Some(5))] checkpoint_version: Option<Version>,
        #[values(false, true)] skip_new_checkpoints: bool,
        #[values(IncrementalReplay::Disabled, IncrementalReplay::Unlimited)]
        replay: IncrementalReplay,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_catalog_managed_test().await;
        let engine = Arc::new(MeteredDeltaEngine::new(engine));
        let downgrade_protocol = Protocol::try_new_modern(
            std::iter::empty::<TableFeature>(),
            [TableFeature::InCommitTimestamp],
        )?;
        let commit_actions = |version: Version| {
            let timestamp = 1_587_968_586_154_u64 + version;
            let mut actions = vec![
                serde_json::json!({"commitInfo": {
                    "timestamp": timestamp,
                    "inCommitTimestamp": timestamp,
                    "txnId": format!("test-txn-{version}"),
                    "operation": "WRITE",
                    "operationParameters": {"mode": "Append"},
                    "isBlindAppend": true,
                }})
                .to_string(),
                actions_to_string(vec![TestAction::Add(format!("file_{version}.parquet"))]),
            ];
            if version == downgrade_version {
                actions.push(serde_json::json!({"protocol": downgrade_protocol}).to_string());
            }
            actions.join("\n")
        };
        let staged_version = downgrade_version.min(4);
        for version in 1..staged_version {
            add_commit(
                &table_root,
                store.as_ref(),
                version,
                commit_actions(version),
            )
            .await?;
        }
        if checkpoint_version == Some(2) {
            Snapshot::builder_for(&table_root)
                .at_version(2)
                .with_max_catalog_version(2)
                .build(engine.as_ref())?
                .checkpoint(engine.as_ref(), None)?;
        }
        let staged_path = add_staged_commit(
            &table_root,
            store.as_ref(),
            staged_version,
            commit_actions(staged_version),
        )
        .await?;
        let staged = create_catalog_log_path(&table_root, staged_path);
        let mut cached = Snapshot::builder_for(&table_root)
            .with_log_tail(vec![staged])
            .with_max_catalog_version(staged_version)
            .build(engine.as_ref())?;
        for version in staged_version..=4 {
            add_commit(
                &table_root,
                store.as_ref(),
                version,
                commit_actions(version),
            )
            .await?;
        }
        if cached.version() < 4 {
            cached = Snapshot::builder_from(cached)
                .at_version(4)
                .build(engine.as_ref())?;
        }
        let cached = cached.write_checksum(engine.as_ref())?.1;
        assert_eq!(cached.version(), 4);
        assert_eq!(
            cached.table_configuration().is_catalog_managed(),
            downgrade_version > 4
        );
        let cached_files = cached.log_segment().listed.clone();
        assert!(cached_files.ascending_commit_files.iter().any(|path| {
            path.version == staged_version && path.file_type == LogPathFileType::StagedCommit
        }));

        for version in 5..=6 {
            add_commit(
                &table_root,
                store.as_ref(),
                version,
                commit_actions(version),
            )
            .await?;
        }
        if checkpoint_version == Some(5) {
            Snapshot::builder_for(&table_root)
                .at_version(5)
                .build(engine.as_ref())?
                .checkpoint(engine.as_ref(), None)?;
        }
        let builder = Snapshot::builder_from(cached.clone())
            .fold_with(explicit_version.then_some(6), SnapshotBuilder::at_version)
            .with_incremental_crc_replay(replay);
        let builder = if skip_new_checkpoints {
            builder.skip_new_checkpoints()
        } else {
            builder
        };
        let updated = builder.build(engine.as_ref())?;
        assert_eq!(updated.version(), 6);
        assert!(!updated.table_configuration().is_catalog_managed());
        assert_eq!(cached.log_segment().listed, cached_files);
        let retains_staged = checkpoint_version != Some(5) || skip_new_checkpoints;
        if retains_staged {
            assert_eq!(
                updated.crc_at_version().is_some(),
                replay == IncrementalReplay::Unlimited
            );
        }
        assert_eq!(
            updated
                .log_segment()
                .listed
                .ascending_commit_files
                .iter()
                .any(|path| {
                    path.version == staged_version
                        && path.file_type == LogPathFileType::StagedCommit
                }),
            retains_staged,
        );

        let hinted = {
            let (reporter, _guard) = measuring_reporter();
            let hint = updated.to_snapshot_hint()?;
            assert_eq!(
                hint.publication_watermark(),
                PublicationWatermark::PublishedThrough(6)
            );
            if retains_staged {
                for watermark in [None, Some(staged_version - 1)] {
                    let mut unpublished_hint = hint.clone();
                    unpublished_hint.log_segment_files.max_published_version = watermark;
                    let retained = Snapshot::builder_for(&table_root)
                        .with_snapshot_hint(unpublished_hint)
                        .build(engine.as_ref())?;
                    assert_eq!(retained.version(), 6);
                    assert_eq!(
                        retained.log_segment().listed.max_published_version,
                        watermark
                    );
                }
            }
            let hinted = Snapshot::builder_for(&table_root)
                .with_snapshot_hint(hint.clone())
                .build(engine.as_ref())?;
            let bounded = Snapshot::builder_for(&table_root)
                .with_max_catalog_version(6)
                .with_snapshot_hint(hint)
                .build(engine.as_ref())?;
            assert_eq!(bounded.version(), 6);
            assert!(!reporter.events().iter().any(is_io_event));
            hinted
        };
        assert_eq!(hinted.version(), updated.version());
        assert_eq!(hinted.log_segment().listed, updated.log_segment().listed);
        assert_eq!(hinted.crc_at_version(), updated.crc_at_version());
        let fresh = Snapshot::builder_for(&table_root)
            .fold_with(explicit_version.then_some(6), SnapshotBuilder::at_version)
            .build(engine.as_ref())?;
        assert_eq!(fresh.version(), 6);
        assert_eq!(fresh.table_configuration(), updated.table_configuration());
        for snapshot in [fresh, updated, hinted.clone()] {
            assert_eq!(
                scan_paths(snapshot, engine.as_ref())?,
                (1..=6)
                    .map(|version| format!("file_{version}.parquet"))
                    .collect_vec()
            );
        }

        add_commit(&table_root, store.as_ref(), 7, commit_actions(7)).await?;
        let advanced = Snapshot::builder_from(hinted)
            .at_version(7)
            .with_incremental_crc_replay(replay)
            .build(engine.as_ref())?;
        let rebuilt = Snapshot::builder_for(&table_root)
            .with_snapshot_hint(advanced.to_snapshot_hint()?)
            .build(engine.as_ref())?;
        assert_eq!(rebuilt.version(), 7);
        assert!(!rebuilt.table_configuration().is_catalog_managed());
        assert_eq!(rebuilt.log_segment().listed, advanced.log_segment().listed);

        let upgrade = serde_json::json!({"protocol": Protocol::try_new_modern(
            [TableFeature::CatalogManaged],
            [TableFeature::CatalogManaged, TableFeature::InCommitTimestamp],
        )?});
        add_commit(
            &table_root,
            store.as_ref(),
            8,
            format!("{}\n{upgrade}", commit_actions(8)),
        )
        .await?;
        let staged = add_staged_commit(&table_root, store.as_ref(), 9, commit_actions(9)).await?;
        let tail = vec![create_catalog_log_path(&table_root, staged)];
        let updated = Snapshot::builder_from(rebuilt)
            .with_log_tail(tail.clone())
            .with_max_catalog_version(9)
            .with_incremental_crc_replay(replay)
            .build(engine.as_ref())?;
        let fresh = Snapshot::builder_for(&table_root)
            .with_log_tail(tail)
            .with_max_catalog_version(9)
            .build(engine.as_ref())?;
        assert_eq!(updated.version(), 9);
        assert!(updated.table_configuration().is_catalog_managed());
        assert_eq!(updated.table_configuration(), fresh.table_configuration());
        let hint = updated.to_snapshot_hint()?;
        assert!(matches!(
            Snapshot::builder_for(&table_root)
                .with_snapshot_hint(hint.clone())
                .build(engine.as_ref()),
            Err(Error::Kernel(KernelError::MaxCatalogVersion(_)))
        ));
        let hinted = Snapshot::builder_for(&table_root)
            .at_version(9)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())?;
        for snapshot in [updated, fresh, hinted] {
            assert_eq!(
                scan_paths(snapshot, engine.as_ref())?,
                (1..=9)
                    .map(|version| format!("file_{version}.parquet"))
                    .collect_vec()
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn snapshot_hint_and_cached_snapshot_reuse_ratified_staged_commits_without_io(
        #[values(false, true)] downgrade: bool,
        #[values(false, true)] published: bool,
        #[values(false, true)] checkpointed: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // GIVEN a latest snapshot retaining a ratified catalog commit or downgrade.
        let (engine, store, table_root) = setup_catalog_managed_test().await;
        let engine = Arc::new(MeteredDeltaEngine::new(engine));
        if checkpointed {
            SnapshotBuilder::new_for(&table_root)
                .with_max_catalog_version(0)
                .build(engine.as_ref())?
                .checkpoint(engine.as_ref(), None)?;
        }
        let actions = if downgrade {
            serde_json::json!({
                "protocol": Protocol::try_new_modern(
                    std::iter::empty::<TableFeature>(),
                    [TableFeature::InCommitTimestamp],
                )?
            })
            .to_string()
        } else {
            actions_to_string(vec![TestAction::Add("file_1.parquet".to_string())])
        };
        let staged_path =
            add_staged_commit(&table_root, store.as_ref(), 1, actions.clone()).await?;
        if published {
            add_commit(&table_root, store.as_ref(), 1, actions.clone()).await?;
        }
        let source = SnapshotBuilder::new_for(&table_root)
            .with_log_tail(vec![create_catalog_log_path(&table_root, staged_path)])
            .with_max_catalog_version(1)
            .build(engine.as_ref())?;
        let (reporter, _guard) = measuring_reporter();
        let hint = source.to_snapshot_hint()?;
        assert_eq!(hint.log_segment_files, source.log_segment().listed);

        let without_catalog_version = SnapshotBuilder::new_for(&table_root)
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref());
        if downgrade {
            assert_eq!(
                without_catalog_version?.log_segment().listed,
                source.log_segment().listed
            );
        } else {
            assert_result_error_with_message(
                without_catalog_version,
                "Max catalog version is required",
            );
        }
        for max_catalog_version in [0, 2] {
            assert_hint_error(
                SnapshotBuilder::new_for(&table_root).with_max_catalog_version(max_catalog_version),
                hint.clone(),
                engine.as_ref(),
                &format!(
                    "Max catalog version {max_catalog_version} does not match snapshot hint version 1"
                ),
            );
        }
        // WHEN its version is requested from the snapshot or hint with each catalog bound.
        for max_catalog_version in [None, Some(1), Some(2)] {
            let mut builder = SnapshotBuilder::new_for(&table_root)
                .at_version(1)
                .with_snapshot_hint(hint.clone());
            let mut cached_builder = SnapshotBuilder::new_from(source.clone()).at_version(1);
            if let Some(bound) = max_catalog_version {
                builder = builder.with_max_catalog_version(bound);
                cached_builder = cached_builder.with_max_catalog_version(bound);
            }
            let historical = builder.build(engine.as_ref())?;
            assert_eq!(historical.log_segment().listed, source.log_segment().listed);
            let cached = cached_builder.build(engine.as_ref())?;
            // THEN only the newer bound clears the returned snapshots' latest claims.
            let expected_latest = max_catalog_version != Some(2);
            assert_eq!(historical.is_built_as_latest(), expected_latest);
            assert_eq!(cached.is_built_as_latest(), expected_latest);
            assert_eq!(cached.log_segment(), source.log_segment());
            assert!(source.is_built_as_latest());
        }
        if !published {
            add_commit(&table_root, store.as_ref(), 1, actions).await?;
        }
        let upgrade = serde_json::json!({
            "protocol": Protocol::try_new_modern(
                [TableFeature::CatalogManaged],
                [TableFeature::CatalogManaged, TableFeature::InCommitTimestamp],
            )?
        })
        .to_string();
        add_commit(&table_root, store.as_ref(), 2, upgrade).await?;
        let historical = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .with_max_catalog_version(2)
            .with_snapshot_hint(hint.clone())
            .build(engine.as_ref())?;
        assert_eq!(historical.log_segment().listed, source.log_segment().listed);
        assert!(!historical.is_built_as_latest());
        let hinted = SnapshotBuilder::new_for(table_root)
            .with_max_catalog_version(1)
            .with_snapshot_hint(hint)
            .build(engine.as_ref())?;

        assert_eq!(hinted.version(), 1);
        assert!(hinted.is_built_as_latest());
        assert_eq!(
            hinted.table_configuration().is_catalog_managed(),
            !downgrade
        );
        assert_eq!(hinted.log_segment().listed, source.log_segment().listed);
        assert!(!reporter.events().iter().any(is_io_event));
        Ok(())
    }

    #[rstest::rstest]
    #[case::older_version(1, 0)]
    #[case::newer_hint_older_target(2, 1)]
    #[case::newer_version(1, 2)]
    #[test_log::test(tokio::test)]
    async fn snapshot_version_change_with_newer_catalog_bound(
        #[case] source_version: Version,
        #[case] requested_version: Version,
        #[values(false, true)] use_hint: bool,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // GIVEN a CM snapshot marked latest and a fresh build at the requested version below MCV 3.
        let (engine, store, table_root) = setup_catalog_managed_test().await;
        for version in 1..=2 {
            add_commit(
                &table_root,
                store.as_ref(),
                version,
                actions_to_string(vec![TestAction::Add(format!("file_{version}.parquet"))]),
            )
            .await?;
        }
        let engine = MeteredDeltaEngine::new(engine);
        let source = SnapshotBuilder::new_for(&table_root)
            .with_max_catalog_version(source_version)
            .build(&engine)?;
        let fresh = SnapshotBuilder::new_for(&table_root)
            .at_version(requested_version)
            .with_max_catalog_version(3)
            .build(&engine)?;
        assert_eq!(fresh.version(), requested_version);
        assert!(!fresh.is_built_as_latest());

        // WHEN a different version is requested from the cached snapshot or its complete hint.
        let (reporter, _guard) = measuring_reporter();
        let rebuilt = if use_hint {
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(source.to_snapshot_hint()?)
                .at_version(requested_version)
                .with_max_catalog_version(3)
                .build(&engine)
        } else {
            SnapshotBuilder::new_from(source.clone())
                .at_version(requested_version)
                .with_max_catalog_version(3)
                .build(&engine)
        };

        // THEN complete hints reject version mismatches without I/O, while cached builds can
        // advance but cannot move backward. Successful builds do not claim to be latest.
        if use_hint {
            let Err(Error::Kernel(KernelError::SnapshotHint(error))) = rebuilt else {
                panic!("expected snapshot hint version mismatch")
            };
            assert!(matches!(
                error.as_ref(),
                SnapshotHintError::VersionMismatch { requested, hint }
                    if *requested == requested_version && *hint == source_version
            ));
            assert!(!reporter.events().iter().any(is_io_event));
        } else if requested_version < source.version() {
            assert_result_error_with_message(rebuilt, "older than snapshot hint version");
        } else {
            let incremental = rebuilt?;
            assert_eq!(incremental.version(), requested_version);
            assert_eq!(
                incremental.table_configuration(),
                fresh.table_configuration()
            );
            assert!(!incremental.is_built_as_latest());
        }
        assert!(source.is_built_as_latest());
        Ok(())
    }

    async fn catalog_snapshot_with_checkpoint_and_crc(
        originally_latest: bool,
    ) -> KernelResult<(Arc<SyncEngine>, String, SnapshotRef), Box<dyn std::error::Error>> {
        let (engine, store, table_root) = setup_catalog_managed_test().await;
        let base = SnapshotBuilder::new_for(&table_root)
            .with_max_catalog_version(0)
            .build(engine.as_ref())?
            .checkpoint(engine.as_ref(), None)?
            .1;
        add_commit(
            &table_root,
            store.as_ref(),
            1,
            serde_json::json!({"commitInfo": {
                "timestamp": 1_587_968_586_155_u64,
                "inCommitTimestamp": 1_587_968_586_155_u64,
                "txnId": "test-txn-1",
                "operation": "WRITE"
            }})
            .to_string(),
        )
        .await?;
        let source = SnapshotBuilder::new_from(base)
            .at_version(1)
            .skip_new_checkpoints()
            .with_max_catalog_version(if originally_latest { 1 } else { 2 })
            .build(engine.as_ref())?
            .write_checksum(engine.as_ref())?
            .1;
        assert_eq!(source.is_built_as_latest(), originally_latest);
        assert!(source.skipped_new_checkpoints());
        assert!(source.crc_at_version().is_some());
        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            let _ = source.checkpoint_action.set(None);
            let _ = source.last_manifest_commit.set(None);
        }
        Ok((engine, table_root, source))
    }

    #[rstest::rstest]
    #[case::cached(false)]
    #[case::hinted(true)]
    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn snapshot_reuse_clears_latest_claim_for_newer_catalog_bound(
        #[case] use_hint: bool,
        #[values(false, true)] originally_latest: bool,
        #[values(None, Some(0), Some(1), Some(2))] bound: Option<Version>,
    ) -> KernelResult<(), Box<dyn std::error::Error>> {
        // GIVEN version 1 with checkpoint 0, CRC 1, and the requested source freshness.
        let (engine, table_root, source) =
            catalog_snapshot_with_checkpoint_and_crc(originally_latest).await?;
        let engine = MeteredDeltaEngine::new(engine);
        let fresh = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .fold_with(bound, SnapshotBuilder::with_max_catalog_version)
            .build(&engine);
        if bound == Some(0) {
            assert!(matches!(
                fresh,
                Err(Error::Kernel(KernelError::MaxCatalogVersion(_)))
            ));
        } else {
            assert_eq!(fresh?.is_built_as_latest(), bound == Some(1));
        }

        // WHEN the same version is rebuilt from the snapshot or its hint with this bound.
        let (reporter, _guard) = measuring_reporter();
        let rebuilt = if use_hint {
            SnapshotBuilder::new_for(&table_root)
                .with_snapshot_hint(source.to_snapshot_hint()?)
                .at_version(1)
                .fold_with(bound, SnapshotBuilder::with_max_catalog_version)
                .build(&engine)
        } else {
            SnapshotBuilder::new_from(source.clone())
                .at_version(1)
                .fold_with(bound, SnapshotBuilder::with_max_catalog_version)
                .build(&engine)
        };

        // THEN invalid bounds fail, and valid bounds preserve retained state without changing
        // source.
        assert!(!reporter.events().iter().any(is_io_event));
        if bound == Some(0) {
            assert!(matches!(
                rebuilt,
                Err(Error::Kernel(KernelError::MaxCatalogVersion(_)))
            ));
            return Ok(());
        }
        let rebuilt = rebuilt?;
        let expected_latest = originally_latest && bound != Some(2);
        assert_eq!(rebuilt.is_built_as_latest(), expected_latest);
        assert_eq!(rebuilt.log_segment(), source.log_segment());
        assert_eq!(rebuilt.crc_at_version(), source.crc_at_version());
        assert_eq!(source.is_built_as_latest(), originally_latest);
        if !use_hint {
            assert!(rebuilt.skipped_new_checkpoints());
            #[cfg(feature = "adaptive-metadata-in-dev")]
            {
                assert!(rebuilt.checkpoint_action.get().is_some());
                assert!(rebuilt.last_manifest_commit.get().is_some());
            }
        }

        // THEN exporting and rebuilding the hint preserves the corrected freshness without I/O.
        let exported = rebuilt.to_snapshot_hint()?;
        assert_eq!(
            exported.freshness == SnapshotHintFreshness::Latest,
            expected_latest
        );
        let round_trip = SnapshotBuilder::new_for(&table_root)
            .at_version(1)
            .with_max_catalog_version(1)
            .with_snapshot_hint(exported)
            .build(&engine)?;
        assert_eq!(round_trip.is_built_as_latest(), expected_latest);
        assert!(!reporter.events().iter().any(is_io_event));
        Ok(())
    }
}
