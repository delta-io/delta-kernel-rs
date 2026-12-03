//! Represents a segment of a delta log. [`LogSegment`] wraps a set of checkpoint and commit
//! files.
use std::collections::BTreeMap;
#[cfg(feature = "adaptive-metadata-in-dev")]
use std::fmt::Display;
use std::num::NonZero;
use std::sync::{Arc, LazyLock};

use delta_kernel_derive::internal_api;
use itertools::Itertools;
use tracing::{debug, info, trace, warn};
use url::Url;

#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::EngineData;
#[cfg(feature = "declarative-plans")]
use crate::Scalar;
use crate::actions::visitors::SidecarVisitor;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{CheckpointAction, LOG_CHECKPOINT_SCHEMA, LastManifestCommit};
use crate::actions::{
    LOG_ADD_SCHEMA, SIDECAR_FILE_SCHEMA_TAG, SIDECAR_NAME, Sidecar, action_presence_leaf,
    schema_contains_file_actions,
};
use crate::checkpoint::collation_stats::{
    build_collation_stats_read_transform, source_collation_stats,
};
use crate::checkpoint::metrics::{CheckpointMetrics, CheckpointPhase};
use crate::committer::CatalogCommit;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::content_tree::{AmtStatsRequest, read_checkpoint_action};
use crate::expressions::ColumnName;
use crate::last_checkpoint_hint::{HintAction, LastCheckpointHint};
use crate::log_replay::ActionsBatch;
use crate::log_segment_files::HintListing;
#[internal_api]
use crate::log_segment_files::LogSegmentFiles;
use crate::metrics::{
    SnapshotLoadMetricContext, emit_log_segment_load, emit_log_segment_load_failure,
};
use crate::path::LogPathFileType::*;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::path::LogRoot;
use crate::path::{LogPathFileType, ParsedLogPath, published_commit_file_name};
#[cfg(feature = "declarative-plans")]
use crate::plans::ir::nodes::{FileType, ScanFile};
use crate::schema::compare::SchemaComparison;
use crate::schema::{
    CheckpointFieldKind, DataType, SchemaRef, StructField, StructType, ToSchema as _,
    lazy_schema_ref,
};
use crate::utils::require;
use crate::{
    DeltaError, Engine, Error, FileMeta, KernelError, KernelResult, KernelResultIterator,
    Predicate, PredicateRef, Result, RowVisitor, StorageHandler, Version,
};

mod crc_replay;
mod domain_metadata_replay;
mod protocol_metadata_replay;

pub(crate) use domain_metadata_replay::{DomainMetadataMap, scan_domain_metadata_actions};
#[cfg(feature = "adaptive-metadata-in-dev")]
pub(crate) use protocol_metadata_replay::LastManifestCommitResolution;
pub(crate) use protocol_metadata_replay::PmResolution;

#[cfg(test)]
mod crc_tests;
#[cfg(all(test, feature = "adaptive-metadata-in-dev"))]
mod protocol_metadata_replay_amt_tests;
#[cfg(test)]
pub(crate) mod tests;

/// Statistics for the original commit files in a snapshot's log segment.
///
/// Includes published and staged commits after the checkpoint. Excludes log compactions, even
/// when scans read them in place of the commits they cover, as well as checkpoints, sidecars,
/// CRCs, and commits retained only for timestamp lookup.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogSegmentStats {
    /// Number of original commit files.
    pub num_commit_files: u64,
    /// Sum of the original commit file sizes in bytes.
    pub total_commit_file_bytes: u64,
}

/// Information about checkpoint reading for data skipping optimization.
///
/// Returned alongside the actions iterator from checkpoint reading functions.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[internal_api]
pub(crate) struct CheckpointReadInfo {
    /// Whether the checkpoint has compatible pre-parsed stats for data skipping.
    /// When `true`, checkpoint batches can use stats_parsed directly instead of parsing JSON.
    #[allow(unused)]
    pub has_stats_parsed: bool,
    /// Whether the checkpoint has compatible pre-parsed partition values.
    /// When `true`, checkpoint batches can read typed partition values directly from
    /// `partitionValues_parsed` instead of parsing strings from `partitionValues`.
    #[serde(default)]
    #[allow(unused)]
    pub has_partition_values_parsed: bool,
    /// The schema of normalized checkpoint batches, potentially including stats_parsed.
    #[allow(unused)]
    pub checkpoint_read_schema: SchemaRef,
}

impl CheckpointReadInfo {
    /// Create a CheckpointReadInfo configured to read checkpoints without using stats_parsed.
    /// This is the standard configuration when stats_parsed optimization is not available.
    #[allow(unused)]
    pub(crate) fn without_stats_parsed() -> Self {
        Self {
            has_stats_parsed: false,
            has_partition_values_parsed: false,
            checkpoint_read_schema: LOG_ADD_SCHEMA.clone(),
        }
    }
}

/// Result of reading actions from a log segment, containing both the actions iterator
/// and checkpoint metadata.
///
/// This struct provides named access to the return values instead of tuple indexing.
#[internal_api]
pub(crate) struct ActionsWithCheckpointInfo<A: KernelResultIterator<ActionsBatch>> {
    /// Iterator over action batches read from the log segment.
    pub actions: A,
    /// Metadata about checkpoint reading, including the schema used.
    #[allow(unused)]
    pub checkpoint_info: CheckpointReadInfo,
}

/// A [`LogSegment`] represents a contiguous section of the log and is made of checkpoint files,
/// commit files, and log compaction files. It guarantees the following:
///     1. Original and compaction commits together cover every version in the replay range.
///     2. If checkpoint(s) is/are present in the range, only commits with versions greater than the
///        most recent checkpoint version are retained. There will not be a gap between the
///        checkpoint version and the first replay file.
///     3. All checkpoint_parts must belong to the same checkpoint version, and must form a complete
///        version. Multi-part checkpoints must have all their parts.
///     4. Each retained log compaction starts after the checkpoint version, if any, and ends at or
///        before `end_version`.
///
/// [`LogSegment`] is used in [`Snapshot`] when built with [`LogSegment::for_snapshot`], and
/// in `TableChanges` when built with [`LogSegment::for_table_changes`].
///
/// [`Snapshot`]: crate::snapshot::Snapshot
#[derive(Debug, Clone, PartialEq, Eq)]
#[internal_api]
pub(crate) struct LogSegment {
    pub end_version: Version,
    pub checkpoint_version: Option<Version>,
    pub log_root: Url,
    /// The set of log files found during listing.
    pub listed: LogSegmentFiles,

    /// The retained `_last_checkpoint` hint, if one was read when this segment was built. The hint
    /// may describe a different checkpoint than the one this segment selected, so for validated
    /// access use [`Self::checkpoint_hint`] (and the [`Self::checkpoint_hint_schema`] /
    /// [`Self::checkpoint_hint_sidecars`] accessors built on it). Read this field directly only
    /// when the raw hint is wanted as-is -- e.g. re-threading it into a derived segment.
    pub(crate) last_checkpoint_metadata: Option<LastCheckpointHint>,
}

/// The AMT checkpoint a [`LogSegment`]'s commits build on in place of a checkpoint file. See
/// [`LogSegment::amt_base`].
#[cfg(feature = "adaptive-metadata-in-dev")]
#[derive(Debug, Clone, Copy)]
pub(crate) struct AmtBase<'a> {
    /// The version of the checkpoint action's content root. The segment's commits follow it.
    pub(crate) version: Version,
    /// The version of the manifest commit that added the checkpoint action.
    pub(crate) manifest_commit_version: Version,
    /// The checkpoint action, when the `_last_checkpoint` hint embeds it. Otherwise the manifest
    /// commit that added it is in the segment and replay reads it from there. The snapshot's
    /// `lastManifestCommit`, when it has one, takes precedence over this action.
    pub(crate) checkpoint_action: Option<&'a CheckpointAction>,
}

#[cfg(feature = "adaptive-metadata-in-dev")]
impl<'a> AmtBase<'a> {
    /// The embedded checkpoint action, if `pointer` names the manifest commit that added it.
    fn action_named_by(&self, pointer: &LastManifestCommit) -> Option<&'a CheckpointAction> {
        self.checkpoint_action.filter(|action| {
            Version::try_from(pointer.version).ok() == Some(self.manifest_commit_version)
                && pointer.content_root_version == action.content_root_version()
        })
    }
}

/// Validate the invariants shared by catalog-managed snapshot and commit-range log tails.
pub(crate) fn validate_catalog_managed_log_tail(
    requested_version: Option<Version>,
    max_catalog_version: Option<Version>,
    log_tail: &[ParsedLogPath],
) -> KernelResult<()> {
    if let Some(path) = log_tail.iter().find(|path| !path.is_commit()) {
        return Err(KernelError::invalid_log_path(format!(
            "Catalog log tail must contain only commits, found {:?}: {}",
            path.file_type, path.location.location
        )));
    }
    for [a, b] in log_tail.array_windows() {
        require!(
            a.version.checked_add(1) == Some(b.version),
            KernelError::LogTailVersionsNotContiguous {
                first_version: a.version,
                second_version: b.version,
            }
        );
    }

    // TODO: This check only recognizes staged catalog commits. Supporting inline or other catalog
    // commit representations requires including them here.
    let has_staged_commits = log_tail
        .iter()
        .any(|path| path.file_type == LogPathFileType::StagedCommit);
    // Newly supplied staged commits require a bound even when the tail ends in a downgrade.
    require!(
        !has_staged_commits || max_catalog_version.is_some(),
        KernelError::MaxCatalogVersion(
            "Max catalog version is required when providing staged commits. Use \
             with_max_catalog_version()."
                .to_string()
        )
    );

    validate_catalog_version_bounds(
        requested_version,
        max_catalog_version,
        log_tail.last().map(|path| path.version),
    )
}

/// Validate requested and terminal commit versions against a supplied catalog bound.
pub(crate) fn validate_catalog_version_bounds(
    requested_version: Option<Version>,
    max_catalog_version: Option<Version>,
    latest_commit_version: Option<Version>,
) -> KernelResult<()> {
    if let (Some(requested_version), Some(max_catalog_version)) =
        (requested_version, max_catalog_version)
    {
        require!(
            requested_version <= max_catalog_version,
            KernelError::MaxCatalogVersion(format!(
                "Requested version {requested_version} exceeds max catalog version \
                 {max_catalog_version}"
            ))
        );
    }

    if let (Some(latest_commit_version), Some(max_catalog_version)) =
        (latest_commit_version, max_catalog_version)
    {
        if let Some(requested_version) = requested_version {
            require!(
                latest_commit_version >= requested_version,
                KernelError::MaxCatalogVersion(format!(
                    "Latest commit version {} is less than requested version {requested_version} \
                     for max catalog version {max_catalog_version}",
                    latest_commit_version
                ))
            );
        } else {
            require!(
                latest_commit_version == max_catalog_version,
                KernelError::MaxCatalogVersion(format!(
                    "Latest commit version {} does not match max catalog version \
                     {max_catalog_version}",
                    latest_commit_version
                ))
            );
        }
    }

    Ok(())
}

/// Returns the column whose non-nullness identifies a row containing `action_name`.
fn action_presence_witness(action_name: &str) -> Option<ColumnName> {
    action_presence_leaf(action_name).map(|leaf| ColumnName::new([action_name, leaf]))
}

/// Builds a checkpoint predicate that retains every action requested by `schema`.
///
/// Each requested action contributes an `IS NOT NULL` presence witness, and the witnesses are
/// joined with `OR`. Returns `None` if the schema is empty, or if any field lacks a reliable
/// witness (an action that could occupy a row group the resulting predicate would otherwise skip).
fn checkpoint_action_projection_predicate(schema: &StructType) -> Option<PredicateRef> {
    let columns: Vec<ColumnName> = schema
        .fields()
        .map(|field| action_presence_witness(field.name()))
        .collect::<Option<_>>()?;
    let mut predicates = columns.into_iter().map(Predicate::is_not_null);
    let first = predicates.next()?;
    Some(Arc::new(predicates.fold(first, Predicate::or)))
}

fn combine_checkpoint_predicates(
    projection_predicate: Option<PredicateRef>,
    meta_predicate: Option<PredicateRef>,
) -> Option<PredicateRef> {
    match (projection_predicate, meta_predicate) {
        (None, predicate) | (predicate, None) => predicate,
        (Some(a), Some(b)) => Some(Arc::new(Predicate::and((*a).clone(), (*b).clone()))),
    }
}

/// Whether a checkpoint read must add JSON `add.stats`, because structured stats cannot satisfy
/// the scan's `stats_schema` and `action_schema` does not already read them.
fn needs_json_stats_fallback(
    action_schema: &StructType,
    stats_schema: Option<&StructType>,
    has_stats_parsed: bool,
) -> bool {
    stats_schema.is_some()
        && !has_stats_parsed
        && action_schema.field("add").is_some_and(|field| {
            let DataType::Struct(add) = field.data_type() else {
                return false;
            };
            add.field("stats").is_none()
        })
}

/// Returns `action_schema` with `add_fields` appended to its `add` struct (when it has one) and,
/// when `with_sidecar`, a top-level sidecar column for V2 checkpoints.
fn augment_checkpoint_read_schema(
    action_schema: &SchemaRef,
    add_fields: Vec<StructField>,
    with_sidecar: bool,
) -> KernelResult<SchemaRef> {
    if add_fields.is_empty() && !with_sidecar {
        return Ok(action_schema.clone());
    }
    let mut new_fields: Vec<StructField> = match action_schema.field("add") {
        Some(add_field) if !add_fields.is_empty() => {
            let DataType::Struct(add_struct) = add_field.data_type() else {
                return Err(KernelError::internal_error(
                    "add field in action schema must be a struct",
                ));
            };
            let mut add = Some(
                StructField::new(
                    add_field.name(),
                    StructType::new_unchecked(add_struct.fields().cloned().chain(add_fields)),
                    add_field.is_nullable(),
                )
                .with_metadata(add_field.metadata.clone()),
            );
            action_schema
                .fields()
                .map(|f| match add.take_if(|_| f.name() == "add") {
                    Some(add) => add,
                    None => f.clone(),
                })
                .collect()
        }
        _ => action_schema.fields().cloned().collect(),
    };
    if with_sidecar {
        new_fields.push(StructField::nullable(SIDECAR_NAME, Sidecar::to_schema()));
    }
    Ok(Arc::new(StructType::new_unchecked(new_fields)))
}

impl LogSegment {
    /// Returns replay file statistics for original commits, failing if original commits are
    /// unavailable or the byte sum overflows.
    pub(crate) fn stats(&self) -> KernelResult<LogSegmentStats> {
        self.original_commit_paths(None)?.iter().try_fold(
            LogSegmentStats::default(),
            |mut stats, path| {
                stats.total_commit_file_bytes = stats
                    .total_commit_file_bytes
                    .checked_add(path.location.size)
                    .ok_or_else(|| KernelError::generic("Log segment commit file size overflow"))?;
                stats.num_commit_files += 1;
                Ok(stats)
            },
        )
    }

    /// Creates a LogSegment for a newly created table at version 0 from a single commit file.
    ///
    /// Normal log segments are built by listing files from storage and replaying them. For CREATE
    /// TABLE, the table has no prior log. We construct the segment directly from the just created
    /// commit file.
    ///
    /// # Errors
    ///
    /// Returns an `internal_error` if `commit_file` is not version 0 or not a commit file type.
    pub(crate) fn new_for_version_zero(
        log_root: Url,
        commit_file: ParsedLogPath,
    ) -> KernelResult<Self> {
        require!(
            commit_file.version == 0,
            crate::KernelError::internal_error(format!(
                "new_for_version_zero called with version {}",
                commit_file.version
            ))
        );
        require!(
            commit_file.is_commit(),
            crate::KernelError::internal_error(format!(
                "new_for_version_zero called with non-commit file type: {:?}",
                commit_file.file_type
            ))
        );
        Ok(Self {
            end_version: commit_file.version,
            checkpoint_version: None,
            log_root,
            last_checkpoint_metadata: None,
            listed: LogSegmentFiles {
                max_published_version: Some(commit_file.version),
                latest_commit_file: Some(commit_file.clone()),
                ascending_commit_files: vec![commit_file],
                ..Default::default()
            },
        })
    }

    /// Validates the supplied files and constructs their replay segment.
    /// Original and compaction commits must provide a complete replay cover. Overlapping candidates
    /// are retained; replay selects a non-overlapping cover. Operations requiring original commits
    /// must check their availability separately.
    /// Without an explicit end version, the latest original commit or checkpoint sets the target.
    #[internal_api]
    pub(crate) fn try_new(
        mut listed_files: LogSegmentFiles,
        log_root: Url,
        end_version: Option<Version>,
        last_checkpoint_metadata: Option<LastCheckpointHint>,
    ) -> KernelResult<Self> {
        Self::try_new_impl(
            &mut listed_files,
            log_root,
            end_version,
            last_checkpoint_metadata,
        )
    }

    /// Returns the checkpoint version from the `_last_checkpoint` hint
    pub(crate) fn last_checkpoint_version(&self) -> Option<Version> {
        self.last_checkpoint_metadata.as_ref().map(|m| m.version)
    }

    /// The retained `_last_checkpoint` hint, but only when it describes the checkpoint this segment
    /// selected (see `LastCheckpointHint::applies_to`), so the caller may trust its fields.
    #[internal_api]
    pub(crate) fn checkpoint_hint(&self) -> Option<&LastCheckpointHint> {
        self.checkpoint_version?;
        self.last_checkpoint_metadata
            .as_ref()
            .filter(|hint| hint.applies_to(&self.listed.checkpoint_parts))
    }

    /// The AMT checkpoint this segment's commits build on in place of a checkpoint file, or `None`
    /// if the segment has a checkpoint file or was not listed from an AMT `_last_checkpoint` hint.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn amt_base(&self) -> Option<AmtBase<'_>> {
        if self.checkpoint_version.is_some() {
            return None;
        }
        let hint = self.last_checkpoint_metadata.as_ref()?;
        // A hint after the end version was ignored by listing. Listing that does not start from the
        // hint drops it from the segment (see `Self::for_snapshot_with_engine`).
        let manifest_commit_version = hint.amt_manifest_commit_version()?;
        if hint.version > self.end_version {
            return None;
        }
        Some(AmtBase {
            version: hint.version,
            manifest_commit_version,
            checkpoint_action: hint.amt_checkpoint_action(),
        })
    }

    /// The checkpoint schema from the `_last_checkpoint` hint, when the hint describes the selected
    /// checkpoint (see [`Self::checkpoint_hint`]) and carried a `checkpointSchema`. `None`
    /// otherwise -- the caller then reads the checkpoint footer instead.
    // TODO(#4048): `applies_to` matches only version and naming, so this schema can describe an
    // earlier classic-named file that another writer replaced, and hide the new file's sidecars.
    pub(crate) fn checkpoint_hint_schema(&self) -> Option<SchemaRef> {
        self.checkpoint_hint()?.checkpoint_schema.clone()
    }

    /// The hint's sidecar references, when it describes the selected checkpoint (see
    /// [`Self::checkpoint_hint`]). `None` if there is no matching hint or it omitted
    /// `sidecarFiles`; `Some(empty)` if the hint listed none (a definitive inline leaf). A
    /// non-empty list identifies a manifest checkpoint whose file actions live in those
    /// sidecars.
    #[allow(unused)] // consumed by the scan-shape checkpoint classifier
    pub(crate) fn checkpoint_hint_sidecars(&self) -> Option<&Vec<Sidecar>> {
        self.checkpoint_hint()?
            .v2_checkpoint
            .as_ref()?
            .sidecar_files
            .as_ref()
    }

    /// The sidecar files' schema from the applicable `_last_checkpoint` hint's
    /// `checkpointMetadata.tags["sidecarFileSchema"]`.
    ///
    /// `None` when the hint is absent/mismatched, carried no `checkpointMetadata`
    /// (e.g. `nonFileActions` was trimmed), lacked the tag, or the value failed to parse.
    #[allow(unused)] // consumed by the scan-shape checkpoint classifier
    pub(crate) fn checkpoint_hint_sidecar_file_schema(&self) -> Option<StructType> {
        let non_file_actions = self
            .checkpoint_hint()?
            .v2_checkpoint
            .as_ref()?
            .non_file_actions
            .as_ref()?;
        let tags = non_file_actions.iter().find_map(|action| match action {
            HintAction::CheckpointMetadata(cp) => cp.tags.as_ref(),
            _ => None,
        })?;
        let raw = tags.get(SIDECAR_FILE_SCHEMA_TAG)?;
        serde_json::from_str::<StructType>(raw)
            .inspect_err(|e| warn!("Unparseable sidecarFileSchema tag, ignoring: {e}"))
            .ok()
    }

    /// Succinct summary string for logging purposes.
    fn summary(&self) -> String {
        format!(
            "{{v={}, commits={}, checkpoint_v={}, checkpoint_parts={}, compactions={}, crc_v={}, max_pub_v={}}}",
            self.end_version,
            self.listed.ascending_commit_files.len(),
            self.checkpoint_version
                .map(|v| v.to_string())
                .unwrap_or_else(|| "none".into()),
            self.listed.checkpoint_parts.len(),
            self.listed.ascending_compaction_files.len(),
            self.listed
                .latest_crc_file
                .as_ref()
                .map(|f| f.version.to_string())
                .unwrap_or_else(|| "none".into()),
            self.listed
                .max_published_version
                .map(|v| v.to_string())
                .unwrap_or_else(|| "none".into()),
        )
    }

    /// Constructs a [`LogSegment`] to be used for [`Snapshot`]. For a `Snapshot` at version `n`:
    /// Its LogSegment is made of zero or one checkpoint, and all commits between the checkpoint up
    /// to and including the end version `n`. Note that a checkpoint may be made of multiple
    /// parts. All these parts will have the same checkpoint version.
    ///
    /// The options for constructing a LogSegment for Snapshot are as follows:
    /// - `checkpoint_hint`: a `LastCheckpointHint` to start the log segment from (e.g. from reading
    ///   the `last_checkpoint` file).
    /// - `time_travel_version`: The version of the log that the Snapshot will be at.
    ///
    /// [`Snapshot`]: crate::snapshot::Snapshot
    ///
    /// Reports metrics: `LogSegmentLoadSuccess` or `LogSegmentLoadFailure`.
    #[internal_api]
    #[tracing::instrument(
        name = "log_segment.for_snapshot",
        skip_all,
        fields(enable_call_frame),
        err
    )]
    pub(crate) fn for_snapshot(
        engine: &dyn Engine,
        log_root: Url,
        log_tail: Vec<ParsedLogPath>,
        time_travel_version: impl Into<Option<Version>>,
        metric_context: SnapshotLoadMetricContext,
    ) -> Result<Self> {
        let time_travel_version = time_travel_version.into();
        let start = std::time::Instant::now();
        let storage = engine.storage_handler();
        let build = || {
            let checkpoint_hint =
                LastCheckpointHint::try_read(storage.as_ref(), &log_root, &metric_context)?;
            Self::for_snapshot_with_engine(
                storage.as_ref(),
                Some(engine),
                log_root,
                log_tail,
                checkpoint_hint,
                time_travel_version,
            )
        };
        let log_segment = build()
            .inspect_err(|_| emit_log_segment_load_failure(&metric_context, start.elapsed()))?;

        emit_log_segment_load(&metric_context, &log_segment, start.elapsed());
        Ok(log_segment)
    }

    /// How many versions behind `end_version` the latest on-disk CRC file is, for the
    /// `LogSegmentLoad` metric: `None` if there is no CRC file, else `end_version - crc.version`
    /// (`Some(0)` when a CRC sits at the end version). `try_new` enforces `crc.version <=
    /// end_version`, so the subtraction never underflows.
    pub(crate) fn crc_versions_behind(&self) -> Option<u64> {
        self.listed
            .latest_crc_file
            .as_ref()
            .map(|crc| self.end_version - crc.version)
    }

    // factored out for testing
    #[cfg(test)]
    pub(crate) fn for_snapshot_impl(
        storage: &dyn StorageHandler,
        log_root: Url,
        log_tail: Vec<ParsedLogPath>,
        checkpoint_hint: Option<LastCheckpointHint>,
        time_travel_version: Option<Version>,
    ) -> Result<Self> {
        Self::for_snapshot_with_engine(
            storage,
            None,
            log_root,
            log_tail,
            checkpoint_hint,
            time_travel_version,
        )
    }

    /// Builds the segment as [`Self::for_snapshot_impl`] does. `engine` reads the snapshot's
    /// newest commit when an AMT hint cannot supply the snapshot's base; without it, that case is
    /// an error.
    #[cfg_attr(not(feature = "adaptive-metadata-in-dev"), allow(unused_variables))]
    fn for_snapshot_with_engine(
        storage: &dyn StorageHandler,
        engine: Option<&dyn Engine>,
        log_root: Url,
        log_tail: Vec<ParsedLogPath>,
        checkpoint_hint: Option<LastCheckpointHint>,
        time_travel_version: Option<Version>,
    ) -> Result<Self> {
        // The end_version is the time_travel_version, if present
        // TODO: When max catalog version is implemented, we would use that as end_version if
        // time_travel_version is not present
        let end_version = time_travel_version;

        // Keep the hint only if it points at or before end_version, or if there is no end_version
        // bound
        let usable_hint = checkpoint_hint
            .as_ref()
            .filter(|cp| end_version.is_none_or(|v| cp.version <= v));

        // Cases:
        //
        // 1. usable_hint present, end_version is Some  --> list_with_checkpoint_hint from
        //    hint.version TO end_version
        // 2. usable_hint present, end_version is None  --> list_with_checkpoint_hint from
        //    hint.version unbounded
        // 3. no usable_hint,      end_version is Some  --> backward-scan for checkpoint before
        //    end_version, list from that checkpoint TO end_version (falls back to v0 if no
        //    checkpoint found)
        // 4. no usable_hint,      end_version is None  --> list from v0 unbounded

        // `listed_from_hint` is false only when an AMT hint was usable but listing had to start
        // elsewhere; the segment then drops the hint so it is not taken as the segment's base.
        let (listed_files, listed_from_hint) = match (usable_hint, end_version) {
            // Cases 1 and 2
            (Some(cp), end_version) => {
                #[cfg(feature = "adaptive-metadata-in-dev")]
                let relist_log_tail = log_tail.clone();
                match LogSegmentFiles::list_with_checkpoint_hint(
                    cp,
                    storage,
                    &log_root,
                    log_tail,
                    end_version,
                )? {
                    HintListing::Listed(listed_files) => (listed_files, true),
                    #[cfg(feature = "adaptive-metadata-in-dev")]
                    HintListing::ManifestCommitAfterSnapshot(hinted_files) => {
                        let engine = engine.ok_or_else(|| {
                            KernelError::invalid_checkpoint(format!(
                                "_last_checkpoint AMT hint at version {} names a manifest commit \
                                 after the snapshot, so listing needs the snapshot's \
                                 lastManifestCommit",
                                cp.version
                            ))
                        })?;
                        match Self::list_before_manifest_commit(
                            engine,
                            storage,
                            &log_root,
                            relist_log_tail,
                            cp,
                            &hinted_files,
                        )? {
                            Some(relisted) => (relisted, false),
                            None => (hinted_files, true),
                        }
                    }
                }
            }
            // Case 3
            (None, Some(end)) => (
                LogSegmentFiles::list_with_backward_checkpoint_scan(
                    storage, &log_root, log_tail, end,
                )?,
                true,
            ),
            // Case 4
            (None, None) => (
                LogSegmentFiles::list(storage, &log_root, log_tail, None, None)?,
                true,
            ),
        };
        let checkpoint_hint = checkpoint_hint.filter(|_| listed_from_hint);

        Self::try_new_for_snapshot(listed_files, log_root, time_travel_version, checkpoint_hint)
    }

    /// Validates a snapshot's replay files with its selected checkpoint and target version.
    /// Requires original commits for listed snapshots and classifies missing-history errors.
    /// Shared log consumers use `try_new` to retain their Kernel error contracts.
    pub(crate) fn try_new_for_snapshot(
        mut listed_files: LogSegmentFiles,
        log_root: Url,
        time_travel_version: Option<Version>,
        checkpoint_hint: Option<LastCheckpointHint>,
    ) -> Result<Self> {
        // TODO(#3421): Move Delta error classification into the shared constructor when the
        // remaining public APIs and their log-segment callers migrate to `Result`.
        (|| {
            if time_travel_version.is_some() && !listed_files.ascending_compaction_files.is_empty()
            {
                validate_commit_files_sorted(&listed_files.ascending_commit_files)?;
                let checkpoint_version = listed_files
                    .checkpoint_parts
                    .first()
                    .map(|file| file.version);
                let commits = &mut listed_files.ascending_commit_files;
                commits
                    .retain(|file| checkpoint_version.is_none_or(|version| file.version > version));
                // Compaction commits optimize listed replay. Snapshot discovery still requires
                // original commits and derives the latest version from them or the checkpoint.
                validate_checkpoint_commit_gap(checkpoint_version, commits)?;
                validate_commit_files_contiguous(commits)?;
                validate_end_version(commits, &listed_files.checkpoint_parts, time_travel_version)?;
            }
            Self::try_new_impl(
                &mut listed_files,
                log_root.clone(),
                time_travel_version,
                checkpoint_hint,
            )
        })()
        .map_err(|error| {
            let KernelError::MissingVersion(missing) = error.without_backtrace() else {
                return Error::Kernel(error);
            };
            // MissingVersion is returned only after sorting and checkpoint filtering succeed.
            let commits = &listed_files.ascending_commit_files;
            let (Some(first), Some(last)) = (commits.first(), commits.last()) else {
                return Error::Kernel(error);
            };
            let checkpoint_version = listed_files
                .checkpoint_parts
                .first()
                .map(|file| file.version);
            if checkpoint_version.and_then(|version| version.checked_add(1)) == Some(*missing)
                && first.version > *missing
            {
                // Segment validation precedes metadata loading, so retention policies are unknown.
                Error::Delta(DeltaError::truncated_transaction_log(
                    format!("{log_root}{missing:020}.json"),
                    last.version,
                    None,
                    None,
                    Some(Box::new(error)),
                ))
            } else if *missing < last.version {
                Error::Delta(DeltaError::versions_not_contiguous(
                    commits.iter().map(|file| file.version),
                    first.version,
                    last.version,
                    time_travel_version.unwrap_or(last.version),
                    Some(Box::new(error)),
                ))
            } else {
                Error::Kernel(error)
            }
        })
    }

    /// Lists a snapshot that ends before its AMT `_last_checkpoint` hint's manifest commit (see
    /// [`HintListing::ManifestCommitAfterSnapshot`]). The newest commit in `hinted_files` is the
    /// snapshot's, and its `commitInfo.lastManifestCommit`, when present, names the manifest commit
    /// carrying the snapshot's latest checkpoint action, so listing starts from that action's
    /// content root. Without one, no manifest commit precedes the snapshot: `None` keeps
    /// `hinted_files` when the hint embeds its checkpoint action, and otherwise the snapshot is
    /// listed as if there were no hint.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn list_before_manifest_commit(
        engine: &dyn Engine,
        storage: &dyn StorageHandler,
        log_root: &Url,
        log_tail: Vec<ParsedLogPath>,
        hint: &LastCheckpointHint,
        hinted_files: &LogSegmentFiles,
    ) -> KernelResult<Option<LogSegmentFiles>> {
        let newest_commit = hinted_files.ascending_commit_files.last().ok_or_else(|| {
            KernelError::internal_error(
                "AMT hint listing before its manifest commit has no commits",
            )
        })?;
        let (_, last_manifest_commit) = newest_commit.read_ict_and_last_manifest_commit(engine)?;
        let relisted = match last_manifest_commit {
            Some(last_manifest_commit) => LogSegmentFiles::list_from_last_manifest_commit(
                storage,
                log_root,
                log_tail,
                &last_manifest_commit,
                newest_commit.version,
            )?,
            None if hint.amt_checkpoint_action().is_some() => return Ok(None),
            None => LogSegmentFiles::list_with_backward_checkpoint_scan(
                storage,
                log_root,
                log_tail,
                newest_commit.version,
            )?,
        };
        Ok(Some(relisted))
    }

    /// Constructs a [`LogSegment`] to be used for `TableChanges`. For a TableChanges between
    /// versions `start_version` and `end_version`: Its LogSegment is made of zero checkpoints
    /// and all commits between versions `start_version` (inclusive) and `end_version`
    /// (inclusive). If no `end_version` is specified it will be the most recent version by
    /// default.
    #[internal_api]
    pub(crate) fn for_table_changes(
        storage: &dyn StorageHandler,
        log_root: Url,
        start_version: Version,
        end_version: impl Into<Option<Version>>,
    ) -> Result<Self> {
        Self::for_table_changes_with_log_tail(storage, log_root, start_version, end_version, vec![])
    }

    /// Constructs a table-changes log segment with a caller-provided authoritative commit tail.
    pub(crate) fn for_table_changes_with_log_tail(
        storage: &dyn StorageHandler,
        log_root: Url,
        start_version: Version,
        end_version: impl Into<Option<Version>>,
        log_tail: Vec<ParsedLogPath>,
    ) -> Result<Self> {
        let end_version = end_version.into();
        if let Some(end_version) = end_version
            && start_version > end_version
        {
            // TODO(3421): Remove the KernelError generic source following the error migration
            let source = KernelError::generic(
                "Failed to build LogSegment: start_version cannot be greater than end_version",
            );
            return Err(Error::Delta(DeltaError::invalid_cdc_range(
                start_version,
                end_version,
                Some(Box::new(source)),
            )));
        }

        // TODO: compactions?
        // Inherit any cancellation token bound to `storage`.
        let listed_files = LogSegmentFiles::list_commits(
            storage,
            &log_root,
            log_tail,
            Some(start_version),
            end_version,
        )?;
        // - Here check that the start version is correct.
        // - [`LogSegment::try_new`] will verify that the `end_version` is correct if present.
        // - [`LogSegment::try_new`] also checks that there are no gaps between commits.
        // If all three are satisfied, this implies that all the desired commits are present.
        validate_start_version_available(
            start_version,
            listed_files.ascending_commit_files().first(),
        )?;
        Ok(LogSegment::try_new(
            listed_files,
            log_root,
            end_version,
            None,
        )?)
    }

    #[allow(unused)]
    /// Constructs a [`LogSegment`] to be used for timestamp conversion. This [`LogSegment`] will
    /// consist only of contiguous commit files up to `end_version` (inclusive). If present,
    /// `limit` specifies the maximum length of the returned log segment. The log segment may be
    /// shorter than `limit` if there are missing commits. `log_tail` supplies caller-provided
    /// commits (e.g. catalog-managed staged commits) that take precedence over the filesystem
    /// listing.
    // This lists all files starting from `end-limit` if `limit` is defined. For large tables,
    // listing with a `limit` can be a significant speedup over listing _all_ the files in the log.
    pub(crate) fn for_timestamp_conversion(
        storage: &dyn StorageHandler,
        log_root: Url,
        end_version: Version,
        limit: Option<NonZero<usize>>,
        log_tail: Vec<ParsedLogPath>,
    ) -> KernelResult<Self> {
        // Compute the version to start listing from.
        let start_from = limit
            .map(|limit| match NonZero::<Version>::try_from(limit) {
                Ok(limit) => Ok(Version::saturating_sub(end_version, limit.get() - 1)),
                _ => Err(KernelError::generic(format!(
                    "Invalid limit {limit} when building log segment in timestamp conversion",
                ))),
            })
            .transpose()?;

        // this is a list of commits with possible gaps, we want to take the latest contiguous
        // chunk of commits
        // Inherit any cancellation token bound to `storage`.
        let mut listed_commits = LogSegmentFiles::list_commits(
            storage,
            &log_root,
            log_tail,
            start_from,
            Some(end_version),
        )?;
        if listed_commits.ascending_commit_files().is_empty() {
            return Err(KernelError::EmptyLog);
        }

        // remove gaps - return latest contiguous chunk of commits
        let commits = listed_commits.ascending_commit_files_mut();
        let mut start_idx = commits.len() - 1;
        while start_idx > 0 && commits[start_idx].version == 1 + commits[start_idx - 1].version {
            start_idx -= 1;
        }
        commits.drain(..start_idx);

        LogSegment::try_new(listed_commits, log_root, Some(end_version), None)
    }

    /// Creates a new LogSegment with the given commit file added to the end.
    /// TODO: Take in multiple commits when Kernel-RS supports txn retries and conflict rebasing.
    #[allow(unused)]
    pub(crate) fn new_with_commit_appended(
        &self,
        tail_commit_file: ParsedLogPath,
    ) -> KernelResult<Self> {
        require!(
            tail_commit_file.is_commit(),
            KernelError::internal_error(format!(
                "Cannot extend and create new LogSegment. Tail log file is not a commit file. \
                Path: {}, Type: {:?}.",
                tail_commit_file.location.location, tail_commit_file.file_type
            ))
        );
        require!(
            tail_commit_file.version == self.end_version.wrapping_add(1),
            KernelError::internal_error(format!(
                "Cannot extend and create new LogSegment. Tail commit file version ({}) does not \
                equal LogSegment end_version ({}) + 1.",
                tail_commit_file.version, self.end_version
            ))
        );

        let mut new_log_segment = self.clone();

        new_log_segment.end_version = tail_commit_file.version;
        new_log_segment
            .listed
            .ascending_commit_files
            .push(tail_commit_file.clone());
        new_log_segment.listed.latest_commit_file = Some(tail_commit_file.clone());
        new_log_segment.listed.max_published_version = match tail_commit_file.file_type {
            LogPathFileType::Commit => Some(tail_commit_file.version),
            _ => self.listed.max_published_version,
        };

        Ok(new_log_segment)
    }

    /// Creates a new LogSegment reflecting a checkpoint written at this segment's version.
    /// The checkpoint must be at `end_version`. Kernel does not write multi-part checkpoints,
    /// so the checkpoint must be a single file (classic parquet or V2 UUID).
    ///
    /// If the existing `latest_crc_file` is older than the new checkpoint version, it is
    /// cleared to preserve the `LogSegmentFiles` invariant that `latest_crc_file.version >=
    /// checkpoint version`.
    pub(crate) fn try_new_with_checkpoint(&self, checkpoint: ParsedLogPath) -> KernelResult<Self> {
        require!(
            matches!(
                checkpoint.file_type,
                LogPathFileType::ClassicCheckpoint | LogPathFileType::UuidCheckpoint
            ),
            KernelError::internal_error(format!(
                "Cannot update LogSegment with checkpoint. Path is not a single-file \
                checkpoint. Path: {}, Type: {:?}.",
                checkpoint.location.location, checkpoint.file_type
            ))
        );
        require!(
            checkpoint.version == self.end_version,
            KernelError::internal_error(format!(
                "Cannot update LogSegment with checkpoint. Checkpoint version ({}) does not \
                equal LogSegment end_version ({}).",
                checkpoint.version, self.end_version
            ))
        );

        let mut new_log_segment = self.clone();
        new_log_segment.checkpoint_version = Some(checkpoint.version);
        let checkpoint_version = checkpoint.version;
        new_log_segment.listed.checkpoint_parts = vec![checkpoint];
        // A snapshot at version N only contains commits and compactions at versions <= N,
        // so a checkpoint at N covers everything and we can clear them entirely.
        new_log_segment.listed.ascending_commit_files.clear();
        new_log_segment.listed.ascending_compaction_files.clear();
        // Preserve the LogSegmentFiles invariant that `latest_crc_file.version >= checkpoint
        // version`. A stale CRC is worse than missing: downstream P&M fallbacks (see
        // `read_protocol_metadata_opt`) would load an older P&M and overwrite the current one.
        new_log_segment
            .listed
            .latest_crc_file
            .take_if(|crc| crc.version < checkpoint_version);
        // TODO(#839): Once CheckpointWriter exposes the output schema, synthesize a
        // LastCheckpointHint and thread it through here instead of None. Today the
        // schema is computed inside checkpoint_data() but not returned. With None, the next
        // scan will read the checkpoint parquet footer to determine the schema (e.g.
        // whether stats_parsed or sidecar columns exist).
        new_log_segment.last_checkpoint_metadata = None;
        Ok(new_log_segment)
    }

    /// Creates a new LogSegment with the given CRC file recorded as the latest.
    /// The CRC file must be at `end_version`.
    pub(crate) fn try_new_with_crc_file(&self, crc_file: ParsedLogPath<Url>) -> KernelResult<Self> {
        require!(
            crc_file.file_type == LogPathFileType::Crc,
            KernelError::internal_error(format!(
                "Cannot update LogSegment with CRC. Path is not a CRC file. \
                Path: {}, Type: {:?}.",
                crc_file.location, crc_file.file_type
            ))
        );
        require!(
            crc_file.version == self.end_version,
            KernelError::internal_error(format!(
                "Cannot update LogSegment with CRC. CRC version ({}) does not \
                equal LogSegment end_version ({}).",
                crc_file.version, self.end_version
            ))
        );
        // Convert to FileMeta with placeholder metadata (size=0, last_modified=0).
        // Only the URL matters for CRC files: downstream code uses it for version
        // tracking and reading CRC content via `try_read_crc_file`. Neither `size`
        // nor `last_modified` is ever accessed.
        let crc_file = ParsedLogPath {
            location: FileMeta {
                location: crc_file.location,
                last_modified: 0,
                size: 0,
            },
            filename: crc_file.filename,
            extension: crc_file.extension,
            version: crc_file.version,
            file_type: crc_file.file_type,
        };
        let mut new_log_segment = self.clone();
        new_log_segment.listed.latest_crc_file = Some(crc_file);
        Ok(new_log_segment)
    }

    /// Replaces retained staged commit references through `max_published_version` with published
    /// paths and their storage metadata.
    ///
    /// The caller establishes which commits have been published. This method reads each replacement
    /// file's metadata with HEAD because publication can change its modification time.
    /// `max_published_version` cannot exceed `self.end_version` or be less than
    /// `self.listed.max_published_version`.
    ///
    /// `None` means no published version is known. Callers may pass it when no commits need copying
    /// and no published version was recorded, including when a checkpoint covers the replay
    /// commits. It is a no-op if the recorded maximum is also `None`; otherwise it is an error.
    ///
    /// Returns `Ok(None)` without cloning or accessing the engine if neither the commit paths nor
    /// the recorded maximum change. Metadata read failures leave the original segment unchanged.
    pub(crate) fn new_as_published(
        &self,
        engine: &dyn Engine,
        max_published_version: Option<Version>,
    ) -> KernelResult<Option<Self>> {
        require!(
            max_published_version <= Some(self.end_version),
            KernelError::invalid_log_segment(format!(
                "publication watermark {max_published_version:?} exceeds log segment end version {}",
                self.end_version
            ))
        );
        require!(
            max_published_version >= self.listed.max_published_version,
            KernelError::invalid_log_segment(format!(
                "publication watermark {max_published_version:?} regresses existing watermark {:?}",
                self.listed.max_published_version
            ))
        );

        let needs_published_path = |file: &ParsedLogPath| {
            file.file_type == StagedCommit
                && max_published_version.is_some_and(|version| file.version <= version)
        };
        if max_published_version == self.listed.max_published_version
            && !self
                .listed
                .ascending_commit_files
                .iter()
                .chain(self.listed.latest_commit_file.iter())
                .any(needs_published_path)
        {
            return Ok(None);
        }

        let replace_staged = |file: &mut ParsedLogPath| -> KernelResult<()> {
            if needs_published_path(file) {
                let location = self
                    .log_root
                    .join(&published_commit_file_name(file.version))?;
                // We expect publication to need one file, so prefer HEAD for the common case.
                // Use publication counts and timings (#3929) to evaluate HEAD versus LIST.
                let metadata = engine.storage_handler().head(&location)?;
                *file = ParsedLogPath::new(metadata)
                    .ok_or_else(|| KernelError::invalid_log_path(location))?;
            }
            Ok(())
        };

        let mut new_log_segment = self.clone();
        new_log_segment.listed.max_published_version = max_published_version;
        for file in &mut new_log_segment.listed.ascending_commit_files {
            replace_staged(file)?;
        }
        if let Some(file) = &mut new_log_segment.listed.latest_commit_file
            && needs_published_path(file)
        {
            // Reuse the replay commit's metadata to avoid a second HEAD. A checkpoint can leave
            // only latest_commit_file, which timestamp reads still need.
            if let Some(commit) = new_log_segment
                .listed
                .ascending_commit_files
                .last()
                .filter(|commit| commit.version == file.version)
            {
                file.clone_from(commit);
            } else {
                replace_staged(file)?;
            }
        }
        Ok(Some(new_log_segment))
    }

    pub(crate) fn get_unpublished_catalog_commits(&self) -> KernelResult<Vec<CatalogCommit>> {
        self.listed
            .staged_commits()
            .filter(|file| {
                self.listed
                    .max_published_version
                    .is_none_or(|v| file.version > v)
            })
            .map(|file| CatalogCommit::try_new(&self.log_root, file))
            .collect()
    }

    /// Reads scan actions from newest to oldest, using log compactions for commit reads when
    /// `use_compactions` is true. Checkpoint reads are unaffected.
    ///
    /// Returns an iterator of [`ActionsBatch`]s containing action data and an `is_log_batch` flag
    /// that is true for commits and compactions, and false for checkpoints. Also returns
    /// `CheckpointReadInfo` with stats_parsed compatibility and the checkpoint schema.
    ///
    /// `commit_read_schema` is the (physical) schema to read the commit files with, and
    /// `checkpoint_read_schema` is the (physical) schema to read checkpoint files with. This can be
    /// used to project the log files to a subset of the columns. Having two different
    /// schemas can be useful as a cheap way of doing additional filtering on the checkpoint files
    /// (e.g. filtering out remove actions).
    ///
    /// The returned engine data might have extra non-log actions (e.g. sidecar actions) outside
    /// the schema; callers must not rely on their presence.
    ///
    /// `meta_predicate` is an optional conservative predicate for checkpoint reads, not the query's
    /// final data filter. When every projected action has a reliable presence witness, their
    /// `IS NOT NULL` predicates are combined (OR), then combined (AND) with `meta_predicate`.
    /// Otherwise projection-based pruning is disabled. Readers may ignore the resulting predicate,
    /// and downstream log replay must tolerate rows that do not satisfy it.
    #[internal_api]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_actions_with_projected_checkpoint_actions(
        &self,
        engine: &dyn Engine,
        commit_read_schema: SchemaRef,
        checkpoint_read_schema: SchemaRef,
        meta_predicate: Option<PredicateRef>,
        stats_schema: Option<&StructType>,
        partition_schema: Option<&StructType>,
        use_compactions: bool,
    ) -> KernelResult<ActionsWithCheckpointInfo<Box<dyn KernelResultIterator<ActionsBatch>>>> {
        // Combine the action-presence predicate with the caller's skipping predicate so readers
        // can omit checkpoint data that cannot contain a relevant action.
        let projection_predicate = checkpoint_action_projection_predicate(&checkpoint_read_schema);
        let checkpoint_predicate =
            combine_checkpoint_predicates(projection_predicate, meta_predicate);

        // `replay` expects commit files to be sorted in descending order, so the return value here
        // is correct
        let commit_stream =
            self.read_scan_commit_actions(engine, commit_read_schema, use_compactions)?;

        let checkpoint_result = self.create_checkpoint_stream(
            engine,
            checkpoint_read_schema,
            checkpoint_predicate,
            stats_schema,
            partition_schema,
        )?;

        Ok(ActionsWithCheckpointInfo {
            actions: Box::new(commit_stream.chain(checkpoint_result.actions)),
            checkpoint_info: checkpoint_result.checkpoint_info,
        })
    }

    /// Same as [`Self::read_actions_with_projected_checkpoint_actions`], but reads the AMT
    /// `checkpoint` action as the segment's checkpoint: the commits after its version are followed
    /// by the actions it carries, and the commits and checkpoint files at or below that version are
    /// not read.
    ///
    /// `table_root` resolves the action's manifest locations. `stats_schema` is the physical stats
    /// schema the caller replays with. `amt_stats_request` reads it from the content tree's
    /// `content_stats` as `add.stats_parsed` (see [`AmtStatsRequest::for_checkpoint`]); without it,
    /// the tree's adds carry no stats.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_actions_with_checkpoint_action(
        &self,
        engine: &dyn Engine,
        checkpoint: &CheckpointAction,
        table_root: &Url,
        commit_read_schema: SchemaRef,
        checkpoint_read_schema: SchemaRef,
        stats_schema: Option<&StructType>,
        amt_stats_request: Option<AmtStatsRequest<'_>>,
    ) -> KernelResult<ActionsWithCheckpointInfo<Box<dyn KernelResultIterator<ActionsBatch>>>> {
        let version = Version::try_from(checkpoint.version())
            .ok()
            .filter(|v| *v <= self.end_version)
            .ok_or_else(|| {
                KernelError::invalid_checkpoint(format!(
                    "checkpoint action version {} is outside the log segment's versions 0..={}",
                    checkpoint.version(),
                    self.end_version
                ))
            })?;
        // A manifest commit's checkpoint action covers its version with the tree alone; an older
        // root needs the inline file actions only a standalone checkpoint carries.
        require!(
            checkpoint.content_root_version() == checkpoint.version(),
            KernelError::unsupported(format!(
                "reading a checkpoint action whose content root version {} is older than its \
                 version {version} is not yet supported",
                checkpoint.content_root_version()
            ))
        );
        // Writers stop producing checkpoint files once adaptiveMetadata is enabled, so a file at or
        // after the action's version is a standalone checkpoint.
        if let Some(checkpoint_file_version) = self.checkpoint_version.filter(|v| *v >= version) {
            return Err(KernelError::unsupported(format!(
                "reading the adaptiveMetadata standalone checkpoint at version \
                 {checkpoint_file_version} is not yet supported"
            )));
        }

        let commits = Self::read_commit_files(
            engine,
            &self
                .original_commit_paths(Some(version))?
                .into_iter()
                .map(|path| path.location.clone())
                .collect::<Vec<_>>(),
            commit_read_schema,
        )?;
        let has_stats_parsed = amt_stats_request.is_some();
        let mut add_fields = Vec::new();
        if needs_json_stats_fallback(&checkpoint_read_schema, stats_schema, has_stats_parsed) {
            add_fields.push(StructField::nullable("stats", DataType::STRING));
        }
        if let Some(amt_stats_request) = &amt_stats_request {
            add_fields.push(StructField::nullable(
                "stats_parsed",
                amt_stats_request.schema().clone(),
            ));
        }
        let checkpoint_read_schema =
            augment_checkpoint_read_schema(&checkpoint_read_schema, add_fields, false)?;
        // TODO(#3421): propagate `Result` once replay's callers can return Delta errors.
        let checkpoint_actions = read_checkpoint_action(
            engine,
            checkpoint,
            &LogRoot::new(table_root.clone())?,
            checkpoint_read_schema.clone(),
            amt_stats_request.as_ref(),
        )
        .map_err(KernelError::generic_err)?;
        Ok(ActionsWithCheckpointInfo {
            actions: Box::new(commits.chain(checkpoint_actions)),
            // TODO(#3320): the content tree reader does not produce `partitionValues_parsed`.
            checkpoint_info: CheckpointReadInfo {
                has_stats_parsed,
                has_partition_values_parsed: false,
                checkpoint_read_schema,
            },
        })
    }

    /// Whether every original commit in `(after, through]` is retained.
    /// `None` starts at version zero. Equal bounds form an empty, covered range; reversed bounds
    /// are not covered.
    pub(crate) fn has_original_commits(&self, after: Option<Version>, through: Version) -> bool {
        let mut next = match after {
            Some(v) if v >= through => return v == through,
            Some(v) => v + 1,
            None => 0,
        };
        for file in self
            .listed
            .ascending_commit_files
            .iter()
            .filter(|p| after.is_none_or(|v| p.version > v) && p.version <= through)
        {
            if next != file.version {
                return false;
            }
            if file.version == through {
                return true;
            }
            next = file.version + 1;
        }
        false
    }

    /// Whether the segment's entire replay range has original commit metadata.
    pub(crate) fn has_complete_original_commits(&self) -> bool {
        self.listed.ascending_compaction_files.is_empty() || {
            let after = self
                .checkpoint_version
                .or_else(|| self.first_replay_version()?.checked_sub(1));
            self.has_original_commits(after, self.end_version)
        }
    }

    /// Requires original commits for the segment's entire replay range.
    pub(crate) fn require_original_commits(&self) -> KernelResult<()> {
        self.require_original_commits_in_range(None)
    }

    /// Requires original commits for every version above `after` through the segment's end.
    pub(crate) fn require_original_commits_after(&self, after: Version) -> KernelResult<()> {
        self.require_original_commits_in_range(Some(after))
    }

    /// Whether the tail can be replayed without slicing a compaction across `after`.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn has_replay_after(&self, after: Version) -> bool {
        self.validate_replay_cover(Some(after)).is_ok()
    }

    /// Reads original commits and checkpoint files with the same action schema, newest first.
    #[internal_api]
    pub(crate) fn read_actions(
        &self,
        engine: &dyn Engine,
        action_schema: SchemaRef,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        self.read_original_actions(engine, action_schema.clone(), action_schema)
    }

    /// Reads checkpoint-write input, timing each source before the streams are joined.
    pub(crate) fn read_actions_for_checkpoint(
        &self,
        engine: &dyn Engine,
        action_schema: SchemaRef,
        metrics: CheckpointMetrics,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        self.read_original_actions_with_metrics(
            engine,
            action_schema.clone(),
            action_schema,
            metrics,
        )
    }

    /// The latest AMT `checkpoint` action of a snapshot of this segment whose `lastManifestCommit`
    /// is `pointer`. The action embedded in the `_last_checkpoint` hint stands in for the manifest
    /// commit `pointer` names; any other pointed commit is read (see
    /// [`Self::read_last_checkpoint_action_from_pointer`]). Without a pointer, no manifest commit
    /// precedes the snapshot, so the embedded action, if any, is the latest.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn latest_checkpoint_action(
        &self,
        engine: &dyn Engine,
        pointer: Option<&LastManifestCommit>,
    ) -> KernelResult<Option<CheckpointAction>> {
        let base = self.amt_base();
        let Some(pointer) = pointer else {
            return Ok(base.and_then(|base| base.checkpoint_action).cloned());
        };
        if let Some(action) = base.and_then(|base| base.action_named_by(pointer)) {
            return Ok(Some(action.clone()));
        }
        self.read_last_checkpoint_action_from_pointer(engine, pointer)
            .map(Some)
    }

    /// Read the AMT `checkpoint` action from the manifest commit that `pointer` (the snapshot's
    /// `lastManifestCommit`) refers to.
    ///
    /// # Errors
    /// Returns an error if the commit cannot be read, or if this segment does not list the commit,
    /// the commit carries no checkpoint action, or that action disagrees with `pointer`.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(crate) fn read_last_checkpoint_action_from_pointer(
        &self,
        engine: &dyn Engine,
        pointer: &LastManifestCommit,
    ) -> KernelResult<CheckpointAction> {
        let commit = self.find_pointed_commit(pointer).ok_or_else(|| {
            last_manifest_commit_inconsistency(
                pointer,
                "this log segment does not list that commit",
            )
        })?;
        let files = std::slice::from_ref(&commit.location);
        let batches =
            engine
                .json_handler()
                .read_json_files(files, LOG_CHECKPOINT_SCHEMA.clone(), None)?;
        let action = first_checkpoint_action(batches)?
            .ok_or_else(|| missing_pointed_checkpoint_action(pointer))?;
        require_pointed_checkpoint_action(pointer, &action)?;
        Ok(action)
    }

    /// The listed commit at `pointer`'s version, or `None` when this segment does not list it.
    /// Only the listing carries real file metadata and the location of an unpublished catalog
    /// commit. It also bounds the lookup to this snapshot: under time travel, a commit past the
    /// end version exists in storage but is not listed.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn find_pointed_commit(&self, pointer: &LastManifestCommit) -> Option<&ParsedLogPath> {
        let version = Version::try_from(pointer.version).ok()?;
        let commits = &self.listed.ascending_commit_files;
        let index = commits
            .binary_search_by_key(&version, |commit| commit.version)
            .ok()?;
        commits.get(index)
    }

    /// Reads original JSON commits newest first, without checkpoints or log compactions.
    #[internal_api]
    pub(crate) fn read_commit_actions(
        &self,
        engine: &dyn Engine,
        schema: SchemaRef,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        let files = self
            .original_commit_paths(None)?
            .into_iter()
            .map(|path| path.location.clone())
            .collect::<Vec<_>>();
        Self::read_commit_files(engine, &files, schema)
    }

    /// Reads scan commits newest first, using log compactions when `use_compactions` is true.
    pub(crate) fn read_scan_commit_actions(
        &self,
        engine: &dyn Engine,
        schema: SchemaRef,
        use_compactions: bool,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        let files = if !use_compactions {
            self.original_commit_paths(None)?
                .into_iter()
                .map(|path| path.location.clone())
                .collect()
        } else {
            self.find_commit_cover()
        };
        Self::read_commit_files(engine, &files, schema)
    }

    /// Returns original and compaction commits covering the segment's commits, newest first.
    /// Selection prefers wider compaction commits, but avoids choices that leave gaps when original
    /// commits are missing. The cover may not be minimal when compaction commits overlap.
    /// It relies on the file range guarantees of [`LogSegment`].
    pub(crate) fn find_commit_cover(&self) -> Vec<FileMeta> {
        self.find_commit_cover_after(None)
    }

    /// [`Self::find_commit_cover`] restricted to files that start after version `after`, when
    /// given. Files starting at or before `after` are excluded. A compaction that starts at or
    /// before `after` but ends after it is covered by its individual commits after `after`
    /// instead, since its actions may depend on state at or before `after`.
    fn find_commit_cover_after(&self, after: Option<Version>) -> Vec<FileMeta> {
        self.find_commit_cover_paths(after)
            .into_iter()
            .map(|path| &path.location)
            .cloned()
            .collect()
    }

    fn find_commit_cover_paths(&self, after: Option<Version>) -> Vec<&ParsedLogPath> {
        self.find_commit_cover_paths_in_range(after, self.end_version, &[])
    }

    /// The commit cover over versions in `(oldest_exclusive, newest_inclusive]`, in descending
    /// order. Each of `required_commits` is read as its own commit file, never through a log
    /// compaction. A compaction that crosses either end of the range is read as its individual
    /// commits within the range.
    fn find_commit_cover_paths_in_range(
        &self,
        oldest_exclusive: Option<Version>,
        newest_inclusive: Version,
        required_commits: &[Version],
    ) -> Vec<&ParsedLogPath> {
        let commits = self
            .listed
            .ascending_commit_files
            .iter()
            .filter(|commit| commit.version <= newest_inclusive);
        let compactions = self
            .listed
            .ascending_compaction_files
            .iter()
            .filter(|compaction| {
                matches!(
                    compaction.file_type,
                    LogPathFileType::CompactedCommit { hi } if hi <= newest_inclusive
                        && !required_commits.iter().any(|v| (compaction.version..=hi).contains(v))
                )
            });
        // Create an iterator sorted in ascending order by (initial version, end version), e.g.
        // [00.json, 00.09.compacted.json, 00.99.compacted.json, 01.json, 02.json, ..., 10.json,
        //  10.19.compacted.json, 11.json, ...]
        let all_files = itertools::Itertools::merge_by(commits, compactions, |path_a, path_b| {
            path_a.version <= path_b.version
        })
        .filter(|path| oldest_exclusive.is_none_or(|oldest| path.version > oldest));

        // Cloning all_files is cheap: it copies iterator state and references, not file metadata.
        let start_version = oldest_exclusive
            .and_then(|version| version.checked_add(1))
            .or_else(|| all_files.clone().next().map(|file| file.version));
        let mut has_gap = false;
        let mut last_pushed: Option<&ParsedLogPath> = None;

        let mut selected_files = vec![];
        for next in all_files.clone() {
            match last_pushed {
                // Resolve version number ties in favor of the later file (it covers a wider range)
                Some(prev) if prev.version == next.version => {
                    let removed = selected_files.pop();
                    trace!("Selecting {next:?} rather than {removed:?}, it covers a wider range");
                }
                // Skip later files whose start overlaps with the previous end
                Some(&ParsedLogPath {
                    file_type: LogPathFileType::CompactedCommit { hi },
                    ..
                }) if next.version <= hi => {
                    trace!("Skipping log file {next:?}, it's already covered.");
                    continue;
                }
                Some(prev) => {
                    has_gap |= prev.last_version().checked_add(1) != Some(next.version);
                }
                None => has_gap = Some(next.version) != start_version,
            }
            trace!("Provisionally selecting {next:?}");
            last_pushed = Some(next);
            selected_files.push(next);
        }
        let complete =
            !has_gap && last_pushed.is_some_and(|file| file.last_version() == newest_inclusive);
        if !complete
            && let Some(cover) = Self::complete_commit_cover(all_files.collect(), newest_inclusive)
        {
            return cover;
        }
        selected_files.reverse();
        selected_files
    }

    /// Reads original commits and checkpoint files with separate projections, newest first.
    fn read_original_actions(
        &self,
        engine: &dyn Engine,
        commit_schema: SchemaRef,
        checkpoint_schema: SchemaRef,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        self.read_original_actions_with_metrics(
            engine,
            commit_schema,
            checkpoint_schema,
            CheckpointMetrics::disabled(),
        )
    }

    fn read_original_actions_with_metrics(
        &self,
        engine: &dyn Engine,
        commit_schema: SchemaRef,
        checkpoint_schema: SchemaRef,
        metrics: CheckpointMetrics,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        let commits = {
            let _timer = metrics.start(CheckpointPhase::LogTailInput);
            self.read_commit_actions(engine, commit_schema)?
        };
        let predicate = checkpoint_action_projection_predicate(&checkpoint_schema);
        let checkpoint = {
            let _timer = metrics.start(CheckpointPhase::CheckpointInput);
            self.create_checkpoint_stream(engine, checkpoint_schema, predicate, None, None)?
        };
        let commits = metrics.input_iterator(CheckpointPhase::LogTailInput, commits);
        let checkpoint =
            metrics.input_iterator(CheckpointPhase::CheckpointInput, checkpoint.actions);
        Ok(commits.chain(checkpoint))
    }

    /// Published and staged original commits through the segment's end, newest first.
    /// `after` restricts the range to versions above that bound; `None` requests the whole
    /// replay range. Returns an error if any required original commits are unavailable.
    fn original_commit_paths(&self, after: Option<Version>) -> KernelResult<Vec<&ParsedLogPath>> {
        match after {
            Some(version) => self.require_original_commits_after(version)?,
            None => self.require_original_commits()?,
        }
        Ok(self
            .listed
            .ascending_commit_files
            .iter()
            .rev()
            .filter(|file| after.is_none_or(|v| file.version > v))
            .collect())
    }

    /// Selects scan commits, using log compactions when `use_compactions` is true.
    #[cfg(feature = "declarative-plans")]
    fn scan_commit_paths(&self, use_compactions: bool) -> KernelResult<Vec<&ParsedLogPath>> {
        if !use_compactions {
            self.original_commit_paths(None)
        } else {
            Ok(self.find_commit_cover_paths(None))
        }
    }

    /// Reads `commit_files` as log batches (`is_log_batch = true`), in the order given.
    fn read_commit_files(
        engine: &dyn Engine,
        commit_files: &[FileMeta],
        schema: SchemaRef,
    ) -> KernelResult<impl KernelResultIterator<ActionsBatch> + use<>> {
        let actions = engine
            .json_handler()
            .read_json_files(commit_files, schema, None)?
            .map_ok(|batch| ActionsBatch::new(batch, true));
        Ok(actions)
    }

    /// Scan files for `paths`, each tagged with file-constant `version` set to `version_of(path)`.
    #[cfg(feature = "declarative-plans")]
    fn version_tagged_scan_files<'a>(
        paths: impl IntoIterator<Item = &'a ParsedLogPath>,
        version_of: impl Fn(&ParsedLogPath) -> KernelResult<i64>,
    ) -> KernelResult<Vec<ScanFile>> {
        paths
            .into_iter()
            .map(|path| {
                Ok(ScanFile {
                    meta: path.location.clone(),
                    file_constants: vec![Scalar::Long(version_of(path)?)],
                })
            })
            .collect()
    }

    /// Returns scan commit files tagged with file-constant `version`.
    ///
    /// Every action in a compaction is tagged with the range's start version, not its original
    /// commit version. Callers that need original commit versions must set `use_compactions` to
    /// false.
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn commit_cover_version_tagged_scan_files(
        &self,
        use_compactions: bool,
    ) -> KernelResult<Vec<ScanFile>> {
        Self::version_tagged_scan_files(
            self.scan_commit_paths(use_compactions)?,
            ParsedLogPath::version_as_i64,
        )
    }

    /// Returns the checkpoint parts tagged with file-constant `version`, paired with the single
    /// [`FileType`] they share, or `None` when there is no checkpoint. A V2 checkpoint may be
    /// UUID-named JSON, so the caller routes the parts to the matching scan operator by `FileType`.
    ///
    /// All checkpoint parts of a version share one format (`validate_checkpoint_parts` rejects a
    /// mixed set), so a single `FileType` describes the whole group -- making a json/parquet mix
    /// unrepresentable in the return type.
    ///
    /// [`FileType`]: crate::plans::ir::nodes::FileType
    #[cfg(feature = "declarative-plans")]
    pub(crate) fn checkpoint_version_tagged_scan_files(
        &self,
    ) -> KernelResult<Option<(FileType, Vec<ScanFile>)>> {
        let parts = &self.listed.checkpoint_parts;
        let Some(first) = parts.first() else {
            return Ok(None);
        };
        let file_type = if first.is_json() {
            FileType::Json
        } else {
            FileType::Parquet
        };
        Ok(Some((
            file_type,
            Self::version_tagged_scan_files(parts, ParsedLogPath::version_as_i64)?,
        )))
    }

    /// Determines the file actions schema and extracts sidecar file references for checkpoints.
    ///
    /// This function analyzes the checkpoint to determine:
    /// 1. The file actions schema (for stats_parsed / partitionValues_parsed detection)
    /// 2. Sidecar file references if this is a V2 checkpoint
    ///
    /// The logic is:
    /// - No checkpoint parts: return (None, [])
    /// - Multi-part (always V1, no sidecars): return checkpoint schema directly
    /// - UUID-named JSON (always V2): extract sidecars, read first sidecar's schema
    /// - Classic-named or UUID-named parquet (V1 or V2): read checkpoint schema from hint or
    ///   footer, then check for sidecar column to distinguish
    ///   - Has sidecar column (V2): extract sidecars, read first sidecar's schema
    ///   - No sidecar column (V1): use checkpoint schema directly
    fn get_file_actions_schema_and_sidecars(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<(Option<SchemaRef>, Vec<FileMeta>)> {
        // Hint schema from `_last_checkpoint` avoids footer reads when available.
        // TODO(#4048): a stale hint schema without a `sidecar` column hides the file's sidecars.
        let hint_schema = self.checkpoint_hint_schema();

        // All parts of a multi-part checkpoint belong to the same table version and follow
        // the same V1 spec, so reading any one part's schema is sufficient.
        let Some(checkpoint) = self.listed.checkpoint_parts.first() else {
            return Ok((None, vec![]));
        };

        match &checkpoint.file_type {
            MultiPartCheckpoint { .. } => {
                // Multi-part checkpoints are always V1 and never have sidecars.
                let schema =
                    Self::read_checkpoint_schema(engine, checkpoint, hint_schema.as_ref())?;
                Ok((Some(schema), vec![]))
            }
            UuidCheckpoint if checkpoint.extension.as_str() == "json" => {
                // JSON checkpoint is always V2. No checkpoint schema is available since JSON
                // checkpoints don't have a parquet footer to read.
                self.read_sidecar_schema_and_files(engine, checkpoint, None)
            }
            ClassicCheckpoint | UuidCheckpoint if checkpoint.extension.as_str() == "parquet" => {
                // Parquet checkpoint (classic-named or UUID-named): either can be V1 or V2.
                // Check for sidecar column to distinguish.
                let checkpoint_schema =
                    Self::read_checkpoint_schema(engine, checkpoint, hint_schema.as_ref())?;
                if checkpoint_schema.field(SIDECAR_NAME).is_some() {
                    self.read_sidecar_schema_and_files(engine, checkpoint, Some(&checkpoint_schema))
                } else {
                    Ok((Some(checkpoint_schema), vec![]))
                }
            }
            _ => Ok((None, vec![])),
        }
    }

    /// Reads a parquet footer schema through the engine.
    fn read_footer_schema(engine: &dyn Engine, file: &FileMeta) -> KernelResult<SchemaRef> {
        Ok(engine.parquet_handler().read_parquet_footer(file)?.schema)
    }

    /// Returns the checkpoint's parquet schema, using the hint from `_last_checkpoint` if
    /// available or reading the parquet footer otherwise.
    fn read_checkpoint_schema(
        engine: &dyn Engine,
        checkpoint: &ParsedLogPath<FileMeta>,
        hint_schema: Option<&SchemaRef>,
    ) -> KernelResult<SchemaRef> {
        match hint_schema {
            Some(schema) => Ok(schema.clone()),
            None => Self::read_footer_schema(engine, &checkpoint.location),
        }
    }

    /// Extracts sidecar file references and reads the file actions schema from the first
    /// sidecar's parquet footer. If no sidecars exist, falls back to `checkpoint_schema`
    /// since V2 checkpoints may store add actions directly in the main file.
    fn read_sidecar_schema_and_files(
        &self,
        engine: &dyn Engine,
        checkpoint: &ParsedLogPath<FileMeta>,
        checkpoint_schema: Option<&SchemaRef>,
    ) -> KernelResult<(Option<SchemaRef>, Vec<FileMeta>)> {
        let sidecar_files = self.extract_sidecar_refs(engine, checkpoint)?;
        let file_actions_schema = match sidecar_files.first() {
            Some(first) => Some(Self::read_footer_schema(engine, first)?),
            None => checkpoint_schema.cloned(),
        };
        Ok((file_actions_schema, sidecar_files))
    }

    /// Returns an iterator over checkpoint data, processing sidecar files when necessary.
    ///
    /// For checkpoints that need file actions, this function:
    /// 1. Determines the file actions schema (for stats_parsed / partitionValues_parsed detection)
    /// 2. Extracts sidecar file references if present (V2 checkpoints)
    /// 3. Reads checkpoint and sidecar data using cached sidecar refs
    ///
    /// Returns a tuple of the actions iterator and [`CheckpointReadInfo`].
    fn create_checkpoint_stream(
        &self,
        engine: &dyn Engine,
        action_schema: SchemaRef,
        meta_predicate: Option<PredicateRef>,
        stats_schema: Option<&StructType>,
        partition_schema: Option<&StructType>,
    ) -> KernelResult<ActionsWithCheckpointInfo<impl KernelResultIterator<ActionsBatch> + use<>>>
    {
        let need_file_actions = schema_contains_file_actions(&action_schema);

        let (file_actions_schema, sidecar_files) = if need_file_actions {
            self.get_file_actions_schema_and_sidecars(engine)?
        } else {
            (None, vec![])
        };

        let has_stats_parsed =
            stats_schema
                .zip(file_actions_schema.as_ref())
                .is_some_and(|(stats, file_schema)| {
                    Self::schema_has_compatible_stats_parsed(file_schema, stats)
                });

        let has_partition_values_parsed = partition_schema
            .zip(file_actions_schema.as_ref())
            .is_some_and(|(ps, fs)| Self::schema_has_compatible_partition_values_parsed(fs, ps));

        let needs_json_stats_fallback =
            needs_json_stats_fallback(&action_schema, stats_schema, has_stats_parsed);
        let needs_sidecar = need_file_actions && !sidecar_files.is_empty();
        let mut add_fields = Vec::new();
        if needs_json_stats_fallback {
            add_fields.push(StructField::nullable("stats", DataType::STRING));
        }
        if let (true, Some(ss)) = (has_stats_parsed, stats_schema) {
            add_fields.push(StructField::nullable("stats_parsed", ss.clone()));
        }
        if let (true, Some(ps)) = (has_partition_values_parsed, partition_schema) {
            add_fields.push(StructField::nullable("partitionValues_parsed", ps.clone()));
        }
        let augmented_checkpoint_read_schema =
            augment_checkpoint_read_schema(&action_schema, add_fields, needs_sidecar)?;

        let checkpoint_file_meta: Vec<_> = self
            .listed
            .checkpoint_parts
            .iter()
            .map(|f| f.location.clone())
            .collect();
        let read_transform = build_collation_stats_read_transform(
            &augmented_checkpoint_read_schema,
            file_actions_schema
                .as_deref()
                .and_then(source_collation_stats)
                .filter(|_| action_schema.contains_col(["add", "stats"])),
        )?;
        let read_schema = read_transform
            .as_ref()
            .map_or(&augmented_checkpoint_read_schema, |read_transform| {
                &read_transform.read_schema
            });
        let evaluator = read_transform
            .as_ref()
            .map(|read_transform| {
                engine.evaluation_handler().new_expression_evaluator(
                    read_transform.read_schema.clone(),
                    read_transform.expression.clone(),
                    read_transform.output_schema.as_ref().clone().into(),
                )
            })
            .transpose()?;

        // Historically, we had a shared file reader trait for JSON and Parquet handlers,
        // but it was removed to avoid unnecessary coupling. This is a concrete case
        // where it *could* have been useful, but for now, we're keeping them separate.
        // If similar patterns start appearing elsewhere, we should reconsider that decision.
        let actions = match self.listed.checkpoint_parts.first() {
            Some(parsed_log_path) if parsed_log_path.extension == "json" => {
                engine.json_handler().read_json_files(
                    &checkpoint_file_meta,
                    read_schema.clone(),
                    meta_predicate.clone(),
                )?
            }
            Some(parsed_log_path) if parsed_log_path.extension == "parquet" => {
                engine.parquet_handler().read_parquet_files(
                    &checkpoint_file_meta,
                    read_schema.clone(),
                    meta_predicate.clone(),
                )?
            }
            Some(parsed_log_path) => {
                return Err(KernelError::invalid_checkpoint(format!(
                    "Unsupported checkpoint file type: {}",
                    parsed_log_path.extension,
                )));
            }
            // This is the case when there are no checkpoints in the log segment
            // so we return an empty iterator
            None => Box::new(std::iter::empty()),
        };

        // Read sidecars with the same schema as checkpoint (including stats_parsed if available).
        // The sidecar column will be null in sidecar batches, which is harmless.
        // Both checkpoint and sidecar parquet files share the same `add.stats_parsed.*` column
        // layout, so we reuse the same predicate for row group skipping.
        let sidecar_batches = if !sidecar_files.is_empty() {
            engine.parquet_handler().read_parquet_files(
                &sidecar_files,
                read_schema.clone(),
                meta_predicate,
            )?
        } else {
            Box::new(std::iter::empty())
        };

        // Chain checkpoint batches with sidecar batches.
        // The boolean flag indicates whether the batch originated from a commit file
        // (true) or a checkpoint file (false).
        let actions_iter = actions.chain(sidecar_batches).map(move |batch| {
            let batch = batch?;
            let batch = match &evaluator {
                Some(evaluator) => evaluator.evaluate(batch.as_ref())?,
                None => batch,
            };
            Ok(ActionsBatch::new(batch, false))
        });

        let checkpoint_info = CheckpointReadInfo {
            has_stats_parsed,
            has_partition_values_parsed,
            checkpoint_read_schema: read_transform
                .map_or(augmented_checkpoint_read_schema, |read_transform| {
                    read_transform.output_schema
                }),
        };
        Ok(ActionsWithCheckpointInfo {
            actions: actions_iter,
            checkpoint_info,
        })
    }

    /// Extracts sidecar file references from a checkpoint file.
    fn extract_sidecar_refs(
        &self,
        engine: &dyn Engine,
        checkpoint: &ParsedLogPath,
    ) -> KernelResult<Vec<FileMeta>> {
        // Read checkpoint with just the sidecar column
        let batches = match checkpoint.extension.as_str() {
            "json" => engine.json_handler().read_json_files(
                std::slice::from_ref(&checkpoint.location),
                Self::sidecar_read_schema(),
                None,
            )?,
            "parquet" => engine.parquet_handler().read_parquet_files(
                std::slice::from_ref(&checkpoint.location),
                Self::sidecar_read_schema(),
                None,
            )?,
            _ => return Ok(vec![]),
        };

        // Extract sidecar file references
        let mut visitor = SidecarVisitor::default();
        for batch_result in batches {
            let batch = batch_result?;
            visitor.visit_rows_of(batch.as_ref())?;
        }

        // Convert to FileMeta
        visitor
            .sidecars
            .iter()
            .map(|sidecar| sidecar.to_filemeta(&self.log_root))
            .try_collect()
    }

    /// Creates a pruned LogSegment of only the commits and compactions in
    /// `(start_v_exclusive, end_version]`, dropping checkpoint files, CRC files, and
    /// last-checkpoint metadata.
    /// Returns an error if the tail cannot be covered without slicing a compaction.
    pub(crate) fn segment_after_version(&self, start_v_exclusive: Version) -> KernelResult<Self> {
        // A checkpoint above start_v_exclusive would drop the commits between them, since the
        // returned segment keeps only (start_v_exclusive, end] and no checkpoint.
        debug_assert!(
            self.checkpoint_version
                .is_none_or(|ckpt| start_v_exclusive >= ckpt),
            "segment_after_version: start_v_exclusive ({start_v_exclusive}) is below checkpoint {:?}",
            self.checkpoint_version,
        );
        self.validate_replay_cover(Some(start_v_exclusive))?;
        let (commits, compactions) =
            self.filtered_commits_and_compactions(Some(start_v_exclusive), self.end_version);
        Ok(LogSegment {
            end_version: self.end_version,
            checkpoint_version: None,
            log_root: self.log_root.clone(),
            last_checkpoint_metadata: None,
            listed: LogSegmentFiles {
                ascending_commit_files: commits,
                ascending_compaction_files: compactions,
                checkpoint_parts: vec![],
                latest_crc_file: None,
                latest_commit_file: None,
                max_published_version: None,
            },
        })
    }

    /// Filters commits and compactions to those within `(lo_exclusive, hi_inclusive]`.
    /// If `lo_exclusive` is `None`, there is no lower bound.
    fn filtered_commits_and_compactions(
        &self,
        lo_exclusive: Option<Version>,
        hi_inclusive: Version,
    ) -> (Vec<ParsedLogPath>, Vec<ParsedLogPath>) {
        let above_lo = |v: Version| lo_exclusive.is_none_or(|lo| lo < v);
        let commits = self
            .listed
            .ascending_commit_files
            .iter()
            .filter(|c| above_lo(c.version) && c.version <= hi_inclusive)
            .cloned()
            .collect();
        let compactions = self
            .listed
            .ascending_compaction_files
            .iter()
            .filter(|c| {
                matches!(
                    c.file_type,
                    LogPathFileType::CompactedCommit { hi }
                        if above_lo(c.version) && hi <= hi_inclusive
                )
            })
            .cloned()
            .collect();
        (commits, compactions)
    }

    /// How many commits since a checkpoint, according to this log segment.
    pub(crate) fn commits_since_checkpoint(&self) -> u64 {
        // we can use 0 as the checkpoint version if there is no checkpoint since `end_version - 0`
        // is the correct number of commits since a checkpoint if there are no checkpoints
        let checkpoint_version = self.checkpoint_version.unwrap_or(0);
        debug_assert!(checkpoint_version <= self.end_version);
        self.end_version - checkpoint_version
    }

    /// How many commits since a log-compaction or checkpoint, according to this log segment.
    pub(crate) fn commits_since_log_compaction_or_checkpoint(&self) -> u64 {
        // Annoyingly we have to search all the compaction files to determine this, because we only
        // sort by start version, so technically the max end version could be anywhere in the vec.
        // We can return 0 in the case there is no compaction since end_version - 0 is the correct
        // number of commits since compaction if there are no compactions
        let max_compaction_end = self
            .listed
            .ascending_compaction_files
            .iter()
            .fold(0, |cur, f| {
                if let &ParsedLogPath {
                    file_type: LogPathFileType::CompactedCommit { hi },
                    ..
                } = f
                {
                    Version::max(cur, hi)
                } else {
                    warn!("Found invalid ParsedLogPath in ascending_compaction_files: {f:?}");
                    cur
                }
            });
        // we want to subtract off the max of the max compaction end or the checkpoint version
        let to_sub = Version::max(self.checkpoint_version.unwrap_or(0), max_compaction_end);
        debug_assert!(to_sub <= self.end_version);
        self.end_version - to_sub
    }

    pub(crate) fn validate_published(&self) -> KernelResult<()> {
        match self.listed.max_published_version {
            Some(version) if version == self.end_version => Ok(()),
            Some(version) if version < self.end_version => {
                Err(KernelError::UnpublishedVersion(version + 1))
            }
            Some(version) => Err(KernelError::invalid_log_segment(format!(
                "publication watermark {version} exceeds log segment end version {}",
                self.end_version
            ))),
            None => Err(KernelError::UnpublishedVersion(0)),
        }
    }

    /// Schema to read just the sidecar column from a checkpoint file.
    pub(crate) fn sidecar_read_schema() -> SchemaRef {
        static SIDECAR_SCHEMA: LazyLock<SchemaRef> =
            lazy_schema_ref! { nullable SIDECAR_NAME: (Sidecar::to_schema()) };
        SIDECAR_SCHEMA.clone()
    }

    fn get_field_from_add<'a>(
        checkpoint_schema: &'a StructType,
        name: &str,
    ) -> Option<&'a StructField> {
        let DataType::Struct(add) = checkpoint_schema.field("add")?.data_type() else {
            return None;
        };
        add.field(name)
    }

    /// Checks if a checkpoint schema contains a usable `add.stats_parsed` field.
    ///
    /// This validates that:
    /// 1. The `add.stats_parsed` field exists in the checkpoint schema
    /// 2. The types in `stats_parsed` are compatible with the stats schema for data skipping
    ///
    /// `stats_schema` is the physical typed schema required by the scan. It includes requested
    /// structured output fields and any data-skipping predicate fields.
    ///
    /// Both the checkpoint's `stats_parsed` schema and the `stats_schema` for data skipping
    /// use physical column names (not logical names), so direct name comparison is correct.
    ///
    /// Returns `false` if stats_parsed doesn't exist or has incompatible types.
    pub(crate) fn schema_has_compatible_stats_parsed(
        checkpoint_schema: &StructType,
        stats_schema: &StructType,
    ) -> bool {
        let Some(stats_parsed) = Self::get_field_from_add(checkpoint_schema, "stats_parsed") else {
            debug!(
                "stats_parsed not compatible: checkpoint schema does not contain add.stats_parsed field"
            );
            return false;
        };

        let DataType::Struct(stats_struct) = stats_parsed.data_type() else {
            debug!(
                "stats_parsed not compatible: add.stats_parsed field is not a Struct, got {:?}",
                stats_parsed.data_type()
            );
            return false;
        };

        if !Self::structs_have_compatible_types(
            stats_struct,
            stats_schema,
            "stats_parsed",
            CheckpointFieldKind::Stats,
        ) {
            return false;
        }

        debug!("Checkpoint schema has compatible stats_parsed for data skipping");
        true
    }

    /// Recursively checks if two struct types have compatible field types.
    ///
    /// Used by both `stats_parsed` and `partitionValues_parsed` compatibility checks.
    /// For each field in `needed`, if it exists in `available` (checkpoint):
    /// - Primitive types: allow type widening and checkpoint-specific physical encodings
    /// - Nested structs: recursively check inner fields
    /// - A needed VARIANT against an available struct: the struct must have exactly the variant's
    ///   physical fields, with compatible types. A shredded struct is not compatible with an
    ///   unshredded VARIANT.
    /// - For statistics only, Binary can back requested Geometry bounds. The engine must read the
    ///   WKB using the requested logical Geometry type and validate the file's annotation and CRS.
    ///   This accommodates footer schemas that expose only the physical type; Kernel cannot
    ///   validate an annotation or CRS absent from the reported schema.
    /// - Missing fields in checkpoint: OK (will return null when accessed)
    /// - Extra fields in checkpoint: OK (ignored)
    pub(crate) fn structs_have_compatible_types(
        available: &StructType,
        needed: &StructType,
        context: &str,
        kind: CheckpointFieldKind,
    ) -> bool {
        for needed_field in needed.fields() {
            let Some(available_field) = available.field(needed_field.name()) else {
                continue;
            };

            let nested_context = || format!("{}.{}", context, needed_field.name());
            match (available_field.data_type(), needed_field.data_type()) {
                // Both are structs: recurse
                (DataType::Struct(avail_struct), DataType::Struct(need_struct)) => {
                    if !Self::structs_have_compatible_types(
                        avail_struct,
                        need_struct,
                        &nested_context(),
                        kind,
                    ) {
                        return false;
                    }
                }
                // Non-struct types: use stats-specific rules for primitives and standard
                // schema rules otherwise.
                (avail_type, need_type) => {
                    let compatible = match (avail_type, need_type) {
                        (DataType::Primitive(a), DataType::Primitive(b)) => {
                            a.is_stats_type_compatible_with(b, kind)
                        }
                        (DataType::Struct(a), DataType::Variant(b)) => {
                            a.num_fields() == b.num_fields()
                                && b.fields().all(|f| a.field(f.name()).is_some())
                                && Self::structs_have_compatible_types(
                                    a,
                                    b,
                                    &nested_context(),
                                    kind,
                                )
                        }
                        (a, b) => a.can_read_as(b).is_ok(),
                    };
                    if !compatible {
                        debug!(
                            "{} not compatible: incompatible type for '{}': \
                             checkpoint has {:?}, stats schema needs {:?}",
                            context,
                            needed_field.name(),
                            avail_type,
                            need_type
                        );
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Checks if a checkpoint schema contains a usable `add.partitionValues_parsed` field.
    ///
    /// Validates that:
    /// 1. The `add.partitionValues_parsed` field exists in the checkpoint schema
    /// 2. The types for partition columns present in both schemas are compatible
    ///
    /// Missing partition columns in the checkpoint are OK (they simply won't contribute
    /// to row group skipping). Returns `false` if `partitionValues_parsed` doesn't exist
    /// or has incompatible types for any shared column.
    pub(crate) fn schema_has_compatible_partition_values_parsed(
        checkpoint_schema: &StructType,
        partition_schema: &StructType,
    ) -> bool {
        let Some(partition_parsed) =
            Self::get_field_from_add(checkpoint_schema, "partitionValues_parsed")
        else {
            debug!(
                "partitionValues_parsed not compatible: checkpoint schema does not contain add.partitionValues_parsed field"
            );
            return false;
        };

        let DataType::Struct(partition_struct) = partition_parsed.data_type() else {
            warn!(
                "partitionValues_parsed not compatible: add.partitionValues_parsed is not a Struct, got {:?}",
                partition_parsed.data_type()
            );
            return false;
        };

        // Flat struct: reuse the recursive type checker (trivial case with no nesting)
        if !Self::structs_have_compatible_types(
            partition_struct,
            partition_schema,
            "partitionValues_parsed",
            CheckpointFieldKind::PartitionValues,
        ) {
            return false;
        }

        debug!("Checkpoint schema has compatible partitionValues_parsed for partition pruning");
        true
    }

    /// The earliest retained original or compaction commit's start version, or `None` for an
    /// empty replay tail.
    fn first_replay_version(&self) -> Option<Version> {
        self.listed
            .ascending_commit_files
            .first()
            .map(|p| p.version)
            .into_iter()
            .chain(
                self.listed
                    .ascending_compaction_files
                    .first()
                    .map(|p| p.version),
            )
            .min()
    }

    /// Requires a complete cover from the requested lower bound through the segment's end.
    fn validate_replay_cover(&self, after: Option<Version>) -> KernelResult<()> {
        if after == Some(self.end_version) {
            return Ok(());
        }
        let start = match after {
            Some(v) => v.checked_add(1),
            None => self.first_replay_version(),
        }
        .ok_or(KernelError::EmptyLog)?;
        let mut next = start;
        for path in self.find_commit_cover_paths(after).into_iter().rev() {
            require!(next == path.version, KernelError::MissingVersion(next));
            let end = path.last_version();
            if end == self.end_version {
                return Ok(());
            }
            next = end + 1;
        }
        Err(KernelError::MissingVersion(next))
    }

    /// Finds a complete cover after greedy selection fails. Choosing the widest compaction commit
    /// can leave a gap when original commits are missing, even though a shorter candidate
    /// permits a complete suffix.
    fn complete_commit_cover(
        files: Vec<&ParsedLogPath>,
        end_version: Version,
    ) -> Option<Vec<&ParsedLogPath>> {
        let mut next = files.first()?.version;
        // Work backwards so each retained choice has a complete suffix. Reverse ordering visits
        // wider same-start compaction commits first; keep that preference only for a viable suffix.
        let mut choices = BTreeMap::new();
        for path in files.into_iter().rev() {
            let end = path.last_version();
            if end == end_version || choices.contains_key(&(end + 1)) {
                choices.entry(path.version).or_insert(path);
            }
        }

        let mut selected = Vec::new();
        loop {
            let path = *choices.get(&next)?;
            selected.push(path);
            let end = path.last_version();
            if end == end_version {
                selected.reverse();
                return Some(selected);
            }
            next = end + 1;
        }
    }

    fn require_original_commits_in_range(&self, after: Option<Version>) -> KernelResult<()> {
        let covered = match after {
            Some(version) => self.has_original_commits(Some(version), self.end_version),
            None => self.has_complete_original_commits(),
        };
        require!(
            covered,
            KernelError::OriginalCommitsUnavailable {
                start_version: after
                    .or(self.checkpoint_version)
                    .map(|version| version.saturating_add(1))
                    .or_else(|| self.first_replay_version())
                    .unwrap_or(0),
                end_version: self.end_version,
            }
        );
        Ok(())
    }

    /// Retains the files on failure so callers can classify errors using the validated state.
    /// Commits at or before the checkpoint are filtered out before replay continuity checks.
    /// Log compactions outside the range guaranteed by [`LogSegment`] are dropped.
    fn try_new_impl(
        listed_files: &mut LogSegmentFiles,
        log_root: Url,
        end_version: Option<Version>,
        last_checkpoint_metadata: Option<LastCheckpointHint>,
    ) -> KernelResult<Self> {
        let has_compactions = !listed_files.ascending_compaction_files.is_empty();
        validate_log_path_fields(listed_files)?;
        validate_compaction_files(&listed_files.ascending_compaction_files)?;
        validate_checkpoint_parts(&listed_files.checkpoint_parts)?;
        validate_commit_file_types(&listed_files.ascending_commit_files)?;
        validate_commit_files_sorted(&listed_files.ascending_commit_files)?;

        // Filter commits before/at checkpoint version
        let checkpoint_version =
            if let Some(checkpoint_file) = listed_files.checkpoint_parts.first() {
                let version = checkpoint_file.version;
                listed_files
                    .ascending_commit_files
                    .retain(|log_path| version < log_path.version);
                Some(version)
            } else {
                None
            };

        let effective_version = if has_compactions && let Some(end_version) = end_version {
            validate_end_version_with_compactions(listed_files, checkpoint_version, end_version)?
        } else {
            validate_checkpoint_commit_gap(
                checkpoint_version,
                &listed_files.ascending_commit_files,
            )?;
            validate_commit_files_contiguous(&listed_files.ascending_commit_files)?;
            validate_end_version(
                &listed_files.ascending_commit_files,
                &listed_files.checkpoint_parts,
                end_version,
            )?
        };
        // Like commits, compactions must start after the checkpoint: replay should only read
        // compactions ahead of the checkpoint.
        listed_files.ascending_compaction_files.retain(|file| {
            matches!(
                file.file_type,
                LogPathFileType::CompactedCommit { hi }
                    if checkpoint_version.is_none_or(|cp| cp < file.version)
                        && hi <= effective_version
            )
        });
        if has_compactions {
            validate_latest_commit_file_with_compactions(
                listed_files,
                checkpoint_version,
                effective_version,
            )?;
        } else {
            validate_latest_commit_file(listed_files, effective_version)?;
        }
        validate_crc(
            listed_files.latest_crc_file.as_ref(),
            checkpoint_version,
            effective_version,
        )?;

        let log_segment = LogSegment {
            end_version: effective_version,
            checkpoint_version,
            log_root,
            last_checkpoint_metadata,
            listed: std::mem::take(listed_files),
        };

        if has_compactions
            && let Err(error) = log_segment.validate_replay_cover(log_segment.checkpoint_version)
        {
            *listed_files = log_segment.listed;
            return Err(error);
        }
        info!(segment = %log_segment.summary());

        Ok(log_segment)
    }
}

/// The first checkpoint action in `batches`, or `None` when no batch carries one.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn first_checkpoint_action(
    batches: impl KernelResultIterator<Box<dyn EngineData>>,
) -> KernelResult<Option<CheckpointAction>> {
    for batch in batches {
        if let Some(action) = CheckpointAction::try_new_from_data(batch?.as_ref())? {
            return Ok(Some(action));
        }
    }
    Ok(None)
}

/// Errors unless `action`, read from the manifest commit `pointer` names, has the pointer's content
/// root version.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn require_pointed_checkpoint_action(
    pointer: &LastManifestCommit,
    action: &CheckpointAction,
) -> KernelResult<()> {
    require!(
        action.content_root_version() == pointer.content_root_version,
        last_manifest_commit_inconsistency(
            pointer,
            format!(
                "that commit's checkpoint action has content root version {}",
                action.content_root_version()
            )
        )
    );
    Ok(())
}

/// The error for when the manifest commit that `pointer` names carries no checkpoint action.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn missing_pointed_checkpoint_action(pointer: &LastManifestCommit) -> KernelError {
    last_manifest_commit_inconsistency(pointer, "that commit carries no checkpoint action")
}

/// The error for a `pointer` that the log contradicts, as explained by `detail`.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn last_manifest_commit_inconsistency(
    pointer: &LastManifestCommit,
    detail: impl Display,
) -> KernelError {
    KernelError::invalid_log_segment(format!(
        "lastManifestCommit names manifest commit version {} as the source of content root \
         version {}, but {detail}",
        pointer.version, pointer.content_root_version
    ))
}

fn validate_compaction_files(compactions: &[ParsedLogPath]) -> KernelResult<()> {
    for (i, f) in compactions.iter().enumerate() {
        let LogPathFileType::CompactedCommit { hi } = f.file_type else {
            return Err(KernelError::invalid_log_segment(format!(
                "ascending_compaction_files contains non-compaction file type: {:?}",
                f.file_type
            )));
        };
        if f.version > hi {
            return Err(KernelError::invalid_log_segment(format!(
                "compaction file has start version {} > end version {}",
                f.version, hi
            )));
        }
        // next's type is validated on its own iteration; skip sort check if it isn't a
        // CompactedCommit since the type error will be caught then.
        if let Some(next) = compactions.get(i + 1)
            && let LogPathFileType::CompactedCommit { hi: next_hi } = next.file_type
            && !(f.version < next.version || (f.version == next.version && hi <= next_hi))
        {
            return Err(KernelError::invalid_log_segment(format!(
                "ascending_compaction_files is not sorted: {f:?} -> {next:?}"
            )));
        }
    }
    Ok(())
}

fn validate_log_path_fields(listed_files: &LogSegmentFiles) -> KernelResult<()> {
    for path in listed_files.iter_all_paths() {
        let reparsed = ParsedLogPath::new(path.location.clone())
            .ok_or_else(|| KernelError::invalid_log_path(path.location.location.as_str()))?;
        require!(
            reparsed == *path,
            KernelError::invalid_log_path(format!(
                "Parsed log path fields do not match its location: {}",
                path.location.location
            ))
        );
    }
    Ok(())
}

fn validate_checkpoint_parts(parts: &[ParsedLogPath]) -> KernelResult<()> {
    if parts.is_empty() {
        return Ok(());
    }
    let n = parts.len();
    let first_version = parts[0].version;
    let mut seen_part_numbers = vec![false; n];
    for p in parts {
        if !p.is_checkpoint() {
            return Err(KernelError::invalid_checkpoint(
                "checkpoint_parts contains non-checkpoint file",
            ));
        }
        if p.version != first_version {
            return Err(KernelError::invalid_checkpoint(
                "multi-part checkpoint parts have different versions",
            ));
        }
        match p.file_type {
            LogPathFileType::MultiPartCheckpoint {
                part_num,
                num_parts,
            } if num_parts >= 2 && num_parts as usize == n => {
                let index = usize::try_from(part_num)
                    .ok()
                    .and_then(|index| index.checked_sub(1))
                    .filter(|index| *index < num_parts as usize)
                    .ok_or_else(|| {
                        KernelError::invalid_checkpoint(format!(
                            "multi-part checkpoint part number {part_num} is outside 1..={num_parts}"
                        ))
                    })?;
                require!(
                    !seen_part_numbers[index],
                    KernelError::invalid_checkpoint(format!(
                        "multi-part checkpoint contains duplicate part number {part_num}"
                    ))
                );
                seen_part_numbers[index] = true;
            }
            // The protocol requires p > 1; path parsing only validates 1 <= part_num <= p.
            LogPathFileType::MultiPartCheckpoint { num_parts, .. } if num_parts < 2 => {
                return Err(KernelError::invalid_checkpoint(format!(
                    "multi-part checkpoint must contain at least two parts but num_parts field says {num_parts}"
                )));
            }
            LogPathFileType::MultiPartCheckpoint { num_parts, .. } => {
                return Err(KernelError::invalid_checkpoint(format!(
                    "multi-part checkpoint part count mismatch: slice has {n} parts but num_parts field says {num_parts}"
                )));
            }
            _ if n > 1 => {
                return Err(KernelError::invalid_checkpoint(format!(
                    "multi-part checkpoint part count mismatch: expected {n} multi-part checkpoint files but got a non-multi-part checkpoint"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Validates that every entry is a published or staged commit file.
pub(crate) fn validate_commit_file_types(commits: &[ParsedLogPath]) -> KernelResult<()> {
    for f in commits {
        if !f.is_commit() {
            return Err(KernelError::invalid_log_segment(
                "ascending_commit_files contains non-commit file",
            ));
        }
    }
    Ok(())
}

/// Validates that commit versions are in strictly increasing order.
pub(crate) fn validate_commit_files_sorted(commits: &[ParsedLogPath]) -> KernelResult<()> {
    if let Some([a, b]) = commits
        .array_windows()
        .find(|[a, b]| a.version >= b.version)
    {
        return Err(KernelError::invalid_log_segment(format!(
            "ascending_commit_files is not sorted: {a:?} -> {b:?}"
        )));
    }
    Ok(())
}

/// Classifies a requested commit-range/table-changes start against the first available commit.
///
/// - no commit at or after the start -> [`KernelError::EmptyLog`];
/// - the first available commit is not the requested start ->
///   [`KernelError::StartVersionNotFound`], carrying that commit as `earliest`;
/// - the first available commit is the requested start -> `Ok`.
///
/// A gap *after* a present start is not handled here -- it surfaces as
/// [`KernelError::MissingVersion`] during contiguity validation in [`LogSegment::try_new`].
pub(crate) fn validate_start_version_available(
    start_version: Version,
    first_commit: Option<&ParsedLogPath>,
) -> KernelResult<()> {
    match first_commit {
        None => Err(KernelError::EmptyLog),
        Some(commit) if commit.version == start_version => Ok(()),
        Some(commit) => Err(KernelError::StartVersionNotFound {
            requested: start_version,
            earliest: commit.version,
        }),
    }
}

/// Validates that each commit version immediately follows the previous version.
pub(crate) fn validate_commit_files_contiguous(commits: &[ParsedLogPath]) -> KernelResult<()> {
    for [prev, next] in commits.array_windows() {
        let Some(expected_version) = prev.version.checked_add(1) else {
            return Err(KernelError::invalid_log_segment(format!(
                "Expected contiguous commit files, but the version after {prev:?} overflows"
            )));
        };
        if expected_version != next.version {
            return Err(KernelError::MissingVersion(expected_version));
        }
    }
    Ok(())
}

/// Validates that there is no gap between the checkpoint and the first commit file.
///
/// When a checkpoint exists and commits are also present (after filtering out commits at or before
/// the checkpoint), the first commit must immediately follow the checkpoint (i.e., be at
/// `checkpoint_version + 1`). A gap indicates missing log files.
fn validate_checkpoint_commit_gap(
    checkpoint_version: Option<Version>,
    commits: &[ParsedLogPath],
) -> KernelResult<()> {
    if let (Some(checkpoint_version), Some(first_commit)) = (checkpoint_version, commits.first()) {
        let Some(expected_version) = checkpoint_version.checked_add(1) else {
            return Err(KernelError::invalid_checkpoint(format!(
                "checkpoint version {checkpoint_version} is the maximum supported version and \
                 cannot have a subsequent commit"
            )));
        };
        require!(
            expected_version == first_commit.version,
            KernelError::MissingVersion(expected_version)
        );
    }
    Ok(())
}

/// Validates that the log segment covers exactly `end_version` (when specified) and returns the
/// effective version -- the version of the last commit, or the checkpoint version if no commits
/// are present.
///
/// Returns an error if the segment is empty (no commits and no checkpoint parts), or if the
/// effective version does not match the requested `end_version`.
fn validate_end_version(
    commits: &[ParsedLogPath],
    checkpoint_parts: &[ParsedLogPath],
    end_version: Option<Version>,
) -> KernelResult<Version> {
    let effective_version = commits
        .last()
        .or(checkpoint_parts.first())
        .ok_or(KernelError::EmptyLog)?
        .version;
    if let Some(end_version) = end_version {
        check_end_version(effective_version, end_version)?;
    }
    Ok(effective_version)
}

/// Validates an explicit target against original commits, compaction commits, and checkpoints.
fn validate_end_version_with_compactions(
    listed_files: &LogSegmentFiles,
    checkpoint_version: Option<Version>,
    end_version: Version,
) -> KernelResult<Version> {
    let latest =
        listed_files
            .ascending_commit_files
            .last()
            .map(|p| p.version)
            .into_iter()
            .chain(checkpoint_version)
            .chain(listed_files.ascending_compaction_files.iter().filter_map(
                |p| match p.file_type {
                    LogPathFileType::CompactedCommit { hi }
                        if checkpoint_version.is_none_or(|cp| p.version > cp)
                            && hi <= end_version =>
                    {
                        Some(hi)
                    }
                    _ => None,
                },
            ))
            .max()
            .ok_or(KernelError::EmptyLog)?;
    check_end_version(latest, end_version)?;
    Ok(latest)
}

/// Requires the effective version to match the requested target.
fn check_end_version(effective_version: Version, end_version: Version) -> KernelResult<()> {
    if effective_version < end_version {
        return Err(KernelError::MissingVersion(effective_version + 1));
    }
    if effective_version > end_version {
        return Err(KernelError::invalid_log_segment(format!(
            "effective version {effective_version} is newer than requested end version {end_version}"
        )));
    }
    Ok(())
}

/// Validates the `latest_commit_file` field of a [`LogSegmentFiles`]. Enforces:
///
/// 1. If `ascending_commit_files` is non-empty, `latest_commit_file` must be `Some`.
/// 2. If `latest_commit_file` is `Some`, its version must equal `effective_version`.
fn validate_latest_commit_file(
    listed: &LogSegmentFiles,
    effective_version: Version,
) -> KernelResult<()> {
    // TODO(#3293): Determine whether every non-empty commit list can require `latest_commit_file`;
    // legacy callers may omit it.
    require!(
        listed.ascending_commit_files.is_empty() || listed.latest_commit_file.is_some(),
        KernelError::internal_error(
            "latest_commit_file must be Some when ascending_commit_files is non-empty"
        )
    );
    if let Some(commit) = &listed.latest_commit_file {
        require!(
            commit.version == effective_version,
            KernelError::internal_error(format!(
                "latest_commit_file version {} does not match end_version {effective_version}",
                commit.version,
            ))
        );
    }
    Ok(())
}

/// Drops a superseded latest-original pointer before validating the hinted target's original
/// commit.
fn validate_latest_commit_file_with_compactions(
    listed_files: &mut LogSegmentFiles,
    checkpoint_version: Option<Version>,
    effective_version: Version,
) -> KernelResult<()> {
    if listed_files
        .latest_commit_file
        .as_ref()
        .is_some_and(|latest| {
            latest.version < effective_version
                && (Some(latest) == listed_files.ascending_commit_files.last()
                    || Some(latest.version) == checkpoint_version)
        })
    {
        // Grouping may retain the checkpoint-version original commit only for timestamp lookup.
        // Neither it nor an older replay commit supplies the compacted target's timestamp.
        listed_files.latest_commit_file = None;
    }
    if listed_files.latest_commit_file.is_some()
        || listed_files
            .ascending_commit_files
            .last()
            .is_some_and(|p| p.version == effective_version)
    {
        validate_latest_commit_file(listed_files, effective_version)?;
    }
    Ok(())
}

/// A CRC describes the table state at its version, so it must sit within the segment: at or above
/// the checkpoint (when present) and at or below the end version.
fn validate_crc(
    crc: Option<&ParsedLogPath>,
    checkpoint_version: Option<Version>,
    effective_version: Version,
) -> KernelResult<()> {
    let Some(crc) = crc else {
        return Ok(());
    };
    require!(
        crc.file_type == LogPathFileType::Crc,
        KernelError::invalid_log_path("latest_crc_file contains a non-CRC path")
    );
    if let Some(checkpoint_version) = checkpoint_version {
        require!(
            crc.version >= checkpoint_version,
            KernelError::internal_error(format!(
                "CRC file version {} is older than checkpoint version {checkpoint_version}",
                crc.version
            ))
        );
    }
    require!(
        crc.version <= effective_version,
        KernelError::internal_error(format!(
            "CRC file version {} is newer than log segment version {effective_version}",
            crc.version
        ))
    );
    Ok(())
}
