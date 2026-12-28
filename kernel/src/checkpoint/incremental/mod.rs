//! All-or-nothing V2 sidecar reuse.
//!
//! Stream the commit tail before inspecting the base root. If reuse fails, full construction
//! continues from the base with the same reconciliation state and any completed tail sidecars.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use url::Url;

use self::eligibility::{SidecarReuseTailValidator, tracking_enabled};
use super::metrics::{CheckpointMetrics, CheckpointPhase};
use super::{
    CheckpointIneligibility, CheckpointMode, CheckpointWriter, ReusedSidecars,
    WrittenCheckpointInfo,
};
use crate::action_reconciliation::log_replay::ActionReconciliationProcessor;
use crate::action_reconciliation::{ActionReconciliationIterator, RetentionCalculator as _};
use crate::actions::visitors::{SidecarVisitor, visit_protocol_at};
use crate::actions::{Protocol, SIDECAR_FILE_SCHEMA_TAG, SIDECAR_SIZE_IN_BYTES_TAG, Sidecar};
use crate::checkpoint::sidecar::SidecarReference;
use crate::engine_data::{GetData, TypedGetData as _};
use crate::expressions::ColumnName;
use crate::log_replay::ActionsBatch;
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, StructType, schema_ref};
use crate::table_features::TableFeature;
use crate::table_properties::{LOG_RETENTION_DURATION, parse_interval};
use crate::utils::current_time_ms;

mod eligibility;
use crate::{
    Engine, KernelError, KernelResult, KernelResultIterator, RowVisitor, Snapshot, Version,
};

const SIDECAR_REUSE_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;
const PUBLICATION_MARGIN: Duration = Duration::from_secs(6 * 60 * 60);
const MIN_CLEANUP_RETENTION: Duration = Duration::from_secs(48 * 60 * 60);

impl CheckpointWriter {
    pub(crate) fn write_incremental_checkpoint(
        &self,
        engine: &dyn Engine,
        mode: CheckpointMode,
        hint: usize,
        max_sidecar_age: Option<Duration>,
        metrics: CheckpointMetrics,
        report: &mut super::CheckpointReport,
    ) -> KernelResult<Result<WrittenCheckpointInfo, CheckpointIneligibility>> {
        let mut full_or_skip = |reason, metrics| {
            if mode == CheckpointMode::IncrementalOnly {
                return Ok(Err(reason));
            }
            report.fallback = Some(reason);
            self.write_v2_checkpoint_with_sidecars(engine, hint, metrics)
                .map(Ok)
        };
        if max_sidecar_age.is_some_and(|age| age.is_zero()) {
            return Err(KernelError::checkpoint_write(
                "max_sidecar_age must be positive",
            ));
        }
        let segment = self.snapshot.log_segment();
        let base = match self.snapshot.reuse_prerequisites() {
            Ok(version) => version,
            Err(reason) => return full_or_skip(reason, metrics),
        };
        let retention = cleanup_retention(
            self.snapshot
                .table_configuration()
                .metadata()
                .configuration(),
        )
        .ok_or_else(|| KernelError::internal_error("Validated retention is unavailable"))?;
        let reuse_window_ms = effective_reuse_window(retention, max_sidecar_age);
        let processor = ActionReconciliationProcessor::new(
            self.deleted_file_retention_timestamp()?,
            self.get_transaction_expiration_timestamp()?,
            self.snapshot.table_configuration().dv_normalization_root(),
        );
        let validator = SidecarReuseTailValidator::new(base);
        let tail = {
            let _timer = metrics.start(CheckpointPhase::LogTailInput);
            segment.read_commit_actions(engine, self.read_schema.clone())?
        };
        let replay = Arc::new(Mutex::new((validator, processor)));
        let shared = replay.clone();
        let mut tail = Self::select_checkpoint_actions(
            metrics.input_iterator(CheckpointPhase::LogTailInput, tail),
            move |batch| {
                let mut replay = shared
                    .lock()
                    .map_err(|_| KernelError::internal_error("Tail replay poisoned"))?;
                let batch = replay.0.process_batch(batch)?;
                if mode == CheckpointMode::IncrementalOnly && replay.0.rejection.is_some() {
                    return Ok(None);
                }
                replay.1.process_actions_batch(batch).map(Some)
            },
            metrics.clone(),
        );
        let mut buffered = Vec::new();
        let tail_stats = self.sample_checkpoint_stats(&mut tail, &mut buffered)?;
        let tail_parts = if let Some(stats) = &tail_stats {
            let (tail, schema) = self.transform_checkpoint_actions(
                engine,
                std::mem::take(&mut buffered)
                    .into_iter()
                    .map(Ok)
                    .chain(tail),
                stats,
                metrics.clone(),
            )?;
            let tail = ActionReconciliationIterator::new(Box::new(tail));
            Some(self.write_sidecars(engine, hint, tail, schema, &metrics)?)
        } else {
            // Sampling exhausted the tail without an active Add. Keep the buffered Removes and
            // non-file actions until the base supplies the structured collation fields.
            drop(tail);
            None
        };
        let (validator, mut processor) = Arc::into_inner(replay)
            .ok_or_else(|| KernelError::internal_error("Tail replay still in use"))?
            .into_inner()
            .map_err(|_| KernelError::internal_error("Tail replay poisoned"))?;
        report.selected_tail_actions = Some(match &tail_parts {
            Some(parts) => parts.iter_state.actions_count() as u64,
            None => buffered
                .iter()
                .map(|batch| batch.actions_count as u64)
                .sum(),
        });
        let candidate = match validator.rejection {
            Some(reason) => Err(reason),
            None => {
                self.prepare_reusable_base(engine, &metrics, reuse_window_ms, tail_stats.as_ref())?
            }
        };
        let (actions, inherited, stats): (Box<dyn KernelResultIterator<ActionsBatch>>, _, _) =
            match candidate {
                Ok((base, stats)) => (
                    Box::new(base.captured_root.into_iter().map(Ok)),
                    base.inherited,
                    Some(stats),
                ),
                Err(reason) if mode == CheckpointMode::IncrementalOnly => return Ok(Err(reason)),
                Err(reason) => {
                    report.fallback = Some(reason);
                    let actions = segment.read_checkpoint_actions_for_checkpoint(
                        engine,
                        self.read_schema.clone(),
                        metrics.clone(),
                    )?;
                    (Box::new(actions), ReusedSidecars::default(), tail_stats)
                }
            };
        let mut remaining = Self::select_checkpoint_actions(
            actions,
            move |batch| processor.process_actions_batch(batch).map(Some),
            metrics.clone(),
        );
        // During fallback, sample the base only when no tail Add determined the output schema.
        let stats = match stats {
            Some(stats) => stats,
            None => self
                .sample_checkpoint_stats(&mut remaining, &mut buffered)?
                .unwrap_or_else(|| self.schema_context.stats_schema.clone()),
        };
        let (remaining, schema) = self.transform_checkpoint_actions(
            engine,
            buffered.into_iter().map(Ok).chain(remaining),
            &stats,
            metrics.clone(),
        )?;
        let mut remaining = ActionReconciliationIterator::new(Box::new(remaining));
        if let Some(parts) = &tail_parts {
            remaining = remaining.with_shared_state(parts.iter_state.clone());
        }
        let mut root = self.write_sidecars(engine, hint, remaining, schema.clone(), &metrics)?;
        if let Some(mut tail) = tail_parts {
            tail.sidecar_metadata.append(&mut root.sidecar_metadata);
            tail.non_file_action_batches
                .append(&mut root.non_file_action_batches);
            root = tail;
        }
        self.write_checkpoint_root(engine, schema, root, inherited, &metrics)
            .map(Ok)
    }

    fn prepare_reusable_base(
        &self,
        engine: &dyn Engine,
        metrics: &CheckpointMetrics,
        reuse_window_ms: i64,
        tail_stats: Option<&SchemaRef>,
    ) -> KernelResult<Result<(ReusableBase, SchemaRef), CheckpointIneligibility>> {
        let base =
            match self.read_reusable_base(engine, metrics, current_time_ms, reuse_window_ms)? {
                Ok(base) => base,
                Err(reason) => return Ok(Err(reason)),
            };
        let context = &self.schema_context;
        let stats = if context.stats_config.write_stats_as_struct
            && self.snapshot.table_configuration().has_collations_feature()
        {
            let Some(stats) = super::collation_stats::inherited_stats_schema(
                &self.snapshot,
                context.stats_schema.clone(),
                &base.file_schema,
            )?
            else {
                return Ok(Err(CheckpointIneligibility::SchemaSampling));
            };
            tail_stats.cloned().unwrap_or(stats)
        } else {
            context.stats_schema.clone()
        };
        let (schema, _) = super::build_checkpoint_transform(
            &context.stats_config,
            &self.read_schema,
            &stats,
            context.partition_schema.as_ref(),
        )?;
        Ok(base.check_schema(&schema)?.map(|base| (base, stats)))
    }

    fn read_reusable_base(
        &self,
        engine: &dyn Engine,
        metrics: &CheckpointMetrics,
        now: impl FnOnce() -> KernelResult<i64>,
        reuse_window_ms: i64,
    ) -> KernelResult<Result<ReusableBase, CheckpointIneligibility>> {
        // TODO: Measure the second root read after summary discovery. The cached summary omits
        // non-file actions and validation inputs. Consider sharing a bounded, engine-independent
        // copy of the root only if its identity can be verified. Recheck eligibility at write time.
        let Some(root) = self
            .snapshot
            .inspect_root(engine, self.read_schema.clone(), metrics)?
        else {
            return Ok(Err(CheckpointIneligibility::IncompatibleBase));
        };
        if root.references.is_empty() {
            return Ok(Err(CheckpointIneligibility::IncompatibleBase));
        }
        if !sidecars_are_recent(&root.references, now()?, reuse_window_ms) {
            return Ok(Err(CheckpointIneligibility::SidecarAge));
        }
        if root.summary.protocols.as_slice()
            != std::slice::from_ref(self.snapshot.table_configuration().protocol())
        {
            return Ok(Err(CheckpointIneligibility::IncompatibleBase));
        }
        let [config] = root.summary.metadata.as_slice() else {
            return Ok(Err(CheckpointIneligibility::IncompatibleBase));
        };
        if !tracking_enabled(config) || !cleanup_retention_allows_reuse(config) {
            return Ok(Err(CheckpointIneligibility::MetadataTransition));
        }
        let tags = root.summary.checkpoint_metadata_tags.unwrap_or_default();
        let Some((num_adds, num_removes)) = super::sidecar_action_counts(&tags) else {
            return Ok(Err(CheckpointIneligibility::IncompleteSummary));
        };
        let declared_bytes = tags
            .get(SIDECAR_SIZE_IN_BYTES_TAG)
            .and_then(|size| size.parse().ok());
        if declared_bytes != Some(root.bytes) {
            return Ok(Err(CheckpointIneligibility::IncompleteSummary));
        }
        let Some(file_schema) = tags
            .get(SIDECAR_FILE_SCHEMA_TAG)
            .and_then(|value| serde_json::from_str::<StructType>(value).ok())
        else {
            return Ok(Err(CheckpointIneligibility::SchemaMismatch));
        };
        Ok(Ok(ReusableBase {
            file_schema,
            captured_root: root.batches,
            inherited: ReusedSidecars {
                references: root.references,
                num_adds,
                num_removes,
            },
        }))
    }
}

struct InspectedRoot {
    batches: Vec<ActionsBatch>,
    references: Vec<SidecarReference>,
    summary: RootSummary,
    bytes: u64,
}

impl Snapshot {
    fn reuse_prerequisites(&self) -> Result<Version, CheckpointIneligibility> {
        let config = self.table_configuration();
        if !self.is_built_as_latest() {
            return Err(CheckpointIneligibility::HistoricalSnapshot);
        }
        if !config.is_feature_enabled(&TableFeature::RowTracking)
            || !tracking_enabled(config.metadata().configuration())
        {
            return Err(CheckpointIneligibility::RowTracking);
        }
        if !cleanup_retention_allows_reuse(config.metadata().configuration()) {
            return Err(CheckpointIneligibility::CleanupRetention);
        }
        match self.log_segment().listed.checkpoint_parts.as_slice() {
            [base] if base.version < self.version() => Ok(base.version),
            _ => Err(CheckpointIneligibility::IncompatibleBase),
        }
    }

    fn inspect_root(
        &self,
        engine: &dyn Engine,
        schema: SchemaRef,
        metrics: &CheckpointMetrics,
    ) -> KernelResult<Option<InspectedRoot>> {
        let segment = self.log_segment();
        let [base] = segment.listed.checkpoint_parts.as_slice() else {
            return Ok(None);
        };
        let _timer = metrics.start(CheckpointPhase::CheckpointInput);
        let files = std::slice::from_ref(&base.location);
        let batches = match base.extension.as_str() {
            "json" => engine.json_handler().read_json_files(files, schema, None)?,
            "parquet" => engine
                .parquet_handler()
                .read_parquet_files(files, schema, None)?,
            _ => {
                return Err(KernelError::invalid_checkpoint(
                    "Unsupported checkpoint extension",
                ));
            }
        };
        let mut visitor = SidecarReferenceVisitor {
            log_root: &segment.log_root,
            references: Vec::new(),
            has_missing_modification_time: false,
        };
        let mut summary = RootSummary::default();
        // Keep root batches for non-file reconciliation. An inline checkpoint may be huge,
        // so stop as soon as a batch contains file actions.
        let mut captured = Vec::new();
        for batch in batches {
            let batch = batch?;
            metrics.record_checkpoint_rows(batch.len());
            visitor.visit_rows_of(batch.as_ref())?;
            summary.visit_rows_of(batch.as_ref())?;
            if summary.has_file_actions {
                return Ok(None);
            }
            captured.push(ActionsBatch::new(batch, false));
        }
        let references = visitor.references;
        if visitor.has_missing_modification_time {
            return Err(KernelError::invalid_checkpoint(
                "Missing sidecar.modificationTime",
            ));
        }
        if (!references.is_empty()
            || !summary.checkpoint_metadata_versions.is_empty()
            || base.file_type == crate::path::LogPathFileType::UuidCheckpoint)
            && summary.checkpoint_metadata_versions != [crate::version_as_i64(base.version)?]
        {
            return Err(KernelError::invalid_checkpoint(
                "V2 base sidecar references require one matching checkpointMetadata action",
            ));
        }
        let mut seen = HashSet::new();
        let mut bytes = 0u64;
        for reference in &references {
            if !seen.insert(reference.file_meta.location.as_str()) {
                return Err(KernelError::invalid_checkpoint(
                    "V2 base references the same sidecar more than once",
                ));
            }
            bytes = bytes
                .checked_add(reference.file_meta.size)
                .ok_or_else(|| KernelError::invalid_checkpoint("sidecar sizes overflow"))?;
        }
        Ok(Some(InspectedRoot {
            batches: captured,
            summary,
            references,
            bytes,
        }))
    }
}

fn effective_reuse_window(retention: Duration, requested: Option<Duration>) -> i64 {
    let default_age = Duration::from_millis(SIDECAR_REUSE_WINDOW_MS as u64);
    let age = requested
        .unwrap_or(default_age)
        .min(retention - PUBLICATION_MARGIN);
    i64::try_from(age.as_millis()).unwrap_or(i64::MAX)
}

fn cleanup_retention_allows_reuse(configuration: &HashMap<String, String>) -> bool {
    cleanup_retention(configuration).is_some()
}

fn cleanup_retention(configuration: &HashMap<String, String>) -> Option<Duration> {
    // Cached retention settings cannot pin sidecars or prevent a concurrent retention change.
    // The caller must also coordinate cleanup through publication.
    [
        (
            "delta.checkpointRetentionDuration",
            Duration::from_secs(2 * 24 * 60 * 60),
        ),
        (
            LOG_RETENTION_DURATION,
            Duration::from_secs(30 * 24 * 60 * 60),
        ),
    ]
    .into_iter()
    .try_fold(Duration::MAX, |minimum, (key, default)| {
        let retention = configuration
            .get(key)
            .map_or(Some(default), |value| {
                if value.split_whitespace().count() == 3 {
                    parse_interval(value, true).ok()
                } else {
                    None
                }
            })
            .filter(|retention| *retention >= MIN_CLEANUP_RETENTION)?;
        Some(minimum.min(retention))
    })
}

struct ReusableBase {
    file_schema: StructType,
    captured_root: Vec<ActionsBatch>,
    inherited: ReusedSidecars,
}

impl ReusableBase {
    fn check_schema(
        self,
        schema: &StructType,
    ) -> KernelResult<Result<Self, CheckpointIneligibility>> {
        if &self.file_schema != schema.project(&["add", "remove"])?.as_ref() {
            return Ok(Err(CheckpointIneligibility::SchemaMismatch));
        }
        Ok(Ok(self))
    }
}

fn sidecars_are_recent(references: &[SidecarReference], now_ms: i64, reuse_window_ms: i64) -> bool {
    references.iter().all(|reference| {
        sidecar_is_recent(reference.file_meta.last_modified, now_ms, reuse_window_ms)
    })
}

fn sidecar_is_recent(modification_time: i64, now_ms: i64, reuse_window_ms: i64) -> bool {
    modification_time > 0
        && now_ms
            .checked_sub(modification_time)
            .is_some_and(|age| (0..reuse_window_ms).contains(&age))
}

#[derive(Default)]
struct RootSummary {
    has_file_actions: bool,
    protocols: Vec<Protocol>,
    metadata: Vec<HashMap<String, String>>,
    checkpoint_metadata_versions: Vec<i64>,
    checkpoint_metadata_tags: Option<HashMap<String, String>>,
}

impl RowVisitor for RootSummary {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let schema = schema_ref! {
                nullable "add": { nullable "path": STRING },
                nullable "remove": { nullable "path": STRING },
                nullable "checkpointMetadata": {
                    nullable "version": LONG,
                    nullable "tags": { STRING => nullable STRING },
                },
                nullable "metaData": {
                    nullable "id": STRING,
                    nullable "configuration": { STRING => nullable STRING },
                },
                (&crate::actions::PROTOCOL_FIELD),
            };
            schema.leaves(None)
        });
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [
            add,
            remove,
            checkpoint,
            tags,
            metadata,
            config,
            protocol @ ..,
        ] = getters
        else {
            return Err(KernelError::internal_error("Expected root action getters"));
        };
        for row in 0..row_count {
            if let Some(protocol) = visit_protocol_at(row, protocol)? {
                self.protocols.push(protocol);
            }
            if metadata.get_str(row, "metaData.id")?.is_some() {
                self.metadata
                    .push(config.get(row, "metaData.configuration")?);
            }
            self.has_file_actions |= add.get_str(row, "add.path")?.is_some()
                || remove.get_str(row, "remove.path")?.is_some();
            if let Some(version) = checkpoint.get_long(row, "checkpointMetadata.version")? {
                self.checkpoint_metadata_versions.push(version);
                self.checkpoint_metadata_tags = tags
                    .get_map(row, "checkpointMetadata.tags")?
                    .map(|map| map.materialize());
            }
        }
        Ok(())
    }
}

/// Collects base sidecar references, preserving null-valued tags that `Sidecar` drops.
struct SidecarReferenceVisitor<'a> {
    log_root: &'a Url,
    references: Vec<SidecarReference>,
    has_missing_modification_time: bool,
}

impl RowVisitor for SidecarReferenceVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        SidecarVisitor::default().selected_column_names_and_types()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [path, size_in_bytes, modification_time, tags] = getters else {
            return Err(KernelError::internal_error(
                "Expected sidecar reference getters",
            ));
        };
        for row in 0..row_count {
            if let Some(path) = path.get_opt(row, "sidecar.path")? {
                let modification_time =
                    modification_time.get_opt(row, "sidecar.modificationTime")?;
                self.has_missing_modification_time |= modification_time.is_none();
                let sidecar = Sidecar {
                    path,
                    size_in_bytes: size_in_bytes.get(row, "sidecar.sizeInBytes")?,
                    modification_time: modification_time.unwrap_or(0),
                    tags: None,
                };
                let tags: Option<HashMap<String, Option<String>>> =
                    tags.get_map(row, "sidecar.tags")?.map(|map| {
                        map.keys()
                            .map(|key| (key.to_owned(), map.get(key).map(str::to_owned)))
                            .collect()
                    });
                self.references.push(SidecarReference {
                    file_meta: sidecar.to_filemeta(self.log_root)?,
                    path: sidecar.path,
                    tags,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
