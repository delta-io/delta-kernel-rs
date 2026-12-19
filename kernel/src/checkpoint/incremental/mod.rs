//! All-or-nothing V2 sidecar reuse.
//!
//! Tail sidecars finish before the base root is inspected for reuse. Root summaries, fresh
//! sidecar ages and tail eligibility select reuse or full continuation through the same
//! reconciliation processor. Successful reuse never opens inherited sidecars.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use url::Url;

use self::eligibility::{SidecarReuseTailValidator, tracking_enabled};
use super::metrics::{CheckpointMetrics, CheckpointPhase};
use super::{
    CheckpointIneligibility, CheckpointWriter, ReusedSidecars, SidecarOutput, WrittenCheckpointInfo,
};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::log_replay::ActionReconciliationProcessor;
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
const MIN_CLEANUP_RETENTION: Duration = Duration::from_secs(48 * 60 * 60);

impl CheckpointWriter {
    pub(crate) fn write_incremental_checkpoint(
        &self,
        engine: &dyn Engine,
        hint: usize,
        metrics: CheckpointMetrics,
        report: &mut super::CheckpointReport,
    ) -> KernelResult<WrittenCheckpointInfo> {
        let segment = self.snapshot.log_segment();
        let base = match self.snapshot.reuse_prerequisites() {
            Ok(version) => version,
            Err(reason) => {
                report.fallback = Some(reason);
                return self.write_v2_checkpoint_with_sidecars(engine, hint, metrics);
            }
        };
        let processor = ActionReconciliationProcessor::new(
            self.deleted_file_retention_timestamp()?,
            self.get_transaction_expiration_timestamp()?,
            self.snapshot.table_configuration().dv_normalization_root(),
        );
        let validator = SidecarReuseTailValidator::new(
            engine,
            self.read_schema.clone(),
            segment.listed.ascending_commit_files.iter(),
            base,
        )?;
        let tail = {
            let _timer = metrics.start(CheckpointPhase::LogTailInput);
            segment.read_commit_actions(engine, validator.read_schema().clone())?
        };
        let replay = Arc::new(Mutex::new((validator, processor)));
        let shared = replay.clone();
        let (tail, schema) = self.reconcile_checkpoint_actions(
            engine,
            metrics.input_iterator(CheckpointPhase::LogTailInput, tail),
            move |batch| {
                let mut replay = shared
                    .lock()
                    .map_err(|_| KernelError::internal_error("Tail replay poisoned"))?;
                let batch = replay.0.process_batch(batch)?;
                replay.1.process_actions_batch(batch)
            },
            metrics.clone(),
            false,
        )?;
        let state = tail.state();
        let mut output = SidecarOutput::default();
        self.write_sidecar_phase(engine, hint, tail, &schema, &mut output, &metrics)?;
        let (validator, mut processor) = Arc::into_inner(replay)
            .ok_or_else(|| KernelError::internal_error("Tail replay still in use"))?
            .into_inner()
            .map_err(|_| KernelError::internal_error("Tail replay poisoned"))?;
        report.selected_tail_actions = Some(state.actions_count() as u64);
        let candidate = match validator.rejection {
            Some(reason) => Err(reason),
            None => self.read_reusable_base(engine, &metrics, &schema, current_time_ms)?,
        };
        let (actions, inherited): (Box<dyn KernelResultIterator<ActionsBatch>>, _) = match candidate
        {
            Ok(base) => (
                Box::new(base.captured_root.into_iter().map(Ok)),
                base.inherited,
            ),
            Err(reason) => {
                report.fallback = Some(reason);
                let actions = segment.read_checkpoint_actions_for_checkpoint(
                    engine,
                    self.read_schema.clone(),
                    metrics.clone(),
                )?;
                (Box::new(actions), ReusedSidecars::default())
            }
        };
        let (remaining, _) = self.reconcile_checkpoint_actions(
            engine,
            actions,
            move |batch| processor.process_actions_batch(batch),
            metrics.clone(),
            false,
        )?;
        self.write_sidecar_phase(
            engine,
            hint,
            remaining.with_shared_state(state.clone()),
            &schema,
            &mut output,
            &metrics,
        )?;
        self.finish_sidecar_checkpoint(engine, state, schema, output, inherited, metrics)
    }

    fn read_reusable_base(
        &self,
        engine: &dyn Engine,
        metrics: &CheckpointMetrics,
        schema: &SchemaRef,
        now: impl FnOnce() -> KernelResult<i64>,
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
        let now_ms = now()?;
        if root
            .references
            .iter()
            .any(|reference| !sidecar_is_recent(reference.file_meta.last_modified, now_ms))
        {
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
        let inherited_schema = tags
            .get(SIDECAR_FILE_SCHEMA_TAG)
            .and_then(|value| serde_json::from_str::<StructType>(value).ok());
        if inherited_schema.as_ref() != Some(schema.project(&["add", "remove"])?.as_ref()) {
            return Ok(Err(CheckpointIneligibility::SchemaMismatch));
        }
        Ok(Ok(ReusableBase {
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
        if config.has_collations_feature()
            || config.is_feature_supported(&TableFeature::ClusteredTable)
        {
            return Err(CheckpointIneligibility::SchemaSampling);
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

fn cleanup_retention_allows_reuse(configuration: &HashMap<String, String>) -> bool {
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
    .all(|(key, default)| {
        configuration
            .get(key)
            .map_or(Some(default), |value| {
                // The shared parser accepts a prefix of compound intervals. Reuse requires a
                // complete supported value so it cannot overestimate a cleaner's retention.
                if value.split_whitespace().count() == 3 {
                    parse_interval(value, true).ok()
                } else {
                    None
                }
            })
            .is_some_and(|retention| retention >= MIN_CLEANUP_RETENTION)
    })
}

struct ReusableBase {
    captured_root: Vec<ActionsBatch>,
    inherited: ReusedSidecars,
}

fn sidecar_is_recent(modification_time: i64, now_ms: i64) -> bool {
    modification_time > 0
        && now_ms
            .checked_sub(modification_time)
            .is_some_and(|age| (0..SIDECAR_REUSE_WINDOW_MS).contains(&age))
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
