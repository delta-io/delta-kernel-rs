//! Defines [`LogReplayScanner`] used by [`TableChangesScan`] to process commit files and extract
//! the metadata needed to generate the Change Data Feed.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::{Arc, LazyLock};

use itertools::Itertools;
use tracing::info;

use crate::actions::visitors::{InCommitTimestampVisitor, visit_deletion_vector_at};
use crate::actions::{
    ADD_FIELD, CDC_FIELD, COMMIT_INFO_NAME, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol,
    REMOVE_FIELD,
};
use crate::engine_data::{GetData, TypedGetData};
use crate::expressions::{ColumnName, MapToStructOptions, column_name};
use crate::path::{AsUrl, ParsedLogPath};
use crate::scan::data_skipping::DataSkippingFilter;
use crate::scan::state::DvInfo;
use crate::schema::{ColumnNamesAndTypes, DataType, MetadataColumnSpec, SchemaRef, schema_ref};
use crate::table_changes::CdfMode;
use crate::table_changes::scan_file::{cdf_scan_row_expression, cdf_scan_row_schema};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{Operation, TableFeature, format_features};
use crate::utils::require;
use crate::{
    DeltaError, Engine, EngineData, Error, ExpressionEvaluator, FileDataReadResultIterator,
    KernelError, KernelResult, KernelResultIterator, PredicateRef, Result, ResultIterator,
    RowVisitor, Version,
};

#[cfg(test)]
mod tests;

/// Scan metadata for a Change Data Feed query. This holds metadata that's needed to read data rows.
pub(crate) struct TableChangesScanMetadata {
    /// Engine data with the schema defined in [`scan_row_schema`]
    ///
    /// Note: The schema of the engine data will be updated in the future to include columns
    /// used by Change Data Feed.
    pub(crate) scan_metadata: Box<dyn EngineData>,
    /// The selection vector used to filter the `scan_metadata`.
    pub(crate) selection_vector: Vec<bool>,
    /// A map from a remove action's path to its deletion vector
    pub(crate) remove_dvs: Arc<HashMap<String, DvInfo>>,
}

/// Given an iterator of [`ParsedLogPath`] returns an iterator of [`TableChangesScanMetadata`].
/// Each row that is selected in the returned `TableChangesScanMetadata.scan_metadata` (according
/// to the `selection_vector` field) _must_ be processed to complete the scan. Non-selected
/// rows _must_ be ignored.
///
/// Note: The [`ParsedLogPath`]s in the `commit_files` iterator must be ordered, contiguous
/// (JSON) commit files.
pub(crate) fn table_changes_action_iter<I>(
    engine: Arc<dyn Engine>,
    start_table_configuration: &TableConfiguration,
    commit_files: I,
    table_schema: SchemaRef,
    physical_predicate: Option<(PredicateRef, SchemaRef)>,
    range: RangeInclusive<Version>,
) -> Result<impl ResultIterator<TableChangesScanMetadata> + use<I>>
where
    I: IntoIterator<Item = ParsedLogPath>,
    I::IntoIter: Send,
{
    // The data-reading (`execute`) path always uses change-data-file semantics.
    table_changes_action_iter_with_mode(
        engine,
        start_table_configuration,
        commit_files,
        table_schema,
        physical_predicate,
        range,
        CdfMode::ChangeDataFeed,
    )
}

/// Replays change-feed actions according to `mode`.
///
/// [`CdfMode::ChangeDataFeed`] uses `AddCDCFile` actions because they contain changes recorded by
/// the writer. [`CdfMode::RowTracking`] ignores those actions and reconstructs changes from
/// row lineage in the data files referenced by `add` and `remove` actions.
pub(crate) fn table_changes_action_iter_with_mode<I>(
    engine: Arc<dyn Engine>,
    start_table_configuration: &TableConfiguration,
    commit_files: I,
    table_schema: SchemaRef,
    physical_predicate: Option<(PredicateRef, SchemaRef)>,
    range: RangeInclusive<Version>,
    mode: CdfMode,
) -> Result<impl ResultIterator<TableChangesScanMetadata> + use<I>>
where
    I: IntoIterator<Item = ParsedLogPath>,
    I::IntoIter: Send,
{
    let prepare_schema = replay_schema(PreparePhaseVisitor::schema())?;
    let scan_schema = replay_schema(CommitScanProcessor::schema())?;

    // Skip against the raw `{ add, remove, ... }` action batch: table_changes must resolve
    // deletion vector pairs before filtering, so unlike the scan path it operates on raw
    // batches with stats parsed from `add.stats` JSON.
    let filter = physical_predicate.and_then(|(predicate, _)| {
        DataSkippingFilter::for_raw_action_batch(
            engine.as_ref(),
            predicate,
            start_table_configuration,
            scan_schema.clone(),
            MapToStructOptions::default(),
        )
    });

    let commit_files = commit_files.into_iter().collect_vec();
    let locations = commit_files
        .iter()
        .map(|commit| commit.location.clone())
        .collect_vec();
    let file_indices: Arc<HashMap<_, _>> = Arc::new(
        locations
            .iter()
            .enumerate()
            .map(|(index, file)| (file.location.to_string(), index))
            .collect(),
    );
    // Each pass submits the full range so engines can overlap file reads. Independent readers
    // let preparation discard action batches before the scan pass needs them.
    let json = engine.json_handler();
    let prepare_reader = CommitBatchReader::new(
        file_indices.clone(),
        json.read_json_files(&locations, prepare_schema, None)?,
    );
    let scan_reader = CommitBatchReader::new(
        file_indices,
        json.read_json_files(&locations, scan_schema.clone(), None)?,
    );
    let mut replay = Some(TableChangesReplay {
        engine,
        commits: commit_files.into_iter().enumerate(),
        table_configuration: start_table_configuration.clone(),
        table_schema,
        scan_schema,
        mode,
        range,
        filter,
        prepare_reader,
        scan_reader,
        current_scan: None,
    });
    Ok(std::iter::from_fn(move || {
        match replay.as_mut()?.try_next() {
            Ok(Some(batch)) => Some(Ok(batch)),
            result => {
                // Release both readers on completion or error, even if the caller keeps the
                // exhausted iterator alive.
                replay = None;
                result.transpose()
            }
        }
    }))
}

/// Adds source-file metadata so each replay pass can attribute batches to commits.
fn replay_schema(schema: SchemaRef) -> KernelResult<SchemaRef> {
    schema
        .add_metadata_column(FILE_PATH_COLUMN_NAME, MetadataColumnSpec::FilePath)
        .map(Arc::new)
}

/// Coordinates preparation and scanning while replaying commits in order.
struct TableChangesReplay {
    engine: Arc<dyn Engine>,
    commits: std::iter::Enumerate<std::vec::IntoIter<ParsedLogPath>>,
    table_configuration: TableConfiguration,
    table_schema: SchemaRef,
    scan_schema: SchemaRef,
    mode: CdfMode,
    range: RangeInclusive<Version>,
    filter: Option<DataSkippingFilter>,
    prepare_reader: CommitBatchReader,
    scan_reader: CommitBatchReader,
    current_scan: Option<(usize, CommitScanProcessor)>,
}

impl TableChangesReplay {
    fn try_next(&mut self) -> Result<Option<TableChangesScanMetadata>> {
        loop {
            if let Some((index, processor)) = &self.current_scan {
                if let Some(batch) = self.scan_reader.next_batch_for_commit(*index)? {
                    return Ok(Some(
                        processor.scan_batch(batch.as_ref(), self.filter.as_ref())?,
                    ));
                }
                self.current_scan = None;
            }
            let Some((index, commit)) = self.commits.next() else {
                return Ok(None);
            };
            let version = commit.version;
            let scanner = LogReplayScanner::try_new(
                &mut self.table_configuration,
                commit,
                self.prepare_reader.batches_for_commit(index),
                &self.table_schema,
                self.range.clone(),
                self.mode,
            )
            .map_err(|error| match error {
                Error::Delta(error) => {
                    Error::Delta(error.with_context(format!("commit v={version}")))
                }
                other => other,
            })?;
            self.current_scan = Some((
                index,
                scanner.into_scan_processor(self.engine.as_ref(), self.scan_schema.clone())?,
            ));
        }
    }
}

/// Groups an ordered multi-file JSON stream into per-commit batch streams.
///
/// Callers must request commits in file order and drain each commit before advancing. The reader
/// buffers the first batch of the next nonempty commit as lookahead and treats commits without
/// nonempty batches as empty.
struct CommitBatchReader {
    file_indices: Arc<HashMap<String, usize>>,
    batches: std::iter::Fuse<FileDataReadResultIterator>,
    pending_batch: Option<(usize, Box<dyn EngineData>)>,
}

impl CommitBatchReader {
    fn new(file_indices: Arc<HashMap<String, usize>>, batches: FileDataReadResultIterator) -> Self {
        Self {
            file_indices,
            batches: batches.fuse(),
            pending_batch: None,
        }
    }

    fn batches_for_commit(
        &mut self,
        commit_file_index: usize,
    ) -> impl KernelResultIterator<Box<dyn EngineData>> + '_ {
        let mut finished = false;
        std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let result = self.next_batch_for_commit(commit_file_index);
            finished = !matches!(result, Ok(Some(_)));
            result.transpose()
        })
    }

    fn next_batch_for_commit(
        &mut self,
        commit_file_index: usize,
    ) -> KernelResult<Option<Box<dyn EngineData>>> {
        let (batch_file_index, batch) = match self.pending_batch.take() {
            Some(batch) => batch,
            None => loop {
                let Some(batch) = self.batches.next() else {
                    return Ok(None);
                };
                let batch = batch?;
                if batch.is_empty() {
                    continue;
                }

                let mut visitor = FilePathVisitor::default();
                visitor.visit_rows_of(batch.as_ref())?;
                let path = visitor.file_path.ok_or_else(|| {
                    KernelError::internal_error(
                        "table_changes received a JSON batch without a file path",
                    )
                })?;
                let batch_file_index = *self.file_indices.get(&path).ok_or_else(|| {
                    KernelError::internal_error(format!(
                        "table_changes received a JSON batch for unrequested commit file {path}"
                    ))
                })?;
                break (batch_file_index, batch);
            },
        };
        match batch_file_index.cmp(&commit_file_index) {
            Ordering::Less => Err(KernelError::internal_error(format!(
                "table_changes received an out-of-order JSON batch for commit file index \
                 {batch_file_index} while reading commit file index {commit_file_index}; \
                 JsonHandler::read_json_files must return batches in requested-file order"
            ))),
            Ordering::Equal => Ok(Some(batch)),
            Ordering::Greater => {
                self.pending_batch = Some((batch_file_index, batch));
                Ok(None)
            }
        }
    }
}

const FILE_PATH_COLUMN_NAME: &str = "_file";

/// Reads the file path that identifies a JSON batch's source commit.
#[derive(Default)]
struct FilePathVisitor {
    file_path: Option<String>,
}

impl RowVisitor for FilePathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![column_name!(FILE_PATH_COLUMN_NAME)],
                vec![DataType::STRING],
            )
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'b>(&mut self, row_count: usize, getters: &[&'b dyn GetData<'b>]) -> KernelResult<()> {
        require!(
            getters.len() == 1,
            KernelError::InternalError(format!(
                "Wrong number of FilePathVisitor getters: {}",
                getters.len()
            ))
        );
        if row_count > 0 {
            // JSON batches cannot span files, so the first row identifies the source file.
            self.file_path = getters[0]
                .get_str(0, FILE_PATH_COLUMN_NAME)?
                .map(ToString::to_string);
        }
        Ok(())
    }
}

/// Processes a single commit file from the log to generate an iterator of
/// [`TableChangesScanMetadata`]. The scanner operates in two phases that _must_ be performed in the
/// following order:
/// 1. Prepare phase [`LogReplayScanner::try_new`]: This iterates over every action in the commit.
///    In this phase, we do the following:
///     - Determine if there exist any `cdc` actions. We determine this in the first phase because
///       the selection vectors for actions are lazily constructed in phase 2. We must know ahead of
///       time whether to filter out add/remove actions. In [`CdfMode::RowTracking`] mode `cdc`
///       actions are ignored entirely, so add/remove actions always drive the feed.
///     - Constructs the remove deletion vector map from paths belonging to `remove` actions to the
///       action's corresponding [`DvInfo`]. This map will be filtered to only contain paths that
///       exists in another `add` action _within the same commit_. We store the result in
///       `remove_dvs`. Deletion vector resolution affects whether a remove action is selected in
///       the second phase, so we must perform it ahead of time in phase 1.
///     - Ensure that reading is supported on any protocol updates.
///     - Ensure that the mode's required table feature remains enabled on metadata updates.
///     - Ensure that schema updates satisfy the mode's compatibility policy. Change Data Feed mode
///       requires equality; row-tracking mode allows additive nullable columns and relaxed
///       nullability, but rejects datatype changes.
///     - Read the in-commit timestamp from `CommitInfo` when that feature is enabled.
///
/// Note: We check the protocol, mode-specific table feature, and schema compatibility in phase 1
/// in order to detect errors and fail early.
///
/// Note: The reader feature [`ReaderFeatures::DeletionVectors`] controls whether the table is
/// allowed to contain deletion vectors. [`TableProperties`].enable_deletion_vectors only
/// determines whether writers are allowed to create _new_ deletion vectors. Hence, we do not need
/// to check the table property for deletion vector enablement.
///
/// See https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors
///
/// 2. Scan file generation phase [`CommitScanProcessor::scan_batch`]: This iterates over every
///    action in the commit, and generates [`TableChangesScanMetadata`]. It does so by transforming
///    the actions using [`add_transform_expr`], and generating selection vectors with the following
///    rules:
///     - If a `cdc` action was found in the prepare phase, only `cdc` actions are selected
///     - Otherwise, select `add` and `remove` actions. Note that only `remove` actions that do not
///       share a path with an `add` action are selected.
///
/// Preparation memory grows with the current commit's add paths and removal deletion vectors.
struct LogReplayScanner {
    // True if a `cdc` action was found after running [`LogReplayScanner::try_new`]
    has_cdc_action: bool,
    // A map from path to the deletion vector from the remove action. It is guaranteed that there
    // is an add action with the same path in this commit
    remove_dvs: HashMap<String, DvInfo>,
    // The commit file that this replay scanner will operate on.
    commit_file: ParsedLogPath,
    // The in-commit timestamp when enabled, or the commit file modification time otherwise.
    timestamp: i64,
}

impl LogReplayScanner {
    /// Constructs a LogReplayScanner, performing the Prepare phase detailed in
    /// [`LogReplayScanner`]. This iterates over each action in the commit. It performs the
    /// following:
    /// 1. Check the commits for the presence of a `cdc` action.
    /// 2. Construct a map from path to deletion vector of remove actions that share the same path
    ///    as an add action.
    /// 3. Perform validation on each protocol and metadata action in the commit.
    ///
    /// For more details, see the documentation for [`LogReplayScanner`].
    fn try_new(
        table_configuration: &mut TableConfiguration,
        commit_file: ParsedLogPath,
        action_batches: impl KernelResultIterator<Box<dyn EngineData>>,
        table_schema: &SchemaRef,
        range: RangeInclusive<Version>,
        mode: CdfMode,
    ) -> Result<Self> {
        let mut in_commit_timestamp_opt = None;
        let mut remove_dvs = HashMap::default();
        let mut add_paths = HashSet::default();
        let mut has_cdc_action = false;

        for (batch_index, actions) in action_batches.enumerate() {
            let actions = actions?;
            if batch_index == 0 {
                let mut visitor = InCommitTimestampVisitor::default();
                visitor.visit_rows_of(actions.as_ref())?;
                in_commit_timestamp_opt = visitor.in_commit_timestamp;
            }
            let mut visitor = PreparePhaseVisitor {
                add_paths: &mut add_paths,
                remove_dvs: &mut remove_dvs,
                has_cdc_action: &mut has_cdc_action,
                mode,
            };
            visitor.visit_rows_of(actions.as_ref())?;

            let metadata_opt = Metadata::try_new_from_data(actions.as_ref())?;
            let has_metadata_update = metadata_opt.is_some();
            let protocol_opt = Protocol::try_new_from_data(actions.as_ref())?;
            let has_protocol_update = protocol_opt.is_some();

            if let Some(ref metadata) = metadata_opt {
                let schema = metadata.parse_schema()?;
                // Compatibility is evaluated against the end version's logical schema.
                require!(
                    mode.schemas_compatible(&schema, table_schema.as_ref()),
                    Error::Delta(DeltaError::change_data_feed_incompatible_schema_change(
                        *range.start(),
                        *range.end(),
                        table_schema,
                        *range.end(),
                        commit_file.version,
                        Some(Box::new(
                            KernelError::change_data_feed_incompatible_schema_at_version(
                                table_schema,
                                &schema,
                                commit_file.version,
                            )
                        )),
                    ))
                );
            }

            let was_row_tracking_enabled =
                table_configuration.is_feature_enabled(&TableFeature::RowTracking);

            // Update table configuration with any new Protocol or Metadata from this commit
            if has_metadata_update || has_protocol_update {
                *table_configuration = TableConfiguration::try_new_from(
                    table_configuration,
                    metadata_opt,
                    protocol_opt,
                    commit_file.version,
                )?;

                let writer_features_str = table_configuration
                    .protocol()
                    .writer_features()
                    .map_or_else(|| "[]".to_string(), format_features);

                info!(
                    version = commit_file.version,
                    id = table_configuration.metadata().id(),
                    // Writer features are always a superset of reader features, so we log writer features to trace the full set of table features.
                    writerFeatures = %writer_features_str,
                    minReaderVersion = table_configuration.protocol().min_reader_version(),
                    minWriterVersion = table_configuration.protocol().min_writer_version(),
                    schemaString = %table_configuration.metadata().schema_string(),
                    configuration = ?table_configuration.metadata().configuration(),
                    "Table configuration updated during CDF query"
                );
            }

            if has_metadata_update {
                require!(
                    table_configuration.is_feature_enabled(&mode.required_feature()),
                    if mode == CdfMode::RowTracking && was_row_tracking_enabled {
                        Error::Delta(DeltaError::row_tracking_disabled_in_range(
                            commit_file.version,
                            Some(Box::new(KernelError::row_tracking_change_feed_unsupported(
                                commit_file.version,
                            ))),
                        ))
                    } else {
                        Error::Kernel(mode.feature_disabled_error(commit_file.version))
                    }
                );
            }

            if has_protocol_update {
                table_configuration
                    .ensure_operation_supported(Operation::Cdf)
                    .map_err(|e| match e {
                        Error::Kernel(e) => {
                            mode.protocol_support_error(e, commit_file.version).into()
                        }
                        other => other,
                    })?;
            }
        }
        // We resolve the remove deletion vector map after visiting the entire commit.
        if has_cdc_action {
            remove_dvs.clear();
        } else {
            // The only (path, deletion_vector) pairs we must track are ones whose path is the
            // same as an `add` action.
            remove_dvs.retain(|rm_path, _| add_paths.contains(rm_path));
        }

        // If ICT is enabled, then set the timestamp to be the ICT; otherwise, default to the
        // last_modified timestamp value
        let timestamp = if table_configuration.is_feature_enabled(&TableFeature::InCommitTimestamp)
        {
            let Some(in_commit_timestamp) = in_commit_timestamp_opt else {
                return Err(Error::Kernel(KernelError::generic(format!(
                    "In-commit timestamp is enabled but not found in commit at version {}",
                    commit_file.version
                ))));
            };
            in_commit_timestamp
        } else {
            commit_file.location.last_modified
        };

        info!(
            version = commit_file.version,
            id = table_configuration.metadata().id(),
            remove_dvs_size = remove_dvs.len(),
            has_cdc_action = has_cdc_action,
            file_path = %commit_file.location.as_url(),
            timestamp = timestamp,
            "Phase 1 of CDF query processing completed"
        );

        Ok(LogReplayScanner {
            timestamp,
            commit_file,
            has_cdc_action,
            remove_dvs,
        })
    }
    /// Creates the evaluator and shared state for scanning this commit's second-pass batches.
    fn into_scan_processor(
        self,
        engine: &dyn Engine,
        input_schema: SchemaRef,
    ) -> KernelResult<CommitScanProcessor> {
        let Self {
            has_cdc_action,
            remove_dvs,
            commit_file,
            timestamp,
        } = self;
        let remove_dvs = Arc::new(remove_dvs);

        let commit_version = commit_file
            .version
            .try_into()
            .map_err(|_| KernelError::generic("Failed to convert commit version to i64"))?;
        let evaluator = engine.evaluation_handler().new_expression_evaluator(
            input_schema,
            Arc::new(cdf_scan_row_expression(timestamp, commit_version)),
            cdf_scan_row_schema().into(),
        )?;

        Ok(CommitScanProcessor {
            has_cdc_action,
            remove_dvs,
            evaluator,
        })
    }
}

/// Selects and transforms action batches using prepared commit state.
struct CommitScanProcessor {
    has_cdc_action: bool,
    remove_dvs: Arc<HashMap<String, DvInfo>>,
    evaluator: Arc<dyn ExpressionEvaluator>,
}

impl CommitScanProcessor {
    fn schema() -> SchemaRef {
        schema_ref! {
            (&CDC_FIELD),
            (&ADD_FIELD),
            (&REMOVE_FIELD),
        }
    }

    fn scan_batch(
        &self,
        batch: &dyn EngineData,
        filter: Option<&DataSkippingFilter>,
    ) -> KernelResult<TableChangesScanMetadata> {
        let selection_vector = match filter {
            Some(filter) => filter.apply(batch)?,
            None => vec![true; batch.len()],
        };
        let mut visitor = FileActionSelectionVisitor::new(
            &self.remove_dvs,
            selection_vector,
            self.has_cdc_action,
        );
        visitor.visit_rows_of(batch)?;
        let scan_metadata = self.evaluator.evaluate(batch)?;
        Ok(TableChangesScanMetadata {
            scan_metadata,
            selection_vector: visitor.selection_vector,
            remove_dvs: self.remove_dvs.clone(),
        })
    }
}

// This is a visitor used in the prepare phase of [`LogReplayScanner`]. See
// [`LogReplayScanner::try_new`] for details usage.
struct PreparePhaseVisitor<'a> {
    has_cdc_action: &'a mut bool,
    add_paths: &'a mut HashSet<String>,
    remove_dvs: &'a mut HashMap<String, DvInfo>,
    mode: CdfMode,
}
impl PreparePhaseVisitor<'_> {
    fn schema() -> SchemaRef {
        schema_ref! {
            (&ADD_FIELD),
            (&REMOVE_FIELD),
            (&CDC_FIELD),
            (&METADATA_FIELD),
            (&PROTOCOL_FIELD),
            nullable COMMIT_INFO_NAME: {
                nullable "inCommitTimestamp": LONG,
            },
        }
    }
}

impl RowVisitor for PreparePhaseVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        // NOTE: The order of the names and types is based on [`PreparePhaseVisitor::schema`]
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            const STRING: DataType = DataType::STRING;
            const INTEGER: DataType = DataType::INTEGER;
            const LONG: DataType = DataType::LONG;
            const BOOLEAN: DataType = DataType::BOOLEAN;
            let types_and_names = vec![
                (STRING, column_name!("add.path")),
                (BOOLEAN, column_name!("add.dataChange")),
                (STRING, column_name!("remove.path")),
                (BOOLEAN, column_name!("remove.dataChange")),
                (STRING, column_name!("remove.deletionVector.storageType")),
                (STRING, column_name!("remove.deletionVector.pathOrInlineDv")),
                (INTEGER, column_name!("remove.deletionVector.offset")),
                (INTEGER, column_name!("remove.deletionVector.sizeInBytes")),
                (LONG, column_name!("remove.deletionVector.cardinality")),
                (STRING, column_name!("cdc.path")),
                (LONG, column_name!("commitInfo.inCommitTimestamp")),
            ];
            let (types, names) = types_and_names.into_iter().unzip();
            (names, types).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'b>(&mut self, row_count: usize, getters: &[&'b dyn GetData<'b>]) -> KernelResult<()> {
        require!(
            getters.len() == 11,
            KernelError::InternalError(format!(
                "Wrong number of PreparePhaseVisitor getters: {}",
                getters.len()
            ))
        );
        for i in 0..row_count {
            if let Some(path) = getters[0].get_str(i, "add.path")? {
                // If no data was changed, we must ignore that action
                if !*self.has_cdc_action && getters[1].get(i, "add.dataChange")? {
                    self.add_paths.insert(path.to_string());
                }
            } else if let Some(path) = getters[2].get_str(i, "remove.path")? {
                // If no data was changed, we must ignore that action
                if !*self.has_cdc_action && getters[3].get(i, "remove.dataChange")? {
                    let deletion_vector = visit_deletion_vector_at(i, &getters[4..=8])?;
                    self.remove_dvs
                        .insert(path.to_string(), DvInfo { deletion_vector });
                }
            } else if getters[9].get_str(i, "cdc.path")?.is_some()
                && self.mode.uses_change_data_files()
            {
                *self.has_cdc_action = true;
            }
        }
        Ok(())
    }
}

// This visitor generates selection vectors based on the rules specified in [`LogReplayScanner`].
// See [`CommitScanProcessor::scan_batch`] for usage.
struct FileActionSelectionVisitor<'a> {
    selection_vector: Vec<bool>,
    has_cdc_action: bool,
    remove_dvs: &'a HashMap<String, DvInfo>,
}

impl<'a> FileActionSelectionVisitor<'a> {
    fn new(
        remove_dvs: &'a HashMap<String, DvInfo>,
        selection_vector: Vec<bool>,
        has_cdc_action: bool,
    ) -> Self {
        FileActionSelectionVisitor {
            selection_vector,
            has_cdc_action,
            remove_dvs,
        }
    }
}

impl RowVisitor for FileActionSelectionVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            const STRING: DataType = DataType::STRING;
            const BOOLEAN: DataType = DataType::BOOLEAN;
            let types_and_names = vec![
                (STRING, column_name!("cdc.path")),
                (STRING, column_name!("add.path")),
                (BOOLEAN, column_name!("add.dataChange")),
                (STRING, column_name!("remove.path")),
                (BOOLEAN, column_name!("remove.dataChange")),
            ];
            let (types, names) = types_and_names.into_iter().unzip();
            (names, types).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'b>(&mut self, row_count: usize, getters: &[&'b dyn GetData<'b>]) -> KernelResult<()> {
        require!(
            getters.len() == 5,
            KernelError::InternalError(format!(
                "Wrong number of FileActionSelectionVisitor getters: {}",
                getters.len()
            ))
        );

        for i in 0..row_count {
            if !self.selection_vector[i] {
                continue;
            }

            if self.has_cdc_action {
                self.selection_vector[i] = getters[0].get_str(i, "cdc.path")?.is_some()
            } else if getters[1].get_str(i, "add.path")?.is_some() {
                self.selection_vector[i] = getters[2].get(i, "add.dataChange")?;
            } else if let Some(path) = getters[3].get_str(i, "remove.path")? {
                let data_change: bool = getters[4].get(i, "remove.dataChange")?;
                self.selection_vector[i] = data_change && !self.remove_dvs.contains_key(path)
            } else {
                self.selection_vector[i] = false
            }
        }
        Ok(())
    }
}
