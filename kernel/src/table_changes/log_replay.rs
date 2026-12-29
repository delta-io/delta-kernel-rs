//! Defines [`LogReplayScanner`] used by [`TableChangesScan`] to process commit files and extract
//! the metadata needed to generate the Change Data Feed.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::slice;
use std::sync::{Arc, LazyLock};

use itertools::Itertools;
use tracing::info;

use crate::actions::visitors::{
    InCommitTimestampVisitor, visit_deletion_vector_at, visit_deletion_vector_at_with_admission,
};
use crate::actions::{
    ADD_FIELD, CDC_FIELD, COMMIT_INFO_NAME, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol,
    REMOVE_FIELD,
};
use crate::cancellation::{CancellationTokenRef, check_cancelled};
use crate::engine_data::{GetData, TypedGetData};
use crate::expressions::{ColumnName, MapToStructOptions, column_name};
use crate::path::{AsUrl, ParsedLogPath};
use crate::scan::data_skipping::DataSkippingFilter;
use crate::scan::state::DvInfo;
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, schema_ref};
use crate::table_changes::CdfMode;
use crate::table_changes::replay_memory::{ReplayReservation, TableChangesReplayMemory};
use crate::table_changes::scan_file::{cdf_scan_row_expression, cdf_scan_row_schema};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{Operation, TableFeature, format_features};
use crate::utils::require;
use crate::{
    DeltaError, Engine, EngineData, Error, KernelError, KernelResult, KernelResultIterator,
    PredicateRef, Result, ResultIterator, RowVisitor, Version,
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
    remove_dvs: Arc<RemoveDvs>,
    _selection_reservation: ReplayReservation,
}

impl TableChangesScanMetadata {
    /// The remove actions paired with adds in this commit.
    pub(super) fn remove_dvs(&self) -> &HashMap<String, DvInfo> {
        &self.remove_dvs.paths
    }
}

#[derive(Default)]
struct RemoveDvs {
    paths: HashMap<String, DvInfo>,
    reservation: ReplayReservation,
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
    table_changes_action_iter_with_options(
        engine,
        start_table_configuration,
        commit_files,
        table_schema,
        physical_predicate,
        range,
        mode.into(),
    )
}

pub(super) struct ReplayOptions {
    pub(super) mode: CdfMode,
    pub(super) validate_table_id: bool,
    pub(super) memory: Option<Arc<dyn TableChangesReplayMemory>>,
    pub(super) cancellation_token: Option<CancellationTokenRef>,
}

impl From<CdfMode> for ReplayOptions {
    fn from(mode: CdfMode) -> Self {
        Self {
            mode,
            validate_table_id: false,
            memory: None,
            cancellation_token: None,
        }
    }
}

pub(super) fn table_changes_action_iter_with_options<I>(
    engine: Arc<dyn Engine>,
    start_table_configuration: &TableConfiguration,
    commit_files: I,
    table_schema: SchemaRef,
    physical_predicate: Option<(PredicateRef, SchemaRef)>,
    range: RangeInclusive<Version>,
    options: ReplayOptions,
) -> Result<impl ResultIterator<TableChangesScanMetadata> + use<I>>
where
    I: IntoIterator,
    I::Item: Borrow<ParsedLogPath>,
    I::IntoIter: Send,
{
    // Skip against the raw `{ add, remove, ... }` action batch: table_changes must resolve
    // deletion vector pairs before filtering, so unlike the scan path it operates on raw
    // batches with stats parsed from `add.stats` JSON.
    let filter = physical_predicate
        .and_then(|(predicate, _ref_schema)| {
            DataSkippingFilter::for_raw_action_batch(
                engine.as_ref(),
                predicate,
                start_table_configuration,
                FileActionSelectionVisitor::schema(),
                MapToStructOptions::default(),
            )
        })
        .map(Arc::new);

    let mut current_configuration = start_table_configuration.clone();
    let result = commit_files
        .into_iter()
        .map(move |commit_file| -> Result<_> {
            let version = commit_file.borrow().version;
            let scanner = LogReplayScanner::try_new(
                engine.as_ref(),
                &mut current_configuration,
                commit_file.borrow(),
                &table_schema,
                range.clone(),
                &options,
            )
            .map_err(|error| match error {
                Error::Delta(error) => {
                    Error::Delta(error.with_context(format!("commit v={version}")))
                }
                other => other,
            })?;
            Ok(scanner.into_scan_batches(
                engine.clone(),
                filter.clone(),
                options.memory.clone(),
                options.cancellation_token.clone(),
            )?)
        }) //Iterator-Result-Iterator-Result
        .flatten_ok() // Iterator-Result-Result
        .map(|x| x?.map_err(Error::from)); // Iterator-Result
    Ok(result)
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
/// 2. Scan file generation phase [`LogReplayScanner::into_scan_batches`]: This iterates over every
///    action in the commit, and generates [`TableChangesScanMetadata`]. It does so by transforming
///    the actions using [`add_transform_expr`], and generating selection vectors with the following
///    rules:
///     - If a `cdc` action was found in the prepare phase, only `cdc` actions are selected
///     - Otherwise, select `add` and `remove` actions. Note that only `remove` actions that do not
///       share a path with an `add` action are selected.
///
/// Note: As a consequence of the two phases, LogReplayScanner will iterate over each action in the
/// commit twice. It also may use an unbounded amount of memory, proportional to the number of
/// `add` + `remove` actions in the _single_ commit.
struct LogReplayScanner<'a> {
    // True if a `cdc` action was found after running [`LogReplayScanner::try_new`]
    has_cdc_action: bool,
    // A map from path to the deletion vector from the remove action. It is guaranteed that there
    // is an add action with the same path in this commit
    remove_dvs: RemoveDvs,
    // The commit file that this replay scanner will operate on.
    commit_file: &'a ParsedLogPath,
    // The in-commit timestamp when enabled, or the commit file modification time otherwise.
    timestamp: i64,
}

impl<'a> LogReplayScanner<'a> {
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
        engine: &dyn Engine,
        table_configuration: &mut TableConfiguration,
        commit_file: &'a ParsedLogPath,
        table_schema: &SchemaRef,
        range: RangeInclusive<Version>,
        options: &ReplayOptions,
    ) -> Result<Self> {
        let mode = options.mode;
        let token = options.cancellation_token.as_ref();
        check_cancelled(token)?;
        let visitor_schema = PreparePhaseVisitor::schema();

        // Note: We do not perform data skipping yet because we need to visit all add and
        // remove actions for deletion vector resolution to be correct.
        //
        // Consider a scenario with a pair of add/remove actions with the same path. The add
        // action has file statistics, while the remove action does not (stats is optional for
        // remove). In this scenario we might skip the add action, while the remove action remains.
        // As a result, we would read the file path for the remove action, which is unnecessary
        // because all of the rows will be filtered by the predicate. Instead, we wait until
        // deletion vectors are resolved so that we can skip both actions in the pair.
        let mut action_iter = engine
            .json_handler()
            .read_json_files(
                slice::from_ref(&commit_file.location),
                visitor_schema,
                None, // not safe to apply data skipping yet
            )?
            .peekable();

        let mut in_commit_timestamp_opt = None;
        if let Some(Ok(actions)) = action_iter.peek() {
            let mut visitor = InCommitTimestampVisitor::default();
            visitor.visit_rows_of(actions.as_ref())?;
            in_commit_timestamp_opt = visitor.in_commit_timestamp;
        }

        let mut remove_dvs = RemoveDvs {
            reservation: ReplayReservation::new(options.memory.as_ref()),
            ..Default::default()
        };
        let mut add_reservation = ReplayReservation::new(options.memory.as_ref());
        let mut add_paths = HashSet::default();
        let mut has_cdc_action = false;

        for actions in action_iter {
            let actions = actions?;

            let mut visitor = PreparePhaseVisitor {
                add_paths: &mut add_paths,
                remove_dvs: &mut remove_dvs,
                add_reservation: &mut add_reservation,
                has_cdc_action: &mut has_cdc_action,
                mode,
                table_identity: options
                    .validate_table_id
                    .then(|| (table_configuration.metadata().id(), commit_file.version)),
                token,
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
        let mut released = 0_usize;
        remove_dvs.paths.retain(|path, dv| {
            let keep = !has_cdc_action && add_paths.contains(path);
            if !keep && remove_dvs.reservation.is_enabled() {
                released = released
                    .saturating_add(path.capacity())
                    .saturating_add(dv_heap_bytes(dv));
            }
            keep
        });
        remove_dvs.reservation.shrink(released)?;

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
            remove_dvs_size = remove_dvs.paths.len(),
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
    /// Generates an iterator of [`TableChangesScanMetadata`] by iterating over each action of the
    /// commit, generating a selection vector, and transforming the engine data. This performs
    /// phase 2 of [`LogReplayScanner`].
    fn into_scan_batches(
        self,
        engine: Arc<dyn Engine>,
        filter: Option<Arc<DataSkippingFilter>>,
        memory: Option<Arc<dyn TableChangesReplayMemory>>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<impl KernelResultIterator<TableChangesScanMetadata> + use<>> {
        let Self {
            has_cdc_action,
            remove_dvs,
            commit_file,
            // TODO: Add the timestamp as a column with an expression
            timestamp,
        } = self;
        let remove_dvs = Arc::new(remove_dvs);

        let schema = FileActionSelectionVisitor::schema();
        let action_iter = engine.json_handler().read_json_files(
            slice::from_ref(&commit_file.location),
            schema.clone(),
            None,
        )?;
        let commit_version = commit_file
            .version
            .try_into()
            .map_err(|_| KernelError::generic("Failed to convert commit version to i64"))?;
        let evaluator = engine.evaluation_handler().new_expression_evaluator(
            schema,
            Arc::new(cdf_scan_row_expression(timestamp, commit_version)),
            cdf_scan_row_schema().into(),
        )?;

        let result = action_iter.map(move |actions| -> KernelResult<_> {
            let actions = actions?;
            let token = cancellation_token.as_ref();
            check_cancelled(token)?;
            let mut selection_reservation = ReplayReservation::new(memory.as_ref());
            selection_reservation.grow(actions.len().saturating_mul(size_of::<bool>()))?;

            // Apply data skipping to get back a selection vector for actions that passed skipping.
            // We start our selection vector based on what was filtered. We will add to this vector
            // below if a file has been removed. Note: None implies all files passed data skipping.
            let selection_vector = match &filter {
                Some(filter) => filter.apply(actions.as_ref())?,
                None => vec![true; actions.len()],
            };

            let mut visitor = FileActionSelectionVisitor {
                remove_dvs: &remove_dvs.paths,
                selection_vector,
                has_cdc_action,
                token,
            };
            visitor.visit_rows_of(actions.as_ref())?;
            let scan_metadata = evaluator.evaluate(actions.as_ref())?;
            Ok(TableChangesScanMetadata {
                scan_metadata,
                selection_vector: visitor.selection_vector,
                remove_dvs: remove_dvs.clone(),
                _selection_reservation: selection_reservation,
            })
        });
        Ok(result)
    }
}

// This is a visitor used in the prepare phase of [`LogReplayScanner`]. See
// [`LogReplayScanner::try_new`] for details usage.
struct PreparePhaseVisitor<'a> {
    has_cdc_action: &'a mut bool,
    add_paths: &'a mut HashSet<String>,
    remove_dvs: &'a mut RemoveDvs,
    add_reservation: &'a mut ReplayReservation,
    mode: CdfMode,
    table_identity: Option<(&'a str, crate::Version)>,
    token: Option<&'a CancellationTokenRef>,
}
impl PreparePhaseVisitor<'_> {
    fn record_add(&mut self, path: &str) -> KernelResult<()> {
        if self.add_reservation.is_enabled() {
            if self.add_paths.contains(path) {
                return Ok(());
            }
            self.add_reservation.ensure_hash_capacity::<String>(
                self.add_paths.len(),
                self.add_paths.capacity(),
                || self.add_paths.try_reserve(1),
            )?;
            self.add_reservation.grow(path.len())?;
        }
        self.add_paths.insert(path.to_owned());
        Ok(())
    }

    fn record_remove<'a>(
        &mut self,
        path: &str,
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let RemoveDvs { paths, reservation } = &mut self.remove_dvs;
        if !reservation.is_enabled() {
            let deletion_vector = visit_deletion_vector_at(row, getters)?;
            paths.insert(path.to_owned(), DvInfo { deletion_vector });
            return Ok(());
        }
        let deletion_vector =
            visit_deletion_vector_at_with_admission(row, getters, |bytes| reservation.grow(bytes))?;
        let new_dv = DvInfo { deletion_vector };
        if let Some(previous) = paths.get_mut(path) {
            let previous = std::mem::replace(previous, new_dv);
            let bytes = dv_heap_bytes(&previous);
            drop(previous);
            return reservation.shrink(bytes);
        }
        reservation.ensure_hash_capacity::<(String, DvInfo)>(
            paths.len(),
            paths.capacity(),
            || paths.try_reserve(1),
        )?;
        reservation.grow(path.len())?;
        paths.insert(path.to_owned(), new_dv);
        Ok(())
    }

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
                (STRING, column_name!("metaData.id")),
            ];
            let (types, names) = types_and_names.into_iter().unzip();
            (names, types).into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'b>(&mut self, row_count: usize, getters: &[&'b dyn GetData<'b>]) -> KernelResult<()> {
        require!(
            getters.len() == 12,
            KernelError::InternalError(format!(
                "Wrong number of PreparePhaseVisitor getters: {}",
                getters.len()
            ))
        );
        for i in 0..row_count {
            check_cancelled(self.token)?;
            if let Some((expected_id, version)) = self.table_identity {
                require!(
                    getters[11]
                        .get_str(i, "metaData.id")?
                        .is_none_or(|id| id == expected_id),
                    KernelError::generic(format!(
                        "CDF metadata changed the selected table ID at version {version}"
                    ))
                );
            }
            if let Some(path) = getters[0].get_str(i, "add.path")? {
                // If no data was changed, we must ignore that action
                if !*self.has_cdc_action && getters[1].get(i, "add.dataChange")? {
                    self.record_add(path)?;
                }
            } else if let Some(path) = getters[2].get_str(i, "remove.path")? {
                // If no data was changed, we must ignore that action
                if !*self.has_cdc_action && getters[3].get(i, "remove.dataChange")? {
                    self.record_remove(path, i, &getters[4..=8])?;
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

pub(super) fn dv_heap_bytes(dv: &DvInfo) -> usize {
    dv.deletion_vector
        .as_ref()
        .map_or(0, |dv| dv.path_or_inline_dv.capacity())
}

// This visitor generates selection vectors based on the rules specified in [`LogReplayScanner`].
// See [`LogReplayScanner::into_scan_batches`] for usage.
struct FileActionSelectionVisitor<'a> {
    selection_vector: Vec<bool>,
    has_cdc_action: bool,
    remove_dvs: &'a HashMap<String, DvInfo>,
    token: Option<&'a CancellationTokenRef>,
}

impl FileActionSelectionVisitor<'_> {
    fn schema() -> SchemaRef {
        schema_ref! {
            (&CDC_FIELD),
            (&ADD_FIELD),
            (&REMOVE_FIELD),
        }
    }
}

impl RowVisitor for FileActionSelectionVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        // Note: The order of the names and types is based on [`FileActionSelectionVisitor::schema`]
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
            check_cancelled(self.token)?;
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
