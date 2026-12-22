//! Reads a table's change data feed between two versions.
//!
//! [`TableChanges::try_new`] reads change data recorded by writers and produces data through a
//! [`TableChangesScanBuilder`]. When the `internal-api` feature is enabled,
//! [`TableChanges::try_new_row_tracking_cdf_listing`] instead lists the files and row-tracking
//! metadata that a connector needs to reconstruct changes while reading the data files itself.
//!
//! # Example
//! ```rust
//! # use std::sync::Arc;
//! # use test_utils::delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
//! # use delta_kernel::expressions::{col, lit};
//! # use delta_kernel::{Predicate, Snapshot, SnapshotRef, Engine};
//! # use delta_kernel::table_changes::TableChanges;
//! let path = "./tests/data/table-with-cdf";
//! # let url = delta_kernel::try_parse_uri(path)?;
//! # use test_utils::delta_kernel_default_engine::storage::store_from_url;
//! # let engine = std::sync::Arc::new(DefaultEngineBuilder::new(store_from_url(&url)?).build());
//! // Get the table changes (change data feed) between version 0 and 1
//! let table_changes = TableChanges::try_new(path, engine.as_ref(), 0, Some(1))?;
//!
//! // Optionally specify a schema and predicate to apply to the table changes scan
//! let schema = table_changes
//!     .schema()
//!     .project(&["id", "_commit_version"])?;
//! let predicate = Arc::new(Predicate::gt(col!("id"), lit(10)));
//!
//! // Construct the table changes scan
//! let table_changes_scan = table_changes
//!     .into_scan_builder()
//!     .with_schema(schema)
//!     .with_predicate(predicate.clone())
//!     .build()?;
//!
//! // Execute the table changes scan to get a fallible iterator of `Box<dyn EngineData>`s
//! let table_change_batches = table_changes_scan.execute(engine.clone())?;
//! # Ok::<(), delta_kernel::Error>(())
//! ```
use std::sync::{Arc, LazyLock};

use delta_kernel_derive::internal_api;
use log_replay::table_changes_action_iter;
use scan::TableChangesScanBuilder;
use scan_file::scan_metadata_to_scan_file;
use url::Url;

use crate::log_segment::LogSegment;
use crate::path::AsUrl;
use crate::schema::compare::SchemaComparison as _;
use crate::schema::{DataType, Schema, SchemaRef, StructField, StructType, try_schema};
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::table_configuration::TableConfiguration;
use crate::table_features::{ColumnMappingMode, Operation, TableFeature};
use crate::table_properties::{
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, MATERIALIZED_ROW_ID_COLUMN_NAME,
};
use crate::utils::{require, try_parse_uri};
use crate::{Engine, Error, KernelError, KernelResult, KernelResultIterator, Result, Version};

mod log_replay;
mod net_changes;
mod physical_to_logical;
mod resolve_dvs;
pub mod scan;
mod scan_file;
#[cfg(test)]
mod test_utils;

#[cfg_attr(not(feature = "internal-api"), allow(unused_imports))]
#[internal_api]
pub(crate) use scan_file::{TableChangesFileAction, TableChangesScanFile};

/// Selects the history represented by [`TableChanges::scan_file_listing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
#[internal_api]
pub(crate) enum TableChangesListingMode {
    /// Preserves each commit's file actions.
    ///
    /// An `add` and `remove` for the same path in one commit are grouped. Actions for the same
    /// path in different commits remain separate and require reconciliation by stable row ID.
    AllChanges,
    /// Reduces each path to its net effect between the start and end of the range.
    ///
    /// The remove side represents the earliest pre-image and the add side represents the latest
    /// post-image. Intermediate actions are omitted, but each surviving action still requires
    /// row-level reconciliation. Computing net changes buffers the full range.
    NetChanges,
}

/// Identifies the table feature that must remain enabled across the change-feed range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CdfMode {
    /// Uses change data recorded by writers.
    ///
    /// This mode requires `delta.enableChangeDataFeed`. It reads `_change_data` files when a
    /// commit contains them and otherwise derives changes from `add` and `remove` actions. The
    /// data-reading [`scan`] and `execute` paths use these semantics.
    ChangeDataFeed,
    /// Uses row lineage to reconstruct changes while reading data files.
    ///
    /// This mode requires `delta.enableRowTracking`. It ignores `_change_data` files and returns
    /// metadata from `add` and `remove` actions for [`TableChanges::scan_file_listing`].
    RowTracking,
}

impl CdfMode {
    /// The table feature that must be enabled across the entire change-feed range for this mode.
    pub(crate) fn required_feature(self) -> TableFeature {
        match self {
            CdfMode::ChangeDataFeed => TableFeature::ChangeDataFeed,
            CdfMode::RowTracking => TableFeature::RowTracking,
        }
    }

    /// Returns the mode-specific error when [`CdfMode::required_feature`] is disabled at `version`.
    pub(crate) fn feature_disabled_error(self, version: Version) -> KernelError {
        match self {
            CdfMode::ChangeDataFeed => KernelError::change_data_feed_unsupported(version),
            CdfMode::RowTracking => KernelError::row_tracking_change_feed_unsupported(version),
        }
    }

    /// Whether data written with `candidate` can be read using the change feed's `read_schema`.
    ///
    /// [`CdfMode::ChangeDataFeed`] requires exact equality. Row-tracking CDF accepts additive
    /// nullable fields and wider nullability, but not datatype changes. Both modes require exact
    /// UDT equality, including annotations.
    pub(crate) fn schemas_compatible(
        self,
        candidate: &StructType,
        read_schema: &StructType,
    ) -> bool {
        match self {
            CdfMode::ChangeDataFeed => candidate == read_schema,
            CdfMode::RowTracking => candidate
                .can_read_as_without_type_widening(read_schema)
                .is_ok(),
        }
    }

    /// Whether `AddCDCFile` actions supersede `add` and `remove` actions.
    pub(crate) fn uses_change_data_files(self) -> bool {
        self == CdfMode::ChangeDataFeed
    }

    /// Returns the mode-specific error for incompatible range-boundary schemas.
    fn boundary_schema_error(
        self,
        start: &StructType,
        end: &StructType,
        start_version: Version,
    ) -> KernelError {
        match self {
            CdfMode::ChangeDataFeed => KernelError::generic(format!(
                "Failed to build TableChanges: Start and end version schemas are different. Found start version schema {start:?} and end version schema {end:?}",
            )),
            CdfMode::RowTracking => KernelError::change_data_feed_incompatible_schema_at_version(
                end,
                start,
                start_version,
            ),
        }
    }

    /// Maps a reader-support failure on a protocol update to the mode-specific error.
    pub(crate) fn protocol_support_error(
        self,
        underlying: KernelError,
        version: Version,
    ) -> KernelError {
        match self {
            CdfMode::ChangeDataFeed => KernelError::change_data_feed_unsupported(version),
            CdfMode::RowTracking => underlying,
        }
    }
}

pub(crate) const CHANGE_TYPE_COL_NAME: &str = "_change_type";
pub(crate) const COMMIT_VERSION_COL_NAME: &str = "_commit_version";
pub(crate) const COMMIT_TIMESTAMP_COL_NAME: &str = "_commit_timestamp";
static ADD_CHANGE_TYPE: &str = "insert";
static REMOVE_CHANGE_TYPE: &str = "delete";
static CDF_FIELDS: LazyLock<[StructField; 3]> = LazyLock::new(|| {
    [
        StructField::not_null(CHANGE_TYPE_COL_NAME, DataType::STRING),
        StructField::not_null(COMMIT_VERSION_COL_NAME, DataType::LONG),
        StructField::not_null(COMMIT_TIMESTAMP_COL_NAME, DataType::TIMESTAMP),
    ]
});

/// Represents a call to read the Change Data Feed (CDF) between two versions of a table. The schema
/// of `TableChanges` will be the schema of the table at the end version with three additional
/// columns:
/// - `_change_type`: String representing the type of change that for that commit. This may be one
///   of `delete`, `insert`, `update_preimage`, or `update_postimage`.
/// - `_commit_version`: Long representing the commit the change occurred in.
/// - `_commit_timestamp`: Time at which the commit occurred. The timestamp is retrieved from the
///   file modification time of the log file. No timezone is associated with the timestamp.
///
///   Currently, in-commit timestamps (ICT) is not supported. In the future when ICT is enabled, the
///   timestamp will be retrieved from the `inCommitTimestamp` field of the CommitInfo` action.
///   See issue [#559](https://github.com/delta-io/delta-kernel-rs/issues/559)
///   For details on In-Commit Timestamps, see the [Protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#in-commit-timestamps).
///
///
/// The following properties must hold for the entire CDF range:
/// - Reading must be supported for every commit in the range: every enabled reader feature must be
///   supported by the kernel. The supported read features will be expanded in the future to cover
///   more delta table features.
/// - [`TableChanges::try_new`] requires Change Data Feed to remain enabled and requires exact
///   schema equality.
/// - [`TableChanges::try_new_row_tracking_cdf_listing`] requires row tracking to remain enabled. It
///   allows additive nullable columns and relaxed nullability, but rejects datatype changes.
/// - The column mapping mode and ordered logical and physical partition columns must match the
///   end-version read layout.
///
/// Construction validates the range boundaries. Intermediate metadata and protocol updates are
/// validated when the transaction log is replayed by the scan or listing operation. This
/// includes retention intervals: malformed properties in an intermediate version fail replay
/// even when both endpoint snapshots can be opened.
///
///  # Examples
///  Get `TableChanges` for versions 0 to 1 (inclusive)
///  ```rust
///  # use test_utils::delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
///  # use delta_kernel::SnapshotRef;
///  # use delta_kernel::table_changes::TableChanges;
///  let path = "./tests/data/table-with-cdf";
///  # let url = delta_kernel::try_parse_uri(path)?;
///  # let engine = DefaultEngineBuilder::new(store_from_url(&url)?).build();
///  let table_changes = TableChanges::try_new(path, &engine, 0, Some(1))?;
///  # Ok::<(), delta_kernel::Error>(())
///  ````
/// For more details, see the following sections of the protocol:
/// - [Add CDC File](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-cdc-file)
/// - [Change Data Files](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#change-data-files).
#[derive(Debug)]
pub struct TableChanges {
    pub(crate) log_segment: LogSegment,
    table_root: Url,
    end_snapshot: SnapshotRef,
    start_version: Version,
    schema: Schema,
    start_table_config: TableConfiguration,
    read_configuration: TableChangesReadConfiguration,
    // Both feed types share range loading and log replay. The mode is fixed at construction, and
    // each consumer method verifies that it supports that mode before doing work.
    mode: CdfMode,
}

impl TableChanges {
    /// Creates a new [`TableChanges`] instance for the given version range. This function checks
    /// these properties:
    /// - The change data feed table feature must be enabled in both the start and end versions.
    /// - Every enabled reader feature must be supported by the kernel.
    /// - The schemas at the start and end versions must be exactly equal.
    /// - The column mapping mode and ordered logical and physical partition columns at the range
    ///   boundaries must match.
    ///
    /// Construction does not check that change data feed stays enabled or that the schema and
    /// partition layout remain compatible at intermediate versions.
    ///
    /// # Parameters
    /// - `table_root`: URL or absolute or relative local directory path containing `_delta_log`.
    ///   Local paths (including `file://` URLs) must name existing directories and are canonicalized.
    ///   Relative paths are resolved against the current working directory.
    /// - `engine`: Implementation of [`Engine`] apis.
    /// - `start_version`: The start version of the change data feed
    /// - `end_version`: The end version (inclusive) of the change data feed. If this is none, this
    ///   defaults to the newest table version.
    ///
    /// # Errors
    ///
    /// Returns an error if the range cannot be loaded, a boundary does not support CDF, or the
    /// schemas or partition layouts needed to read the range are incompatible. Errors from
    /// intermediate versions are returned while the scan result iterator replays the log.
    pub fn try_new(
        table_root: impl AsRef<str>,
        engine: &dyn Engine,
        start_version: Version,
        end_version: Option<Version>,
    ) -> Result<Self> {
        let table_root = try_parse_uri(table_root)?;
        Self::try_new_internal(
            table_root,
            engine,
            start_version,
            end_version,
            CdfMode::ChangeDataFeed,
        )
    }

    /// Creates a listing-only change feed from row-tracking metadata.
    ///
    /// This path requires `delta.enableRowTracking` and ignores `_change_data` files.
    /// [`TableChanges::scan_file_listing`] returns the `add` and `remove` actions whose data must
    /// be reconciled by row ID.
    ///
    /// Construction validates the range boundaries. [`TableChanges::scan_file_listing`] validates
    /// intermediate metadata and protocol updates while replaying the range. Every enabled reader
    /// feature must be supported by Kernel, and each schema must be readable using the end-version
    /// logical schema without datatype widening. The column mapping mode and ordered logical and
    /// physical partition columns must match the end-version layout.
    ///
    /// # Parameters
    ///
    /// - `table_root`: URL of the table root containing `_delta_log`.
    /// - `engine`: Engine used to read the transaction log.
    /// - `start_version`: First version in the change feed.
    /// - `end_version`: The end version (inclusive) of the change data feed. If this is none, this
    ///   defaults to the newest table version.
    ///
    /// # Errors
    ///
    /// Returns an error if the range cannot be loaded or a boundary has unavailable row tracking,
    /// unsupported reader features, an incompatible schema, or a partition layout that changes.
    /// Errors from intermediate versions are returned by [`TableChanges::scan_file_listing`].
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn try_new_row_tracking_cdf_listing(
        table_root: Url,
        engine: &dyn Engine,
        start_version: Version,
        end_version: Option<Version>,
    ) -> Result<Self> {
        Self::try_new_internal(
            table_root,
            engine,
            start_version,
            end_version,
            CdfMode::RowTracking,
        )
    }

    fn try_new_internal(
        table_root: Url,
        engine: &dyn Engine,
        start_version: Version,
        end_version: Option<Version>,
        mode: CdfMode,
    ) -> Result<Self> {
        let log_root = table_root.join("_delta_log/").map_err(KernelError::from)?;
        let log_segment = LogSegment::for_table_changes(
            engine.storage_handler().as_ref(),
            log_root,
            start_version,
            end_version,
        )?;

        let start_snapshot = Snapshot::builder_for(table_root.as_url().clone())
            .at_version(start_version)
            .build(engine)?;
        start_snapshot
            .table_configuration()
            .ensure_operation_supported(Operation::Cdf)?;

        let end_snapshot = Snapshot::builder_from(start_snapshot.clone())
            .at_version(log_segment.end_version)
            .build(engine)?;
        end_snapshot
            .table_configuration()
            .ensure_operation_supported(Operation::Cdf)?;

        // Verify the change feed is enabled at the beginning and end of the interval to fail early.
        // The `ensure_operation_supported` calls above already validate that every enabled reader
        // feature is supported by the kernel (e.g. deletion vectors and column mapping). The
        // feature that must additionally be *enabled* depends on the mode: ChangeDataFeed
        // for the cdc-file path, RowTracking for the row-tracking path.
        //
        // Note: We must still check each metadata and protocol action in the CDF range.
        let check_table_config = |snapshot: &Snapshot| -> KernelResult<()> {
            require!(
                snapshot
                    .table_configuration()
                    .is_feature_enabled(&mode.required_feature()),
                mode.feature_disabled_error(snapshot.version())
            );
            Ok(())
        };
        check_table_config(&start_snapshot)?;
        check_table_config(&end_snapshot)?;

        if mode == CdfMode::RowTracking {
            let properties = end_snapshot.table_properties();
            require!(
                properties.materialized_row_id_column_name.is_some(),
                KernelError::generic(format!(
                    "Row tracking is enabled at version {}, but metadata property {} is missing",
                    end_snapshot.version(),
                    MATERIALIZED_ROW_ID_COLUMN_NAME
                ))
                .into()
            );
            require!(
                properties
                    .materialized_row_commit_version_column_name
                    .is_some(),
                KernelError::generic(format!(
                    "Row tracking is enabled at version {}, but metadata property {} is missing",
                    end_snapshot.version(),
                    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME
                ))
                .into()
            );
        }

        // The start snapshot defines the range's initial layout, so changes made by its commit are
        // outside this boundary check.
        // TODO: Detect partition-layout changes introduced by the inclusive start commit by
        // associating file actions with the metadata layout that produced them.
        let start_schema = start_snapshot.schema();
        let read_configuration =
            TableChangesReadConfiguration::new(end_snapshot.table_configuration());
        let end_schema = read_configuration.schema();
        if !mode.schemas_compatible(start_schema.as_ref(), end_schema.as_ref()) {
            return Err(mode
                .boundary_schema_error(start_schema.as_ref(), end_schema.as_ref(), start_version)
                .into());
        }
        read_configuration.ensure_partition_columns_compatible(
            start_snapshot.table_configuration(),
            start_snapshot.version(),
        )?;

        let schema = try_schema! {
            ..(read_configuration.schema().fields()),
            ..(CDF_FIELDS.clone()),
        }?;

        Ok(TableChanges {
            table_root,
            end_snapshot,
            log_segment,
            start_version,
            schema,
            start_table_config: start_snapshot.table_configuration().clone(),
            read_configuration,
            mode,
        })
    }

    /// The start version of the `TableChanges`.
    pub fn start_version(&self) -> Version {
        self.start_version
    }
    /// The end version (inclusive) of the [`TableChanges`]. If no `end_version` was specified in
    /// [`TableChanges::try_new`], this returns the newest version as of the call to `try_new`.
    pub fn end_version(&self) -> Version {
        self.log_segment.end_version
    }
    /// The logical schema of the change data feed. For details on the shape of the schema, see
    /// [`TableChanges`].
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
    /// Path to the root of the table that is being read.
    pub fn table_root(&self) -> &Url {
        &self.table_root
    }

    /// Returns the physical Parquet column that stores materialized row IDs.
    ///
    /// # Errors
    ///
    /// Returns an error unless this value was created by
    /// [`TableChanges::try_new_row_tracking_cdf_listing`].
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn materialized_row_id_column_name(&self) -> KernelResult<&str> {
        self.row_tracking_table_properties()?
            .materialized_row_id_column_name
            .as_deref()
            .ok_or_else(|| {
                KernelError::internal_error(
                    "A row-tracking TableChanges is missing its materialized row ID column name",
                )
            })
    }

    /// Returns the physical Parquet column that stores materialized row commit versions.
    ///
    /// # Errors
    ///
    /// Returns an error unless this value was created by
    /// [`TableChanges::try_new_row_tracking_cdf_listing`].
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn materialized_row_commit_version_column_name(&self) -> KernelResult<&str> {
        self.row_tracking_table_properties()?
            .materialized_row_commit_version_column_name
            .as_deref()
            .ok_or_else(|| {
                KernelError::internal_error(
                    "A row-tracking TableChanges is missing its materialized row commit version \
                     column name",
                )
            })
    }

    fn row_tracking_table_properties(
        &self,
    ) -> KernelResult<&crate::table_properties::TableProperties> {
        require!(
            self.mode == CdfMode::RowTracking,
            KernelError::unsupported(
                "Row-tracking column names are only available for row-tracking change feeds"
            )
        );
        Ok(self.end_snapshot.table_properties())
    }

    /// Create a [`TableChangesScanBuilder`] for an `Arc<TableChanges>`.
    pub fn scan_builder(self: Arc<Self>) -> TableChangesScanBuilder {
        TableChangesScanBuilder::new(self)
    }

    /// Consume this `TableChanges` to create a [`TableChangesScanBuilder`]
    pub fn into_scan_builder(self) -> TableChangesScanBuilder {
        TableChangesScanBuilder::new(self)
    }

    /// Lists the files required to reconstruct a row-tracking change feed without reading data
    /// files.
    ///
    /// Each [`TableChangesFileAction`] contains an add side, a remove side, or both. Read each side
    /// using its own deletion vector. For every selected physical row, reconstruct the row ID as
    /// `coalesce(materialized_row_id, base_row_id + physical_row_index)`. Reconstruct the row
    /// commit version as
    /// `coalesce(materialized_row_commit_version, default_row_commit_version)`. The materialized
    /// column names are returned by [`TableChanges::materialized_row_id_column_name`] and
    /// [`TableChanges::materialized_row_commit_version_column_name`]. Assign physical row indexes
    /// before applying deletion vectors.
    ///
    /// Rows present only on the add side are inserts, rows present only on the remove side are
    /// deletes, and matching row IDs with different row commit versions are updates. Matching both
    /// the row ID and row commit version identifies a row carried forward without change.
    /// `AddCDCFile` actions are ignored.
    ///
    /// Both listing modes buffer the selected actions before returning. The iterator therefore
    /// reports preparation errors immediately and uses memory proportional to the range's action
    /// count. This method requires a [`TableChanges`] created by
    /// [`TableChanges::try_new_row_tracking_cdf_listing`].
    ///
    /// # Errors
    ///
    /// Returns an error if this value was not created by
    /// [`TableChanges::try_new_row_tracking_cdf_listing`] or if the log actions cannot be replayed
    /// into a valid listing.
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn scan_file_listing(
        self: Arc<Self>,
        engine: Arc<dyn Engine>,
        mode: TableChangesListingMode,
    ) -> Result<impl KernelResultIterator<TableChangesFileAction>> {
        if self.mode != CdfMode::RowTracking {
            return Err(Error::Kernel(KernelError::unsupported(
                "scan_file_listing is only supported for row-tracking change feeds; construct \
                 the TableChanges with TableChanges::try_new_row_tracking_cdf_listing",
            )));
        }

        let commits = self.log_segment.listed.ascending_commit_files.clone();
        let scan_metadata = table_changes_action_iter(
            engine,
            &self.start_table_config,
            &self.read_configuration,
            commits,
            None,
            self.start_table_config.version()..=self.end_snapshot.version(),
            self.mode,
        )?;
        // Any listing error surfaces here rather than mid-iteration.
        let actions = scan_metadata_to_scan_file(scan_metadata)
            .map(|scan_file| Ok(TableChangesFileAction::try_from_scan_file(scan_file?)?))
            .collect::<Result<Vec<_>>>()?;
        let actions = match mode {
            TableChangesListingMode::AllChanges => actions,
            TableChangesListingMode::NetChanges => net_changes::collapse_net_changes(actions)?,
        };
        Ok(actions.into_iter().map(Ok))
    }
}

/// End-version schema and partition layout used to validate a change-feed range.
#[derive(Debug, Clone)]
struct TableChangesReadConfiguration {
    schema: SchemaRef,
    column_mapping_mode: ColumnMappingMode,
    logical_partition_columns: Vec<String>,
    physical_partition_columns: Vec<String>,
}

impl TableChangesReadConfiguration {
    fn new(table_configuration: &TableConfiguration) -> Self {
        Self {
            schema: table_configuration.logical_schema_ref().clone(),
            column_mapping_mode: table_configuration.column_mapping_mode(),
            logical_partition_columns: table_configuration.logical_partition_columns().to_vec(),
            // TODO: Cache physical partition columns in TableConfiguration.
            physical_partition_columns: table_configuration.physical_partition_columns().collect(),
        }
    }

    #[cfg(test)]
    fn new_unmapped_unpartitioned_for_test(schema: SchemaRef) -> Self {
        Self {
            schema,
            column_mapping_mode: ColumnMappingMode::None,
            logical_partition_columns: Vec::new(),
            physical_partition_columns: Vec::new(),
        }
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Rejects partition layouts that cannot be read with this configuration.
    ///
    /// The mapping mode and ordered logical and physical partition columns must match.
    fn ensure_partition_columns_compatible(
        &self,
        table_configuration: &TableConfiguration,
        version: Version,
    ) -> KernelResult<()> {
        let candidate_mode = table_configuration.column_mapping_mode();
        // `None -> Name` can preserve name-based resolution, but reject every mode transition here
        // until compatibility is checked across the full physical schema.
        let mapping_modes_compatible = candidate_mode == self.column_mapping_mode;
        let logical_partition_columns_match = table_configuration.logical_partition_columns()
            == self.logical_partition_columns.as_slice();
        let candidate_physical_partition_columns: Vec<_> =
            table_configuration.physical_partition_columns().collect();
        let physical_partition_columns_match =
            candidate_physical_partition_columns == self.physical_partition_columns;

        if !mapping_modes_compatible
            || !logical_partition_columns_match
            || !physical_partition_columns_match
        {
            return Err(self.incompatible_partition_layout_error(
                table_configuration,
                &candidate_physical_partition_columns,
                version,
            ));
        }
        Ok(())
    }

    fn incompatible_partition_layout_error(
        &self,
        table_configuration: &TableConfiguration,
        candidate_physical_partition_columns: &[String],
        version: Version,
    ) -> KernelError {
        KernelError::ChangeDataFeedIncompatibleSchema(
            format!(
                "schema: {}; column mapping mode: {:?}; logical partition columns: {:?}; \
                 physical partition columns: {:?}",
                self.schema.as_ref(),
                self.column_mapping_mode,
                self.logical_partition_columns,
                self.physical_partition_columns,
            ),
            format!(
                "schema at version {version}: {}; column mapping mode: {:?}; logical partition \
                 columns: {:?}; physical partition columns: {:?}",
                table_configuration.logical_schema_ref().as_ref(),
                table_configuration.column_mapping_mode(),
                table_configuration.logical_partition_columns(),
                candidate_physical_partition_columns,
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use bytes::Bytes;
    use itertools::{Itertools, assert_equal};

    use super::*;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::actions::{Add, Metadata, Protocol, Remove};
    use crate::engine::DelegatingEngine;
    use crate::engine::sync::SyncEngine;
    use crate::schema::{
        ColumnMetadataKey, DataType, MetadataValue, StructField, StructType, schema_ref,
    };
    use crate::table_changes::CDF_FIELDS;
    use crate::table_changes::test_utils::{
        TEST_MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, TEST_MATERIALIZED_ROW_ID_COLUMN_NAME,
        row_tracking_properties, row_tracking_protocol, row_tracking_setup_actions,
        test_deletion_vector,
    };
    use crate::table_features::TableFeature;
    use crate::table_properties::{
        COLUMN_MAPPING_MODE, ENABLE_CHANGE_DATA_FEED, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
        MATERIALIZED_ROW_ID_COLUMN_NAME,
    };
    use crate::unit_test_utils::{
        Action, LocalMockTable, assert_result_error_with_message,
        test_schema_flat_with_column_mapping,
    };
    use crate::{Engine, Error, FileMeta, FileSlice, KernelError, StorageHandler};

    fn listing_test_schema() -> Arc<StructType> {
        schema_ref! {
            nullable "id": INTEGER,
            nullable "value": STRING,
        }
    }

    fn mapped_listing_test_schema(id: i64, physical_name: &str) -> Arc<StructType> {
        let mapped_field = |name: &str, id: i64, physical_name: &str, data_type| {
            StructField::nullable(name, data_type).with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(id),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String(physical_name.to_owned()),
                ),
            ])
        };
        Arc::new(StructType::new_unchecked([
            mapped_field("id", id, physical_name, DataType::INTEGER),
            mapped_field("value", 2, "value", DataType::STRING),
        ]))
    }

    fn listing_test_schema_for_mapping(
        column_mapping_mode: ColumnMappingMode,
        physical_name: &str,
    ) -> Arc<StructType> {
        match column_mapping_mode {
            ColumnMappingMode::None => listing_test_schema(),
            ColumnMappingMode::Id | ColumnMappingMode::Name => {
                mapped_listing_test_schema(1, physical_name)
            }
        }
    }

    fn metadata_with_partition_columns(
        mode: CdfMode,
        schema: Arc<StructType>,
        partition_columns: &[&str],
        column_mapping_mode: ColumnMappingMode,
    ) -> Metadata {
        metadata_with_partition_columns_and_mapping_mode(
            mode,
            schema,
            partition_columns,
            match column_mapping_mode {
                ColumnMappingMode::None => None,
                ColumnMappingMode::Id => Some("id"),
                ColumnMappingMode::Name => Some("name"),
            },
        )
    }

    fn metadata_with_partition_columns_and_mapping_mode(
        mode: CdfMode,
        schema: Arc<StructType>,
        partition_columns: &[&str],
        column_mapping_mode: Option<&str>,
    ) -> Metadata {
        let mut properties = match mode {
            CdfMode::ChangeDataFeed => {
                HashMap::from([(ENABLE_CHANGE_DATA_FEED.to_owned(), "true".to_owned())])
            }
            CdfMode::RowTracking => row_tracking_properties(),
        };
        if let Some(column_mapping_mode) = column_mapping_mode {
            properties.insert(
                COLUMN_MAPPING_MODE.to_owned(),
                column_mapping_mode.to_owned(),
            );
        }
        Metadata::try_new(
            None,
            None,
            schema,
            partition_columns
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
            0,
            properties,
        )
        .unwrap()
    }

    fn mode_setup_actions(
        mode: CdfMode,
        schema: Arc<StructType>,
        partition_columns: &[&str],
        column_mapping_mode: ColumnMappingMode,
    ) -> [Action; 2] {
        let protocol = match (mode, column_mapping_mode) {
            (CdfMode::ChangeDataFeed, ColumnMappingMode::None) => {
                Protocol::try_new_legacy(1, 4).unwrap()
            }
            (CdfMode::RowTracking, ColumnMappingMode::None) => row_tracking_protocol(),
            (CdfMode::ChangeDataFeed, ColumnMappingMode::Id | ColumnMappingMode::Name) => {
                Protocol::try_new_modern(
                    [TableFeature::ColumnMapping],
                    [TableFeature::ColumnMapping, TableFeature::ChangeDataFeed],
                )
                .unwrap()
            }
            (CdfMode::RowTracking, ColumnMappingMode::Id | ColumnMappingMode::Name) => {
                Protocol::try_new_modern(
                    [TableFeature::ColumnMapping],
                    [
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ],
                )
                .unwrap()
            }
        };
        [
            Action::Protocol(protocol),
            Action::Metadata(metadata_with_partition_columns(
                mode,
                schema,
                partition_columns,
                column_mapping_mode,
            )),
        ]
    }

    fn assert_incompatible_schema_at_version<T>(
        result: Result<T>,
        version: Version,
        expected_failure: ExpectedFailure,
    ) {
        let actual = match result {
            Err(Error::Kernel(KernelError::ChangeDataFeedIncompatibleSchema(_, actual))) => actual,
            Ok(_) => panic!("expected an incompatible schema"),
            Err(error) => panic!("expected an incompatible schema, got {error:?}"),
        };
        assert!(
            actual.starts_with(&format!("schema at version {version}:")),
            "expected incompatibility at version {version}, got {actual}"
        );
        assert_eq!(
            actual.contains("; column mapping mode: "),
            expected_failure == ExpectedFailure::PartitionLayout,
            "unexpected incompatibility details: {actual}"
        );
    }

    struct PartitionLayout<'a> {
        mapping_mode: ColumnMappingMode,
        logical_partition_columns: &'a [&'a str],
        physical_partition_columns: &'a [&'a str],
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ExpectedFailure {
        Schema,
        PartitionLayout,
    }

    fn assert_incompatible_partition_layout_at_version<T>(
        result: Result<T>,
        version: Version,
        read_layout: PartitionLayout<'_>,
        candidate_layout: PartitionLayout<'_>,
    ) {
        let (expected, actual) = match result {
            Err(Error::Kernel(KernelError::ChangeDataFeedIncompatibleSchema(expected, actual))) => {
                (expected, actual)
            }
            Ok(_) => panic!("expected an incompatible partition layout"),
            Err(error) => panic!("expected an incompatible partition layout, got {error:?}"),
        };
        assert!(actual.starts_with(&format!("schema at version {version}:")));

        let assert_layout = |description: &str, layout: PartitionLayout<'_>| {
            assert!(
                description.contains(&format!("column mapping mode: {:?}", layout.mapping_mode)),
                "missing mapping mode in {description}"
            );
            assert!(
                description.contains(&format!(
                    "logical partition columns: {:?}",
                    layout.logical_partition_columns
                )),
                "missing logical partition columns in {description}"
            );
            assert!(
                description.contains(&format!(
                    "physical partition columns: {:?}",
                    layout.physical_partition_columns
                )),
                "missing physical partition columns in {description}"
            );
        };
        assert_layout(&expected, read_layout);
        assert_layout(&actual, candidate_layout);
    }

    fn collect_row_tracking_change_count(
        table_changes: TableChanges,
        engine: Arc<dyn Engine>,
    ) -> Result<usize> {
        let changes = Arc::new(table_changes)
            .scan_file_listing(engine, TableChangesListingMode::AllChanges)?
            .collect::<KernelResult<Vec<_>>>()?;
        Ok(changes.len())
    }

    struct AppendAfterListing {
        inner: Arc<dyn StorageHandler>,
        commit_path: Url,
        appended: AtomicBool,
    }

    impl StorageHandler for AppendAfterListing {
        fn list_from(
            &self,
            path: &Url,
            end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            let files = self
                .inner
                .list_from(path, end)?
                .collect::<KernelResult<Vec<_>>>()?;
            if !self.appended.swap(true, Ordering::SeqCst) {
                self.inner.put(
                    &self.commit_path,
                    Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":0}}"),
                    false,
                )?;
            }
            Ok(Box::new(files.into_iter().map(Ok)))
        }

        fn read_files(
            &self,
            files: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            self.inner.read_files(files)
        }

        fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
            self.inner.copy_atomic(src, dest)
        }

        fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
            self.inner.put(path, data, overwrite)
        }

        fn head(&self, path: &Url) -> KernelResult<FileMeta> {
            self.inner.head(path)
        }

        fn delete(&self, path: &Url) -> KernelResult<()> {
            self.inner.delete(path)
        }
    }

    #[rstest::rstest]
    #[case::latest(None)]
    #[case::explicit(Some(2))]
    #[tokio::test]
    async fn concurrent_append_preserves_selected_cdf_end_version(
        #[case] end_version: Option<Version>,
    ) {
        // GIVEN: CDF is disabled at version 1 and re-enabled at 2. Listing appends version 3.
        let mut table = LocalMockTable::new();
        let metadata = |enabled: bool| {
            Metadata::try_new(
                None,
                None,
                listing_test_schema(),
                vec![],
                0,
                HashMap::from([(ENABLE_CHANGE_DATA_FEED.to_string(), enabled.to_string())]),
            )
            .unwrap()
        };
        table
            .commit([
                Action::Protocol(Protocol::try_new_legacy(1, 4).unwrap()),
                Action::Metadata(metadata(true)),
            ])
            .await;
        table.commit([Action::Metadata(metadata(false))]).await;
        table.commit([Action::Metadata(metadata(true))]).await;
        let root = Url::from_directory_path(table.table_root()).unwrap();
        let inner: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let storage = Arc::new(AppendAfterListing {
            inner: inner.storage_handler(),
            commit_path: root.join("_delta_log/00000000000000000003.json").unwrap(),
            appended: AtomicBool::new(false),
        });
        let engine = Arc::new(
            DelegatingEngine::new(inner)
                .with_storage_handler(storage.clone())
                .without_plan_executor(),
        );
        // WHEN: CDF construction selects either an explicit end version or the listed latest
        // version.
        let changes = TableChanges::try_new(&root, engine.as_ref(), 0, end_version).unwrap();
        // THEN: the range and its read snapshot stay pinned to version 2 despite the concurrent
        // append.
        assert!(storage.appended.load(Ordering::SeqCst));
        assert_eq!(changes.end_version(), 2);
        assert_eq!(changes.end_snapshot.version(), 2);
        // WHEN: the selected range is replayed.
        let scan = changes.into_scan_builder().build().unwrap();
        let error = scan
            .execute(engine)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .err()
            .expect("expected change data feed to be unsupported");
        // THEN: the disabled-CDF failure at version 1 is preserved.
        assert!(matches!(
            error,
            Error::Kernel(KernelError::ChangeDataFeedUnsupported(1))
        ));
    }

    #[test]
    fn table_changes_checks_enable_cdf_flag() {
        // Table with CDF enabled, then disabled at version 2 and enabled at version 3
        let path = "./tests/data/table-with-cdf";
        let engine = Box::new(SyncEngine::new());
        let url = delta_kernel::try_parse_uri(path).unwrap();

        let valid_ranges = [(0, 1), (0, 0), (1, 1)];
        for (start_version, end_version) in valid_ranges {
            let table_changes = TableChanges::try_new(
                url.clone(),
                engine.as_ref(),
                start_version,
                end_version.into(),
            )
            .unwrap();
            assert_eq!(table_changes.start_version, start_version);
            assert_eq!(table_changes.end_version(), end_version);
        }

        let invalid_ranges = [(0, 2), (1, 2), (2, 2), (2, 3)];
        for (start_version, end_version) in invalid_ranges {
            let res = TableChanges::try_new(
                url.clone(),
                engine.as_ref(),
                start_version,
                end_version.into(),
            );
            assert!(matches!(
                res,
                Err(Error::Kernel(KernelError::ChangeDataFeedUnsupported(_)))
            ))
        }
    }
    #[test]
    fn schema_evolution_fails() {
        let path = "./tests/data/table-with-cdf";
        let engine = Box::new(SyncEngine::new());
        let url = delta_kernel::try_parse_uri(path).unwrap();
        let expected_msg = "Failed to build TableChanges: Start and end version schemas are different. Found start version schema StructType { type_name: \"struct\", fields: {\"part\": StructField { name: \"part\", data_type: Primitive(Integer), nullable: true, metadata: {} }, \"id\": StructField { name: \"id\", data_type: Primitive(Integer), nullable: true, metadata: {} }}, metadata_columns: {} } and end version schema StructType { type_name: \"struct\", fields: {\"part\": StructField { name: \"part\", data_type: Primitive(Integer), nullable: true, metadata: {} }, \"id\": StructField { name: \"id\", data_type: Primitive(Integer), nullable: false, metadata: {} }}, metadata_columns: {} }";

        // A field in the schema goes from being nullable to non-nullable
        let table_changes_res = TableChanges::try_new(url, engine.as_ref(), 3, Some(4));
        assert!(matches!(
            table_changes_res,
            Err(Error::Kernel(KernelError::Generic(msg))) if msg == expected_msg
        ));
    }

    #[rstest::rstest]
    #[case::relative_path("./tests/data/table-with-cdf")]
    #[case::absolute_path(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/table-with-cdf"))]
    #[case::url(Url::from_directory_path(concat!(
        env!("CARGO_MANIFEST_DIR"), "/tests/data/table-with-cdf"
    )).unwrap())]
    #[case::url_string(Url::from_directory_path(concat!(
        env!("CARGO_MANIFEST_DIR"), "/tests/data/table-with-cdf"
    )).unwrap().to_string())]
    #[case::url_string_without_trailing_slash(
        Url::from_directory_path(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/table-with-cdf"))
            .unwrap()
            .as_str()
            .trim_end_matches('/')
            .to_owned()
    )]
    fn table_changes_accepts_urls_and_paths(#[case] table_root: impl AsRef<str>) {
        let engine = SyncEngine::new();
        let expected_schema = [
            StructField::nullable("part", DataType::INTEGER),
            StructField::nullable("id", DataType::INTEGER),
        ]
        .into_iter()
        .chain(CDF_FIELDS.clone());

        let table_changes = TableChanges::try_new(table_root, &engine, 0, Some(1)).unwrap();
        let expected_root =
            Url::from_directory_path(std::fs::canonicalize("./tests/data/table-with-cdf").unwrap())
                .unwrap();
        assert_eq!(table_changes.table_root(), &expected_root);
        assert_eq!(table_changes.start_version(), 0);
        assert_eq!(table_changes.end_version(), 1);
        assert_equal(expected_schema, table_changes.schema().fields().cloned());
    }

    #[rstest::rstest]
    #[case::local_path(false)]
    #[case::file_url(true)]
    fn table_changes_rejects_nonexistent_local_path(#[case] as_file_url: bool) {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("missing");
        let table_root = if as_file_url {
            Url::from_directory_path(&path).unwrap().to_string()
        } else {
            path.to_str().unwrap().to_owned()
        };
        let result = TableChanges::try_new(table_root, &SyncEngine::new(), 0, Some(1));
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::InvalidTableLocation(_)))
        ));
    }

    #[test]
    fn scan_file_listing_rejects_cdc_file_table_changes() {
        // A change-data-file `TableChanges` (built via `try_new`) must not be consumed through the
        // row-tracking listing API.
        let path = "./tests/data/table-with-cdf";
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let url = delta_kernel::try_parse_uri(path).unwrap();
        let table_changes =
            Arc::new(TableChanges::try_new(url, engine.as_ref(), 0, Some(1)).unwrap());
        assert_result_error_with_message(
            table_changes.materialized_row_id_column_name(),
            "only available for row-tracking change feeds",
        );
        assert_result_error_with_message(
            table_changes.materialized_row_commit_version_column_name(),
            "only available for row-tracking change feeds",
        );
        let res = table_changes.scan_file_listing(engine, TableChangesListingMode::AllChanges);
        assert!(
            matches!(res, Err(Error::Kernel(KernelError::Unsupported(_)))),
            "scan_file_listing on a cdc-file TableChanges must return an unsupported error"
        );
    }

    #[rstest::rstest]
    #[case::row_id(MATERIALIZED_ROW_ID_COLUMN_NAME)]
    #[case::row_commit_version(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME)]
    #[tokio::test]
    async fn try_new_row_tracking_cdf_listing_rejects_missing_materialized_column_name(
        #[case] missing_property: &str,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let mut properties = row_tracking_properties();
        properties.remove(missing_property);
        let metadata =
            Metadata::try_new(None, None, listing_test_schema(), vec![], 0, properties).unwrap();
        mock_table
            .commit([
                Action::Protocol(row_tracking_protocol()),
                Action::Metadata(metadata),
            ])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        assert_result_error_with_message(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(0)),
            missing_property,
        );
    }

    #[test]
    fn try_new_row_tracking_cdf_listing_fails_when_row_tracking_disabled() {
        // table-with-cdf enables change data feed but not row tracking, so the row-tracking feed
        // must be rejected at construction.
        let path = "./tests/data/table-with-cdf";
        let engine = Box::new(SyncEngine::new());
        let url = delta_kernel::try_parse_uri(path).unwrap();
        let res = TableChanges::try_new_row_tracking_cdf_listing(url, engine.as_ref(), 0, Some(1));
        assert!(
            matches!(
                &res,
                Err(Error::Kernel(
                    KernelError::RowTrackingChangeFeedUnsupported(_)
                ))
            ),
            "expected a row-tracking-disabled error, got {res:?}"
        );
    }

    #[tokio::test]
    async fn try_new_row_tracking_cdf_listing_rejects_incompatible_start_schema() {
        // The start-version schema (in effect for in-range commits before any metadata update)
        // carries a column the end-version schema drops. No in-range commit re-declares the start
        // schema, so this boundary incompatibility is caught only by the start-vs-end check, not
        // the per-commit one.
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let start_schema = schema_ref! {
            nullable "id": INTEGER,
            nullable "value": STRING,
            nullable "extra": INTEGER,
        };
        let end_schema = schema_ref! {
            nullable "id": INTEGER,
            nullable "value": STRING,
        };
        let rt_config = row_tracking_properties();

        // v0: start schema + row tracking. v1: a data commit (no metadata) using the start schema.
        // v2: a metadata commit that drops `extra` -- never re-declaring the start schema in range.
        mock_table
            .commit(row_tracking_setup_actions(start_schema))
            .await;
        mock_table
            .commit([Action::Add(Add {
                path: "f1".into(),
                data_change: true,
                size: 10,
                base_row_id: Some(0),
                default_row_commit_version: Some(1),
                ..Default::default()
            })])
            .await;
        mock_table
            .commit([Action::Metadata(
                Metadata::try_new(None, None, end_schema, vec![], 0, rt_config).unwrap(),
            )])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let res =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 1, Some(2));
        assert_incompatible_schema_at_version(res, 1, ExpectedFailure::Schema);
    }

    #[rstest::rstest]
    #[case::added(&[], &["id"], DataType::INTEGER, ExpectedFailure::PartitionLayout)]
    #[case::removed(&["id"], &[], DataType::INTEGER, ExpectedFailure::PartitionLayout)]
    #[case::reordered(
        &["id", "value"],
        &["value", "id"],
        DataType::INTEGER,
        ExpectedFailure::PartitionLayout
    )]
    #[case::type_changed(&["id"], &["id"], DataType::LONG, ExpectedFailure::Schema)]
    #[tokio::test]
    async fn try_new_row_tracking_rejects_unmapped_partition_changes(
        #[case] initial_partition_columns: &[&str],
        #[case] read_partition_columns: &[&str],
        #[case] read_id_type: DataType,
        #[case] expected_failure: ExpectedFailure,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let read_schema = schema_ref! {
            nullable "id": (read_id_type),
            nullable "value": STRING,
        };
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                listing_test_schema(),
                initial_partition_columns,
                ColumnMappingMode::None,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                read_schema,
                read_partition_columns,
                ColumnMappingMode::None,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let result =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1));
        match expected_failure {
            ExpectedFailure::Schema => {
                assert_incompatible_schema_at_version(result, 0, ExpectedFailure::Schema);
            }
            ExpectedFailure::PartitionLayout => {
                assert_incompatible_partition_layout_at_version(
                    result,
                    0,
                    PartitionLayout {
                        mapping_mode: ColumnMappingMode::None,
                        logical_partition_columns: read_partition_columns,
                        physical_partition_columns: read_partition_columns,
                    },
                    PartitionLayout {
                        mapping_mode: ColumnMappingMode::None,
                        logical_partition_columns: initial_partition_columns,
                        physical_partition_columns: initial_partition_columns,
                    },
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::added(&[], &["id"])]
    #[case::removed(&["id"], &[])]
    #[case::reordered(&["id", "name"], &["name", "id"])]
    #[tokio::test]
    async fn try_new_row_tracking_rejects_mapped_partition_column_changes_within_range(
        #[case] initial_partition_columns: &[&str],
        #[case] read_partition_columns: &[&str],
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let schema = test_schema_flat_with_column_mapping();
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                Arc::clone(&schema),
                initial_partition_columns,
                ColumnMappingMode::Name,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                schema,
                read_partition_columns,
                ColumnMappingMode::Name,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let result =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1));
        assert!(
            matches!(
                &result,
                Err(Error::Kernel(
                    KernelError::ChangeDataFeedIncompatibleSchema(_, _)
                ))
            ),
            "expected a mapped partition change to be schema-incompatible, got {result:?}"
        );
    }

    #[rstest::rstest]
    #[case::none_to_name(ColumnMappingMode::None, ColumnMappingMode::Name)]
    #[case::none_to_id(ColumnMappingMode::None, ColumnMappingMode::Id)]
    #[case::name_to_none(ColumnMappingMode::Name, ColumnMappingMode::None)]
    #[case::name_to_id(ColumnMappingMode::Name, ColumnMappingMode::Id)]
    #[case::id_to_none(ColumnMappingMode::Id, ColumnMappingMode::None)]
    #[case::id_to_name(ColumnMappingMode::Id, ColumnMappingMode::Name)]
    #[tokio::test]
    async fn try_new_row_tracking_rejects_column_mapping_mode_changes(
        #[case] initial_mapping_mode: ColumnMappingMode,
        #[case] read_mapping_mode: ColumnMappingMode,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                listing_test_schema_for_mapping(initial_mapping_mode, "id"),
                &["id"],
                initial_mapping_mode,
            ))
            .await;

        if initial_mapping_mode == ColumnMappingMode::None {
            mock_table
                .commit(mode_setup_actions(
                    CdfMode::RowTracking,
                    listing_test_schema_for_mapping(read_mapping_mode, "id"),
                    &["id"],
                    read_mapping_mode,
                ))
                .await;
        } else {
            mock_table
                .commit([Action::Metadata(metadata_with_partition_columns(
                    CdfMode::RowTracking,
                    listing_test_schema_for_mapping(read_mapping_mode, "id"),
                    &["id"],
                    read_mapping_mode,
                ))])
                .await;
        }

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        assert_incompatible_partition_layout_at_version(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1)),
            0,
            PartitionLayout {
                mapping_mode: read_mapping_mode,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
            PartitionLayout {
                mapping_mode: initial_mapping_mode,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
        );
    }

    #[rstest::rstest]
    #[case::none(ColumnMappingMode::None)]
    #[case::name(ColumnMappingMode::Name)]
    #[case::id(ColumnMappingMode::Id)]
    #[tokio::test]
    async fn try_new_row_tracking_allows_unchanged_column_mapping_mode(
        #[case] column_mapping_mode: ColumnMappingMode,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let schema = listing_test_schema_for_mapping(column_mapping_mode, "id");
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                Arc::clone(&schema),
                &["id"],
                column_mapping_mode,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                schema,
                &["id"],
                column_mapping_mode,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let result =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1));
        assert!(result.is_ok(), "unchanged mapping mode failed: {result:?}");
    }

    #[tokio::test]
    async fn try_new_row_tracking_rejects_changed_physical_partition_name() {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                mapped_listing_test_schema(1, "old_id"),
                &["id"],
                ColumnMappingMode::Name,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                mapped_listing_test_schema(1, "new_id"),
                &["id"],
                ColumnMappingMode::Name,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        assert_incompatible_partition_layout_at_version(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1)),
            0,
            PartitionLayout {
                mapping_mode: ColumnMappingMode::Name,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["new_id"],
            },
            PartitionLayout {
                mapping_mode: ColumnMappingMode::Name,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["old_id"],
            },
        );
    }

    #[rstest::rstest]
    #[case::none_to_name_to_none(ColumnMappingMode::None, ColumnMappingMode::Name)]
    #[case::none_to_id_to_none(ColumnMappingMode::None, ColumnMappingMode::Id)]
    #[case::name_to_none_to_name(ColumnMappingMode::Name, ColumnMappingMode::None)]
    #[case::name_to_id_to_name(ColumnMappingMode::Name, ColumnMappingMode::Id)]
    #[case::id_to_none_to_id(ColumnMappingMode::Id, ColumnMappingMode::None)]
    #[case::id_to_name_to_id(ColumnMappingMode::Id, ColumnMappingMode::Name)]
    #[tokio::test]
    async fn scan_row_tracking_rejects_intermediate_column_mapping_mode_changes(
        #[case] read_mapping_mode: ColumnMappingMode,
        #[case] intermediate_mapping_mode: ColumnMappingMode,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                listing_test_schema_for_mapping(read_mapping_mode, "id"),
                &["id"],
                read_mapping_mode,
            ))
            .await;
        if read_mapping_mode == ColumnMappingMode::None {
            mock_table
                .commit(mode_setup_actions(
                    CdfMode::RowTracking,
                    listing_test_schema_for_mapping(intermediate_mapping_mode, "id"),
                    &["id"],
                    intermediate_mapping_mode,
                ))
                .await;
        } else {
            mock_table
                .commit([Action::Metadata(metadata_with_partition_columns(
                    CdfMode::RowTracking,
                    listing_test_schema_for_mapping(intermediate_mapping_mode, "id"),
                    &["id"],
                    intermediate_mapping_mode,
                ))])
                .await;
        }
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                listing_test_schema_for_mapping(read_mapping_mode, "id"),
                &["id"],
                read_mapping_mode,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(2))
                .unwrap();
        assert_incompatible_partition_layout_at_version(
            collect_row_tracking_change_count(table_changes, engine),
            1,
            PartitionLayout {
                mapping_mode: read_mapping_mode,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
            PartitionLayout {
                mapping_mode: intermediate_mapping_mode,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
        );
    }

    #[tokio::test]
    async fn scan_row_tracking_rejects_protocol_only_mapping_activation() {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let schema = mapped_listing_test_schema(1, "id");
        mock_table
            .commit([
                Action::Protocol(row_tracking_protocol()),
                Action::Metadata(metadata_with_partition_columns_and_mapping_mode(
                    CdfMode::RowTracking,
                    Arc::clone(&schema),
                    &["id"],
                    Some("id"),
                )),
            ])
            .await;
        mock_table
            .commit([Action::Protocol(
                Protocol::try_new_modern(
                    [TableFeature::ColumnMapping],
                    [
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ],
                )
                .unwrap(),
            )])
            .await;
        mock_table
            .commit([Action::Metadata(
                metadata_with_partition_columns_and_mapping_mode(
                    CdfMode::RowTracking,
                    schema,
                    &["id"],
                    Some("none"),
                ),
            )])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(2))
                .unwrap();
        assert_incompatible_partition_layout_at_version(
            collect_row_tracking_change_count(table_changes, engine),
            1,
            PartitionLayout {
                mapping_mode: ColumnMappingMode::None,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
            PartitionLayout {
                mapping_mode: ColumnMappingMode::Id,
                logical_partition_columns: &["id"],
                physical_partition_columns: &["id"],
            },
        );
    }

    #[rstest::rstest]
    #[case::added(&[], &["id"])]
    #[case::removed(&["id"], &[])]
    #[case::reordered(&["id", "name"], &["name", "id"])]
    #[tokio::test]
    async fn scan_row_tracking_allows_mapped_partition_column_change_at_start(
        #[case] initial_partition_columns: &[&str],
        #[case] read_partition_columns: &[&str],
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let schema = test_schema_flat_with_column_mapping();
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                Arc::clone(&schema),
                initial_partition_columns,
                ColumnMappingMode::Name,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                schema,
                read_partition_columns,
                ColumnMappingMode::Name,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 1, Some(1))
                .unwrap();
        assert_eq!(
            collect_row_tracking_change_count(table_changes, engine).unwrap(),
            0
        );
    }

    #[rstest::rstest]
    #[case::without_mapping(ColumnMappingMode::None, "id", &[], &["id"])]
    #[case::with_mapping(ColumnMappingMode::Name, "id", &[], &["id"])]
    #[case::physical_name(ColumnMappingMode::Name, "other_id", &["id"], &["id"])]
    #[tokio::test]
    async fn scan_row_tracking_rejects_intermediate_partition_layout_changes(
        #[case] column_mapping_mode: ColumnMappingMode,
        #[case] intermediate_physical_name: &str,
        #[case] stable_partition_columns: &[&str],
        #[case] intermediate_partition_columns: &[&str],
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let stable_schema = listing_test_schema_for_mapping(column_mapping_mode, "id");
        let intermediate_schema =
            listing_test_schema_for_mapping(column_mapping_mode, intermediate_physical_name);
        mock_table
            .commit(mode_setup_actions(
                CdfMode::RowTracking,
                Arc::clone(&stable_schema),
                stable_partition_columns,
                column_mapping_mode,
            ))
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                intermediate_schema,
                intermediate_partition_columns,
                column_mapping_mode,
            ))])
            .await;
        mock_table
            .commit([Action::Metadata(metadata_with_partition_columns(
                CdfMode::RowTracking,
                stable_schema,
                stable_partition_columns,
                column_mapping_mode,
            ))])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(2))
                .unwrap();
        assert_incompatible_schema_at_version(
            collect_row_tracking_change_count(table_changes, engine),
            1,
            ExpectedFailure::PartitionLayout,
        );
    }

    #[tokio::test]
    async fn scan_file_listing_surfaces_row_tracking_files_end_to_end() {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();

        // version 0: protocol + metadata (row tracking enabled) + an insert.
        let add_v0 = Add {
            path: "path_0".into(),
            data_change: true,
            size: 100,
            base_row_id: Some(0),
            default_row_commit_version: Some(0),
            ..Default::default()
        };
        let add_v1 = Add {
            path: "path_1".into(),
            data_change: true,
            size: 100,
            base_row_id: Some(5),
            default_row_commit_version: Some(1),
            ..Default::default()
        };
        mock_table
            .commit(
                row_tracking_setup_actions(listing_test_schema())
                    .into_iter()
                    .chain([Action::Add(add_v0)]),
            )
            .await;
        mock_table.commit([Action::Add(add_v1)]).await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes = Arc::new(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(1))
                .unwrap(),
        );
        let listing: Vec<TableChangesFileAction> = table_changes
            .scan_file_listing(engine, TableChangesListingMode::AllChanges)
            .unwrap()
            .try_collect()
            .unwrap();

        // Both inserts surface (no cdc files) as single-sided add actions, each carrying its base
        // row id.
        assert_eq!(listing.len(), 2);
        let add_side = |path: &str| {
            listing
                .iter()
                .filter_map(|fa| fa.add.as_ref())
                .find(|a| a.path == path)
                .unwrap_or_else(|| panic!("{path} add side present"))
                .clone()
        };
        assert!(listing.iter().all(|fa| fa.remove.is_none()));
        assert_eq!(add_side("path_0").base_row_id, Some(0));
        assert_eq!(add_side("path_1").base_row_id, Some(5));
    }

    #[tokio::test]
    async fn scan_file_listing_preserves_column_mapped_partition_values() {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let schema = test_schema_flat_with_column_mapping();
        let mut properties = row_tracking_properties();
        properties.insert(COLUMN_MAPPING_MODE.to_string(), "name".to_string());
        let metadata =
            Metadata::try_new(None, None, schema, vec!["name".to_string()], 0, properties).unwrap();
        let protocol = Protocol::try_new_modern(
            [TableFeature::ColumnMapping],
            [
                TableFeature::ColumnMapping,
                TableFeature::RowTracking,
                TableFeature::DomainMetadata,
            ],
        )
        .unwrap();
        let partition_values = HashMap::from([("phys_name".to_string(), "north".to_string())]);
        mock_table
            .commit([
                Action::Protocol(protocol),
                Action::Metadata(metadata),
                Action::Add(Add {
                    path: "name=north/file.parquet".into(),
                    partition_values: partition_values.clone(),
                    data_change: true,
                    size: 100,
                    base_row_id: Some(0),
                    default_row_commit_version: Some(0),
                    ..Default::default()
                }),
            ])
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes = Arc::new(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(0))
                .unwrap(),
        );
        assert_eq!(
            table_changes.materialized_row_id_column_name().unwrap(),
            TEST_MATERIALIZED_ROW_ID_COLUMN_NAME
        );
        assert_eq!(
            table_changes
                .materialized_row_commit_version_column_name()
                .unwrap(),
            TEST_MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME
        );
        let listing: Vec<TableChangesFileAction> = table_changes
            .scan_file_listing(engine, TableChangesListingMode::AllChanges)
            .unwrap()
            .try_collect()
            .unwrap();

        assert_eq!(listing.len(), 1);
        assert_eq!(
            listing[0].add.as_ref().unwrap().partition_values,
            partition_values
        );
    }

    #[derive(Clone, Copy)]
    enum DvUpdateLayout {
        SameCommit,
        CrossCommit,
    }

    enum Expected {
        Grouped {
            remove_version: i64,
            add_version: i64,
        },
        TwoSingleSided,
    }

    #[rstest::rstest]
    #[case::same_commit_all_changes(
        DvUpdateLayout::SameCommit,
        TableChangesListingMode::AllChanges,
        Expected::Grouped { remove_version: 1, add_version: 1 }
    )]
    #[case::same_commit_net_changes(
        DvUpdateLayout::SameCommit,
        TableChangesListingMode::NetChanges,
        Expected::Grouped { remove_version: 1, add_version: 1 }
    )]
    #[case::cross_commit_all_changes(
        DvUpdateLayout::CrossCommit,
        TableChangesListingMode::AllChanges,
        Expected::TwoSingleSided
    )]
    #[case::cross_commit_net_changes(
        DvUpdateLayout::CrossCommit,
        TableChangesListingMode::NetChanges,
        Expected::Grouped { remove_version: 1, add_version: 2 }
    )]
    #[tokio::test]
    async fn scan_file_listing_groups_dv_update(
        #[case] layout: DvUpdateLayout,
        #[case] mode: TableChangesListingMode,
        #[case] expected: Expected,
    ) {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        let dv1 = test_deletion_vector("vBn[lx{q8@P<9BNH/isA", 2);
        let dv2 = test_deletion_vector("U5OWRz5k%CFT.Td}yCPW", 3);
        let remove_f = |dv: &DeletionVectorDescriptor| {
            Action::Remove(Remove {
                path: "f".into(),
                data_change: true,
                deletion_vector: Some(dv.clone()),
                ..Default::default()
            })
        };
        let add_f = |dv: &DeletionVectorDescriptor, commit_version: i64| {
            Action::Add(Add {
                path: "f".into(),
                data_change: true,
                size: 100,
                deletion_vector: Some(dv.clone()),
                base_row_id: Some(0),
                default_row_commit_version: Some(commit_version),
                ..Default::default()
            })
        };

        mock_table
            .commit(
                row_tracking_setup_actions(listing_test_schema())
                    .into_iter()
                    .chain([add_f(&dv1, 0)]),
            )
            .await;
        let end_version = match layout {
            DvUpdateLayout::SameCommit => {
                mock_table.commit([remove_f(&dv1), add_f(&dv2, 1)]).await;
                1
            }
            DvUpdateLayout::CrossCommit => {
                mock_table.commit([remove_f(&dv1)]).await;
                mock_table.commit([add_f(&dv2, 2)]).await;
                2
            }
        };

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes = Arc::new(
            TableChanges::try_new_row_tracking_cdf_listing(
                table_root,
                engine.as_ref(),
                1,
                Some(end_version),
            )
            .unwrap(),
        );
        let listing: Vec<TableChangesFileAction> = table_changes
            .scan_file_listing(engine, mode)
            .unwrap()
            .try_collect()
            .unwrap();

        match expected {
            Expected::Grouped {
                remove_version,
                add_version,
            } => {
                assert_eq!(listing.len(), 1, "expected one grouped action: {listing:?}");
                let update = &listing[0];
                let remove = update.remove.as_ref().expect("remove side");
                assert_eq!(remove.commit_version, remove_version);
                assert_eq!(remove.deletion_vector, Some(dv1));
                let add = update.add.as_ref().expect("add side");
                assert_eq!(add.commit_version, add_version);
                assert_eq!(add.deletion_vector, Some(dv2));
            }
            Expected::TwoSingleSided => {
                assert_eq!(
                    listing.len(),
                    2,
                    "expected two ungrouped single-sided actions: {listing:?}"
                );
                let all_remove = listing
                    .iter()
                    .find(|fa| fa.remove.is_some())
                    .expect("a standalone remove side");
                assert!(all_remove.add.is_none(), "remove must be single-sided");
                let all_remove = all_remove.remove.as_ref().unwrap();
                assert_eq!(all_remove.commit_version, 1);
                assert_eq!(all_remove.deletion_vector, Some(dv1));
                let all_add = listing
                    .iter()
                    .find(|fa| fa.add.is_some())
                    .expect("a standalone add side");
                assert!(all_add.remove.is_none(), "add must be single-sided");
                let all_add = all_add.add.as_ref().unwrap();
                assert_eq!(all_add.commit_version, 2);
                assert_eq!(all_add.deletion_vector, Some(dv2));
            }
        }
    }

    #[tokio::test]
    async fn scan_builder_rejects_row_tracking_table_changes() {
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        mock_table
            .commit(row_tracking_setup_actions(listing_test_schema()))
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes =
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(0))
                .unwrap();
        let res = table_changes.into_scan_builder().build();
        assert_result_error_with_message(
            res,
            "A row-tracking TableChanges cannot be scanned for data",
        );
    }

    #[rstest::rstest]
    #[case::all_changes(TableChangesListingMode::AllChanges)]
    #[case::net_changes(TableChangesListingMode::NetChanges)]
    #[tokio::test]
    async fn scan_file_listing_empty_range_yields_no_actions(
        #[case] mode: TableChangesListingMode,
    ) {
        // A range whose only commit is the row-tracking setup (protocol + metadata, no data files)
        // has no add/remove actions to list, so both modes must return an empty listing.
        let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
        let mut mock_table = LocalMockTable::new();
        mock_table
            .commit(row_tracking_setup_actions(listing_test_schema()))
            .await;

        let table_root = url::Url::from_directory_path(mock_table.table_root()).unwrap();
        let table_changes = Arc::new(
            TableChanges::try_new_row_tracking_cdf_listing(table_root, engine.as_ref(), 0, Some(0))
                .unwrap(),
        );
        let listing: Vec<TableChangesFileAction> = table_changes
            .scan_file_listing(engine, mode)
            .unwrap()
            .try_collect()
            .unwrap();
        assert!(listing.is_empty(), "expected an empty listing: {listing:?}");
    }
}

#[cfg(test)]
mod error_tests {
    use std::error::Error as _;

    use rstest::rstest;

    use super::*;
    use crate::DeltaErrorCondition;
    use crate::engine::sync::SyncEngine;

    #[rstest]
    #[case(CdfMode::ChangeDataFeed)]
    #[case(CdfMode::RowTracking)]
    fn reversed_cdf_bounds_fail_before_loading_table(#[case] mode: CdfMode) {
        let error = TableChanges::try_new_internal(
            Url::parse("memory:///").unwrap(),
            &SyncEngine::new(),
            4,
            Some(2),
            mode,
        )
        .err()
        .unwrap();
        let Error::Delta(error) = error else {
            panic!("expected Delta range error")
        };
        assert_eq!(error.condition(), DeltaErrorCondition::DeltaInvalidCdcRange);
        assert_eq!(error.sql_state(), Some("22003"));
        assert_eq!(
            error
                .parameters()
                .iter()
                .map(|p| (p.name(), p.value()))
                .collect::<Vec<_>>(),
            [("start", "4"), ("end", "2")]
        );
        assert!(
            matches!(error.source().unwrap().downcast_ref::<KernelError>(),
            Some(KernelError::Generic(message)) if message.contains("start_version"))
        );
    }
}
