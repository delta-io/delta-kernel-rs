//! Feature support and enablement for a table at a given version.
//!
//! [`TableConfiguration`] combines [`Protocol`], [`Metadata`], [`Schema`], and [`TableProperties`]
//! so feature checks can use protocol support, schema, and property values together. Construction
//! validates the metadata needed to interpret the table's schema and column mapping. Other property
//! values are validated on typed access or by the operation that requires them.
//!
//! [`Schema`]: crate::schema::Schema
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use delta_kernel_derive::internal_api;
use tracing::warn;
use url::Url;

use crate::actions::{COLLATION_STATS, MAX_VALUES, MIN_VALUES, Metadata, NULL_COUNT, Protocol};
use crate::expressions::ColumnName;
use crate::scan::column_lookup_error;
use crate::scan::data_skipping::stats_schema::{
    StatsConfig, StripFieldMetadataTransform, expected_stats_schema, is_skipping_eligible_datatype,
    stats_column_names,
};
use crate::schema::collation_utils::validate_collations_feature_support;
pub(crate) use crate::schema::file_utils::validate_file_type_feature_support;
use crate::schema::generated_column::collect_generated_columns;
pub(crate) use crate::schema::variant_utils::validate_variant_type_feature_support;
use crate::schema::void_utils::strip_void_from_schema;
use crate::schema::{
    ColumnMetadataKey, DataType, GeneratedColumn, MakePhysical, SchemaRef, StructField, StructType,
    is_null_count_only_file_sub_field, schema_has_invariants, validate_column_defaults_metadata,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_features::V4_VALIDATOR;
#[cfg(feature = "geo-type-in-dev")]
use crate::table_features::validate_geospatial_feature_support;
use crate::table_features::{
    ColumnMappingMode, EnablementCheck, FeatureRequirement, FeatureType,
    IcebergCompatValidationContext, KernelSupport, LEGACY_WRITER_FEATURES,
    MAX_VALID_WRITER_VERSION, MIN_VALID_RW_VERSION, Operation, TABLE_FEATURES_MIN_READER_VERSION,
    TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature, V2_VALIDATOR, V3_VALIDATOR,
    check_reader_version_range, column_mapping_mode, column_mapping_read_supported,
    extract_enabled_reader_features, get_any_level_column_physical_name, snapshot_load_only,
    validate_iceberg_compat_if_needed, validate_timestamp_ntz_feature_support,
};
use crate::table_properties::{
    COLUMN_MAPPING_MODE, COLUMN_MAPPING_MODE_PROPERTY, CheckConstraint,
    DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY, DATA_SKIPPING_STATS_COLUMNS_PROPERTY,
    IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY,
    IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY, ROW_TRACKING_SUSPENDED_PROPERTY,
    TableProperties, check_constraints,
};
use crate::transforms::SchemaTransform as _;
use crate::utils::require;
use crate::{DeltaError, Error, KernelError, KernelResult, Result, Version};

/// Logical and physical schemas for the structured statistics emitted by a scan.
///
/// [`ScanBuilder::stats_output_schemas`](crate::scan::ScanBuilder::stats_output_schemas) returns
/// these schemas before the scan is built. The logical schema uses table-facing names, while the
/// physical schema describes `stats_parsed` in scan metadata.
///
/// The schemas have the same shape and field order. They differ only in table column names when
/// column mapping is enabled. Field metadata is removed from both schemas.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StatsOutputSchemas {
    /// Schema using logical table column names.
    pub logical: SchemaRef,
    /// Schema using physical table column names.
    pub physical: SchemaRef,
}

impl StatsOutputSchemas {
    fn try_new(logical: SchemaRef, physical: SchemaRef) -> KernelResult<Self> {
        validate_stats_schema_alignment(&logical, &physical, "stats")?;
        Ok(Self { logical, physical })
    }
}

fn validate_stats_schema_alignment(
    logical: &StructType,
    physical: &StructType,
    path: &str,
) -> KernelResult<()> {
    if logical.num_fields() != physical.num_fields() {
        return Err(KernelError::internal_error(format!(
            "logical and physical stats schemas differ at '{path}'"
        )));
    }

    for (index, (logical_field, physical_field)) in
        logical.fields().zip(physical.fields()).enumerate()
    {
        let field_path = format!("{path}[{index}]");
        if logical_field.is_nullable() != physical_field.is_nullable() {
            return Err(KernelError::internal_error(format!(
                "logical and physical stats schemas have different nullability at '{field_path}'"
            )));
        }

        match (logical_field.data_type(), physical_field.data_type()) {
            (
                crate::schema::DataType::Struct(logical),
                crate::schema::DataType::Struct(physical),
            ) => {
                validate_stats_schema_alignment(logical, physical, &field_path)?;
            }
            (logical, physical) if logical == physical => {}
            _ => {
                return Err(KernelError::internal_error(format!(
                    "logical and physical stats schemas have different types at '{field_path}'"
                )));
            }
        }
    }
    Ok(())
}

/// Builds the expected schema for file statistics. Created by
/// [`TableConfiguration::stats_schema_builder`].
pub(crate) struct StatsSchemaBuilder<'a> {
    /// Source of the table schema, column mapping, and stats-column table properties.
    table_configuration: &'a TableConfiguration,
    /// Columns added to the schema even when `delta.dataSkippingStatsColumns` or
    /// `delta.dataSkippingNumIndexedCols` excludes them. Writers pass columns that must have
    /// statistics (e.g. clustering columns, per the Delta protocol); scans pass extra columns
    /// whose statistics files may have.
    required_physical_columns: Option<&'a [ColumnName]>,
    /// Output filter: when set, only these columns stay in the schema. Unlike
    /// `required_physical_columns`, it never adds a column, and it does not change which columns
    /// count toward `delta.dataSkippingNumIndexedCols`. Scans use it to trim the schema to the
    /// columns they read.
    requested_physical_columns: Option<&'a [ColumnName]>,
    /// Whether VARIANT columns appear in `minValues`/`maxValues`, typed as the variant's physical
    /// struct.
    variant_min_max: bool,
    /// Whether Geometry bounding-box statistics appear with the column's logical type.
    #[cfg(feature = "geo-type-in-dev")]
    geometry_min_max: bool,
    /// Columns whose min/max bounds appear in `statsWithCollation`, by collation identifier.
    collation_stats: Option<&'a BTreeMap<String, Vec<ColumnName>>>,
}

impl<'a> StatsSchemaBuilder<'a> {
    /// Sets the columns that the schema always includes, whatever the table's stats-column
    /// properties select. `None`, the default, adds no columns.
    pub(crate) fn with_required_physical_columns(
        mut self,
        columns: Option<&'a [ColumnName]>,
    ) -> Self {
        self.required_physical_columns = columns;
        self
    }

    /// Sets the columns that the schema keeps, dropping every other column. `None`, the default,
    /// keeps every column.
    pub(crate) fn with_requested_physical_columns(
        mut self,
        columns: Option<&'a [ColumnName]>,
    ) -> Self {
        self.requested_physical_columns = columns;
        self
    }

    /// Sets whether each VARIANT column's min/max statistic appears in `minValues`/`maxValues`,
    /// typed as the variant's physical struct. Off by default.
    pub(crate) fn with_variant_min_max(mut self, include: bool) -> Self {
        self.variant_min_max = include;
        self
    }

    /// Sets whether Geometry bounding-box statistics appear in `minValues`/`maxValues`,
    /// retaining the column's CRS. Off by default.
    #[cfg(feature = "geo-type-in-dev")]
    pub(crate) fn with_geometry_min_max(mut self, include: bool) -> Self {
        self.geometry_min_max = include;
        self
    }

    /// Sets the columns whose min/max bounds appear in `statsWithCollation`, by collation
    /// identifier. Only non-partition STRING columns outside File columns that record bounds
    /// appear, whatever the table's stats-column properties select. By default, no bounds appear.
    pub(crate) fn with_collation_stats(
        mut self,
        physical_columns: &'a BTreeMap<String, Vec<ColumnName>>,
    ) -> Self {
        self.collation_stats = Some(physical_columns);
        self
    }

    /// Builds the stats schema, using physical column names.
    ///
    /// Engines can provide statistics for files written to the delta table, enabling data skipping
    /// and other optimizations. The schema is structured as:
    /// ```text
    /// {
    ///   numRecords: long,
    ///   nullCount: { <columns with LONG type> },
    ///   minValues: { <columns with original types> },
    ///   maxValues: { <columns with original types> },
    ///   tightBounds: boolean,
    ///   statsWithCollation: { <collation>: { minValues: { .. }, maxValues: { .. } } },
    /// }
    /// ```
    ///
    /// `statsWithCollation` appears only when [`Self::with_collation_stats`] adds bounds.
    ///
    /// The schema is affected by:
    /// - **Column mapping mode**: Field names are physical names from column mapping metadata.
    /// - **`delta.dataSkippingStatsColumns`**: If set, only specified columns are included.
    /// - **`delta.dataSkippingNumIndexedCols`**: Otherwise, includes the first N leaf columns
    ///   (default 32).
    /// - **Builder options**: required and requested columns, VARIANT/Geometry min/max statistics,
    ///   and collation bounds.
    ///
    /// See the Delta protocol for more details on per-file statistics:
    /// <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics>
    ///
    /// # Errors
    ///
    /// Returns an error if the derived stats schema is invalid (see [`StructType::try_new`]).
    pub(crate) fn build(self) -> Result<SchemaRef> {
        let tc = self.table_configuration;
        let physical_data_schema = tc.physical_data_schema_without_partition_columns();
        let required_physical_stats_columns = tc.required_physical_stats_columns()?;
        let config = StatsConfig {
            data_skipping_stats_columns: required_physical_stats_columns.as_deref(),
            data_skipping_num_indexed_cols: tc
                .table_properties()
                .get(&DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY)?,
            variant_min_max: self.variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: self.geometry_min_max,
        };
        let mut physical_stats_schema = expected_stats_schema(
            &physical_data_schema,
            &config,
            self.required_physical_columns,
            self.requested_physical_columns,
        )?;
        if let Some(collation_stats) = self.collation_stats
            && let Some(field) = collation_stats_field(&physical_data_schema, collation_stats)?
        {
            physical_stats_schema = physical_stats_schema.add([field])?;
        }
        Ok(strip_metadata(Arc::new(physical_stats_schema)))
    }
}

/// Information about in-commit timestamp enablement state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InCommitTimestampEnablement {
    /// In-commit timestamps is not enabled
    NotEnabled,
    /// In-commit timestamps is enabled
    Enabled {
        /// Enablement information, if available. `None` indicates the table was created
        /// with ICT enabled from the beginning (no enablement properties needed).
        enablement: Option<(Version, i64)>,
    },
}

/// Utility function to strip field metadata from stats schemas. This metadata describes logical
/// table columns, not the stats. Keeping it can cause schema mismatches when combining the parsed
/// stats from a checkpoint written before logical metadata was added.
fn strip_metadata(schema: SchemaRef) -> SchemaRef {
    match StripFieldMetadataTransform.transform_struct(&schema) {
        Cow::Owned(s) => Arc::new(s),
        _ => schema,
    }
}

/// Builds the stats schema of explicitly selected columns, named as in `data_schema`.
///
/// Logical and physical output schemas both use this path so they follow the canonical stats
/// selection rules and omit table-column metadata.
fn build_stats_schema_for_columns(
    data_schema: &StructType,
    selected_columns: &[ColumnName],
    variant_min_max: bool,
    #[cfg(feature = "geo-type-in-dev")] geometry_min_max: bool,
) -> KernelResult<SchemaRef> {
    let config = StatsConfig {
        data_skipping_stats_columns: Some(selected_columns),
        data_skipping_num_indexed_cols: None,
        variant_min_max,
        #[cfg(feature = "geo-type-in-dev")]
        geometry_min_max,
    };
    let required_columns = None;
    let requested_columns = None;
    let schema = Arc::new(expected_stats_schema(
        data_schema,
        &config,
        required_columns,
        requested_columns,
    )?);
    Ok(strip_metadata(schema))
}

fn validate_partition_columns(metadata: &Metadata, logical_schema: &StructType) -> Result<()> {
    let mut seen = HashSet::new();
    for col in metadata.partition_columns() {
        if !seen.insert(col) {
            return Err(DeltaError::duplicate_partition_column(
                col,
                // TODO(3421): Remove the KernelError generic source following the error migration
                Some(Box::new(KernelError::generic(format!(
                    "Duplicate partition column: '{col}'"
                )))),
            )
            .into());
        }
        require!(
            logical_schema.field(col).is_some(),
            DeltaError::partition_column_not_found(
                col,
                logical_schema,
                // TODO(3421): Remove the KernelError generic source following the error migration
                Some(Box::new(KernelError::generic(format!(
                    "Partition column '{col}' not found in schema"
                )))),
            )
            .into()
        );
    }
    Ok(())
}

/// Holds all the configuration for a table at a specific version. This includes the supported
/// reader and writer features, table properties, schema, version, and table root. This can be used
/// to check whether a table supports a feature or has it enabled. For example, deletion vector
/// support can be checked with [`TableConfiguration::is_feature_supported`] and deletion
/// vector write enablement can be checked with [`TableConfiguration::is_feature_enabled`].
///
/// [`TableConfiguration`] performs checks upon construction with `TableConfiguration::try_new`
/// to validate that Metadata and Protocol are correctly formatted and mutually compatible.
/// After construction, call `ensure_operation_supported` to verify that the kernel supports the
/// required operations for the table's protocol features.
#[internal_api]
#[derive(Debug, Clone)]
pub(crate) struct TableConfiguration {
    metadata: Metadata,
    protocol: Protocol,
    /// Logical schema: field names are the user-facing (logical) column names.
    logical_schema: SchemaRef,
    /// Whether any field in the logical schema declares a column default.
    has_column_with_default: bool,
    /// Physical schema, materialized only for operations that request it.
    physical_schema: OnceLock<SchemaRef>,
    /// Logical and physical schemas without partition columns, initialized together on first use.
    data_schemas_without_partition_columns: OnceLock<FilteredDataSchemas>,
    check_constraints: OnceLock<Vec<CheckConstraint>>,
    column_mapping_mode: ColumnMappingMode,
    table_root: Url,
    version: Version,
}

impl PartialEq for TableConfiguration {
    fn eq(&self, other: &Self) -> bool {
        // Derived caches do not affect equality, regardless of whether they are initialized.
        let Self {
            metadata,
            protocol,
            logical_schema,
            has_column_with_default,
            physical_schema: _,
            data_schemas_without_partition_columns: _,
            check_constraints: _,
            column_mapping_mode,
            table_root,
            version,
        } = self;
        metadata == &other.metadata
            && protocol == &other.protocol
            && logical_schema == &other.logical_schema
            && has_column_with_default == &other.has_column_with_default
            && column_mapping_mode == &other.column_mapping_mode
            && table_root == &other.table_root
            && version == &other.version
    }
}

impl Eq for TableConfiguration {}

impl TableConfiguration {
    /// Constructs a [`TableConfiguration`] for a table located in `table_root` at `version`.
    /// This validates that the [`Metadata`] and [`Protocol`] are compatible with one another
    /// and that the kernel supports reading from this table.
    ///
    /// Note: This only returns successfully if kernel supports reading the table. It's important
    /// to do this validation in `try_new` because all table accesses must first construct
    /// the [`TableConfiguration`]. This ensures that developers never forget to check that kernel
    /// supports reading the table, and that all table accesses are legal.
    ///
    /// Note: In the future, we will perform stricter checks on the set of reader and writer
    /// features. In particular, we will check that:
    ///     - Non-legacy features must appear in both reader features and writer features lists. If
    ///       such a feature is present, the reader version and writer version must be 3, and 5
    ///       respectively.
    ///     - Legacy reader features occur when the reader version is 3, but the writer version is
    ///       either 5 or 6. In this case, the writer feature list must be empty.
    ///     - Column mapping is the only legacy feature present in kernel. No future delta versions
    ///       will introduce new legacy features.
    /// See: <https://github.com/delta-io/delta-kernel-rs/issues/650>
    #[internal_api]
    pub(crate) fn try_new(
        metadata: Metadata,
        protocol: Protocol,
        table_root: Url,
        version: Version,
    ) -> Result<Self> {
        let logical_schema = Arc::new(metadata.parse_schema()?);
        Self::try_new_inner(metadata, protocol, table_root, version, logical_schema)
    }

    /// Like [`try_new`](Self::try_new), but reuses `base`'s protocol, table root, and version
    /// and takes a pre-parsed `logical_schema`.
    pub(crate) fn try_new_with_schema(
        base: &Self,
        metadata: Metadata,
        logical_schema: SchemaRef,
    ) -> Result<Self> {
        Self::try_new_inner(
            metadata,
            base.protocol.clone(),
            base.table_root.clone(),
            base.version,
            logical_schema,
        )
    }

    fn try_new_inner(
        metadata: Metadata,
        protocol: Protocol,
        table_root: Url,
        version: Version,
        logical_schema: SchemaRef,
    ) -> Result<Self> {
        let properties = metadata.table_properties();
        let column_mapping_mode = if column_mapping_read_supported(&protocol) {
            column_mapping_mode(&protocol, properties.get(&COLUMN_MAPPING_MODE_PROPERTY)?)
        } else {
            ColumnMappingMode::None
        };

        MakePhysical::validate_read_column_mapping(column_mapping_mode, &logical_schema)?;

        let mut table_config = Self {
            logical_schema,
            has_column_with_default: false,
            physical_schema: OnceLock::new(),
            data_schemas_without_partition_columns: OnceLock::new(),
            metadata,
            protocol,
            check_constraints: OnceLock::new(),
            column_mapping_mode,
            table_root,
            version,
        };

        validate_partition_columns(&table_config.metadata, &table_config.logical_schema)?;

        // Validate schema against protocol features now that we have a TC instance.
        validate_timestamp_ntz_feature_support(&table_config)?;
        validate_variant_type_feature_support(&table_config)?;
        validate_file_type_feature_support(&table_config)?;
        validate_collations_feature_support(&table_config)?;
        // Reject corrupt column-default metadata (a non-string `CURRENT_DEFAULT`, or a non-`NULL`
        // default on a Variant column) and retain whether the validated schema declares any column
        // defaults.
        table_config.has_column_with_default =
            validate_column_defaults_metadata(&table_config.logical_schema)?;
        // Reject tables with geo-typed columns that don't declare the `geospatial` feature.
        #[cfg(feature = "geo-type-in-dev")]
        validate_geospatial_feature_support(&table_config)?;

        Ok(table_config)
    }

    pub(crate) fn try_new_from(
        table_configuration: &Self,
        new_metadata: Option<Metadata>,
        new_protocol: Option<Protocol>,
        new_version: Version,
    ) -> Result<Self> {
        // simplest case: no new P/M, just return the existing table configuration with new version
        if new_metadata.is_none() && new_protocol.is_none() {
            return Ok(table_configuration.clone_at_version(new_version));
        }

        // note that while we could pick apart the protocol/metadata updates and validate them
        // individually, instead we just re-parse so that we can recycle the try_new validation
        // (instead of duplicating it here).
        Self::try_new(
            new_metadata.unwrap_or_else(|| table_configuration.metadata.clone()),
            new_protocol.unwrap_or_else(|| table_configuration.protocol.clone()),
            table_configuration.table_root.clone(),
            new_version,
        )
    }

    /// Returns a copy of this configuration with only its version changed.
    pub(crate) fn clone_at_version(&self, version: Version) -> Self {
        Self {
            version,
            ..self.clone()
        }
    }

    /// Builds the structured statistics schemas for all indexed and extra-indexed columns.
    ///
    /// Scan construction and
    /// [`ScanBuilder::stats_output_schemas`](crate::scan::ScanBuilder::stats_output_schemas) use
    /// this for `all_struct` requests. It resolves the configured stats columns before building
    /// matching logical and physical output schemas.
    pub(crate) fn build_indexed_stats_output_schemas(
        &self,
        extra_indexed_columns: &[ColumnName],
        variant_min_max: bool,
        #[cfg(feature = "geo-type-in-dev")] geometry_min_max: bool,
    ) -> Result<Option<StatsOutputSchemas>> {
        let logical_data_schema = self.logical_schema_without_partition_columns();
        let logical_schema = self.logical_schema();
        let column_mapping_mode = self.column_mapping_mode();
        let mut resolved_extras = HashMap::new();
        let required_logical_columns: Vec<_> = extra_indexed_columns
            .iter()
            .filter(|column| {
                column
                    .path()
                    .first()
                    .is_some_and(|name| !self.logical_partition_columns().contains(name))
            })
            .filter_map(|logical_column| {
                get_any_level_column_physical_name(
                    &logical_schema,
                    logical_column,
                    column_mapping_mode,
                )
                .inspect_err(|e| {
                    warn!(
                        "Couldn't translate extra indexed stats column '{logical_column}' to a \
                         physical name: {e}; skipping"
                    );
                })
                .ok()
                .map(|physical_column| {
                    resolved_extras.insert(logical_column.clone(), physical_column);
                    logical_column.clone()
                })
            })
            .collect();

        let stats_columns = self
            .table_properties()
            .get(&DATA_SKIPPING_STATS_COLUMNS_PROPERTY)?;
        let logical_config = StatsConfig {
            data_skipping_stats_columns: stats_columns.as_deref(),
            data_skipping_num_indexed_cols: self
                .table_properties()
                .get(&DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY)?,
            ..Default::default()
        };
        let logical_columns = stats_column_names(
            &logical_data_schema,
            &logical_config,
            Some(&required_logical_columns),
        );

        let physical_columns = logical_columns
            .iter()
            .map(|logical_column| {
                resolved_extras
                    .get(logical_column)
                    .cloned()
                    .map(Ok)
                    .unwrap_or_else(|| {
                        get_any_level_column_physical_name(
                            &logical_schema,
                            logical_column,
                            column_mapping_mode,
                        )
                    })
            })
            .collect::<KernelResult<Vec<_>>>()?;

        self.build_stats_output_schemas_for_resolved_columns(
            &logical_columns,
            &physical_columns,
            variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max,
        )
        .map_err(Into::into)
    }

    /// Builds the structured statistics schemas for explicitly selected logical columns.
    ///
    /// Scan construction and
    /// [`ScanBuilder::stats_output_schemas`](crate::scan::ScanBuilder::stats_output_schemas) use
    /// this for `struct_columns` requests. It resolves physical names and builds both schemas with
    /// the same shape.
    pub(crate) fn build_selected_stats_output_schemas(
        &self,
        logical_columns: &[ColumnName],
        variant_min_max: bool,
        #[cfg(feature = "geo-type-in-dev")] geometry_min_max: bool,
    ) -> Result<Option<StatsOutputSchemas>> {
        if logical_columns.is_empty() {
            return Ok(None);
        }

        let logical_schema = self.logical_schema();
        let column_mapping_mode = self.column_mapping_mode();

        let physical_columns = logical_columns
            .iter()
            .map(|logical_column| {
                get_any_level_column_physical_name(
                    &logical_schema,
                    logical_column,
                    column_mapping_mode,
                )
                .map_err(|error| column_lookup_error(error, &logical_schema, logical_column, false))
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(self.build_stats_output_schemas_for_resolved_columns(
            logical_columns,
            &physical_columns,
            variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max,
        )?)
    }

    /// Adds to `schemas` the min/max bounds of `collation_stats`, which names logical columns by
    /// collation identifier.
    pub(crate) fn add_collation_stats_output(
        &self,
        schemas: StatsOutputSchemas,
        collation_stats: &BTreeMap<String, Vec<ColumnName>>,
    ) -> KernelResult<StatsOutputSchemas> {
        if collation_stats.is_empty() {
            return Ok(schemas);
        }
        let logical_field = collation_stats_field(
            &self.logical_schema_without_partition_columns(),
            collation_stats,
        )?;
        // Scan construction warns about the columns that cannot be resolved.
        let physical_field = collation_stats_field(
            &self.physical_data_schema_without_partition_columns(),
            &self.physical_collation_stats(collation_stats, false),
        )?;
        StatsOutputSchemas::try_new(
            Arc::new(schemas.logical.add(logical_field)?),
            Arc::new(schemas.physical.add(physical_field)?),
        )
    }

    /// Resolves the columns of each collation in `collation_stats` to physical names, as
    /// [`Self::resolve_physical_columns`] does.
    pub(crate) fn physical_collation_stats(
        &self,
        collation_stats: &BTreeMap<String, Vec<ColumnName>>,
        warn_on_error: bool,
    ) -> BTreeMap<String, Vec<ColumnName>> {
        collation_stats
            .iter()
            .map(|(collation, columns)| {
                let columns = self.resolve_physical_columns(columns, warn_on_error);
                (collation.clone(), columns)
            })
            .collect()
    }

    /// Resolves logical column names to physical names, omitting those that cannot be resolved
    /// and warning about each if `warn_on_error`.
    pub(crate) fn resolve_physical_columns(
        &self,
        logical: &[ColumnName],
        warn_on_error: bool,
    ) -> Vec<ColumnName> {
        let logical_schema = self.logical_schema();
        let column_mapping_mode = self.column_mapping_mode();
        logical
            .iter()
            .filter_map(|col| {
                get_any_level_column_physical_name(&logical_schema, col, column_mapping_mode)
                    .inspect_err(|e| {
                        if warn_on_error {
                            warn!("Failed to resolve physical name for stats column {col}: {e}");
                        }
                    })
                    .ok()
            })
            .collect()
    }

    fn build_stats_output_schemas_for_resolved_columns(
        &self,
        logical_columns: &[ColumnName],
        physical_columns: &[ColumnName],
        variant_min_max: bool,
        #[cfg(feature = "geo-type-in-dev")] geometry_min_max: bool,
    ) -> KernelResult<Option<StatsOutputSchemas>> {
        let logical = build_stats_schema_for_columns(
            &self.logical_schema_without_partition_columns(),
            logical_columns,
            variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max,
        )?;
        // `expected_stats_schema` emits `nullCount` only when a data column is selected.
        if logical.field(NULL_COUNT).is_none() {
            return Ok(None);
        }

        let physical = build_stats_schema_for_columns(
            &self.physical_data_schema_without_partition_columns(),
            physical_columns,
            variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max,
        )?;

        Ok(Some(StatsOutputSchemas::try_new(logical, physical)?))
    }

    /// Returns a [`StatsSchemaBuilder`] for this table's expected file statistics schema, with
    /// every option at its default. See [`StatsSchemaBuilder::build`] for the schema.
    pub(crate) fn stats_schema_builder(&self) -> StatsSchemaBuilder<'_> {
        StatsSchemaBuilder {
            table_configuration: self,
            required_physical_columns: None,
            requested_physical_columns: None,
            variant_min_max: false,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: false,
            collation_stats: None,
        }
    }

    /// Returns the list of physical column names that should have statistics collected.
    ///
    /// Partition columns are excluded first (their values are already in the Add action's
    /// `partitionValues` field). Among the remaining columns, if `required_columns` is `Some`,
    /// those columns are always included regardless of `dataSkippingNumIndexedCols` or
    /// `dataSkippingStatsColumns` settings (e.g. clustering columns).
    pub(crate) fn physical_stats_column_names(
        &self,
        required_columns: Option<&[ColumnName]>,
    ) -> Result<Vec<ColumnName>> {
        let physical_stats_columns = self.required_physical_stats_columns()?;
        let config = StatsConfig {
            data_skipping_stats_columns: physical_stats_columns.as_deref(),
            data_skipping_num_indexed_cols: self
                .table_properties()
                .get(&DATA_SKIPPING_NUM_INDEXED_COLS_PROPERTY)?,
            ..Default::default()
        };
        Ok(stats_column_names(
            &self.physical_data_schema_without_partition_columns(),
            &config,
            required_columns,
        ))
    }

    /// Stats-column set for `DataSkippingFilter`'s predicate-rewrite gate. The gate tests
    /// every column reference in the rewritten predicate against this set; every data-skipping
    /// call site shares this entry point so their gate input stays in lockstep.
    ///
    /// It leaves out the `file` sub-fields without min/max statistics whose type the gate would
    /// still treat as having them, so predicates on them skip no files. The gate decides min/max
    /// eligibility by the compared value's type with [`is_skipping_eligible_datatype`], and this
    /// set uses the same check: `checksum` is a string, so it is left out; `inline` is binary,
    /// which the gate already treats as having no min/max, so it stays and its `nullCount` is used.
    /// Leaving `checksum` out also gives up `IS NULL` skipping on it, though its `nullCount` is
    /// collected.
    pub(crate) fn physical_stats_columns_set(
        &self,
        required_columns: Option<&[ColumnName]>,
    ) -> Result<HashSet<ColumnName>> {
        // TODO(#3608): track null-count eligibility apart from min/max, so `checksum` keeps
        // `IS NULL` skipping.
        let schema = self.physical_data_schema_without_partition_columns();
        let lacks_min_max_of_its_type = |col: &ColumnName| {
            schema.fields_of_path(col).is_ok_and(|path| {
                is_null_count_only_file_sub_field(&path)
                    && path.last().is_some_and(|leaf| {
                        matches!(leaf.data_type(), DataType::Primitive(ptype)
                            if is_skipping_eligible_datatype(ptype))
                    })
            })
        };
        Ok(self
            .physical_stats_column_names(required_columns)?
            .into_iter()
            .filter(|col| !lacks_min_max_of_its_type(col))
            .collect())
    }

    /// Returns the physical partition schema for `partitionValues_parsed`.
    ///
    /// Field names are physical column names (respecting column mapping mode),
    /// and field types are the actual partition column data types with their original nullability.
    /// Returns `None` if the table has no partition columns.
    pub(crate) fn build_partition_values_parsed_schema(&self) -> Option<SchemaRef> {
        if self.logical_partition_columns().is_empty() {
            return None;
        }
        let partition_fields: Vec<StructField> = self
            .physical_partition_fields()
            .map(|(field, physical_name)| {
                StructField::new(
                    physical_name.to_owned(),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect();
        Some(Arc::new(StructType::new_unchecked(partition_fields)))
    }

    /// Typed physical partition schema for `DataSkippingFilter`, narrowed to the partition
    /// columns referenced by `predicate_refs` (physical leaf names) with every field forced
    /// nullable.
    ///
    /// Returns `None` when the table has no partition columns or the predicate references none;
    /// the filter then treats partitions as unavailable and folds partition predicates to
    /// keep-all. Every retained field is nullable because a `MapToStruct` over `partitionValues`
    /// yields null for a missing key or the protocol's empty-string-is-null rule, which a
    /// non-nullable field would reject.
    pub(crate) fn predicate_partition_schema(
        &self,
        predicate_refs: &[ColumnName],
    ) -> Option<SchemaRef> {
        let referenced: HashSet<&str> = predicate_refs
            .iter()
            .filter_map(|c| match c.path() {
                [name] => Some(name.as_str()),
                _ => None,
            })
            .collect();
        let nullable_fields: Vec<StructField> = self
            .build_partition_values_parsed_schema()?
            .fields()
            .filter(|f| referenced.contains(f.name().as_str()))
            .map(|f| StructField::nullable(f.name(), f.data_type().clone()))
            .collect();
        (!nullable_fields.is_empty()).then(|| Arc::new(StructType::new_unchecked(nullable_fields)))
    }

    /// Returns the logical schema excluding partition columns.
    pub(crate) fn logical_schema_without_partition_columns(&self) -> SchemaRef {
        self.data_schemas_without_partition_columns()
            .logical
            .clone()
    }

    /// Returns the physical data schema excluding partition columns.
    pub(crate) fn physical_data_schema_without_partition_columns(&self) -> SchemaRef {
        self.data_schemas_without_partition_columns()
            .physical
            .clone()
    }

    fn data_schemas_without_partition_columns(&self) -> &FilteredDataSchemas {
        self.data_schemas_without_partition_columns.get_or_init(|| {
            let physical_schema = self.physical_schema();
            let partition_columns: HashSet<&str> = self
                .metadata
                .partition_columns()
                .iter()
                .map(String::as_str)
                .collect();
            if partition_columns.is_empty() {
                return FilteredDataSchemas {
                    logical: self.logical_schema.clone(),
                    physical: physical_schema,
                };
            }
            // Partition columns use logical names; translate them before filtering physical fields.
            let physical_partition_columns: HashSet<_> = partition_columns
                .iter()
                .filter_map(|name| self.logical_schema.field(name))
                .map(|field| field.physical_name(self.column_mapping_mode))
                .collect();
            FilteredDataSchemas {
                logical: Arc::new(self.logical_schema.share_selected_fields(|field| {
                    !partition_columns.contains(field.name().as_str())
                })),
                physical: Arc::new(physical_schema.share_selected_fields(|field| {
                    !physical_partition_columns.contains(field.name().as_str())
                })),
            }
        })
    }

    /// Translates `delta.dataSkippingStatsColumns` entries to physical column names.
    ///
    /// Returns `None` if the table property is not set. Entries that cannot be resolved
    /// (e.g. non-existent columns) are silently skipped with a warning.
    fn required_physical_stats_columns(&self) -> Result<Option<Vec<ColumnName>>> {
        Ok(self
            .table_properties()
            .get(&DATA_SKIPPING_STATS_COLUMNS_PROPERTY)?
            .as_ref()
            .map(|cols| {
                let logical_schema = self.logical_schema_without_partition_columns();
                let mode = self.column_mapping_mode();
                cols.iter()
                    .filter_map(|col| {
                        get_any_level_column_physical_name(&logical_schema, col, mode)
                            // Theoretically this should always resolve — if it doesn't,
                            // the user specified a non-existent column in
                            // delta.dataSkippingStatsColumns, which is safe to ignore.
                            .inspect_err(|e| {
                                warn!(
                                    "Couldn't translate dataSkippingStatsColumns entry '{col}' \
                                     to physical name: {e}; skipping"
                                );
                            })
                            .ok()
                    })
                    .collect()
            }))
    }

    /// The [`Metadata`] for this table at this version.
    #[internal_api]
    pub(crate) fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// The [`Protocol`] of this table at this version.
    #[allow(unused)]
    #[internal_api]
    pub(crate) fn protocol(&self) -> &Protocol {
        &self.protocol
    }

    /// The logical schema ([`SchemaRef`]) of this table at this version.
    #[internal_api]
    pub(crate) fn logical_schema(&self) -> SchemaRef {
        self.logical_schema.clone()
    }

    /// Borrows this table's logical schema, tied to `&self` (no `Arc` clone).
    ///
    /// Use this over [`logical_schema`](Self::logical_schema) when callers need to derive
    /// `&self`-bound borrows from the schema (e.g. `&DataType` of a field).
    pub(crate) fn logical_schema_ref(&self) -> &SchemaRef {
        &self.logical_schema
    }

    /// Whether any field in the logical schema declares a column default.
    ///
    /// This includes nested fields and is independent of the `allowColumnDefaults` feature.
    pub(crate) fn has_column_with_default(&self) -> bool {
        self.has_column_with_default
    }

    /// Whether the table's metadata configuration declares at least one CHECK constraint.
    pub(crate) fn has_check_constraints(&self) -> bool {
        !self.check_constraints().is_empty()
    }

    pub(crate) fn check_constraints(&self) -> &[CheckConstraint] {
        self.check_constraints
            .get_or_init(|| check_constraints(self.metadata.configuration()))
    }

    /// Returns whether the protocol declares stable or preview collation support.
    pub(crate) fn has_collations_feature(&self) -> bool {
        self.protocol.has_table_feature(&TableFeature::Collations)
            || self
                .protocol
                .has_table_feature(&TableFeature::CollationsPreview)
    }

    /// Returns `true` if the schema has generation expressions.
    ///
    /// Only top-level columns can be generated columns, so nested fields are ignored.
    pub(crate) fn has_generation_expressions(&self) -> bool {
        self.logical_schema.fields().any(|field| {
            field
                .get_config_value(&ColumnMetadataKey::GenerationExpression)
                .is_some()
        })
    }

    /// The table's [`GeneratedColumn`]s at this version, in schema order. Empty when no top-level
    /// column declares a generation expression or the protocol doesn't support the
    /// `generatedColumns` writer feature.
    ///
    /// # Errors
    ///
    /// Returns a schema error if a generated column's `delta.generationExpression` metadata is not
    /// a string.
    pub(crate) fn generated_columns(&self) -> KernelResult<Vec<GeneratedColumn>> {
        if !self.is_feature_supported(&TableFeature::GeneratedColumns) {
            return Ok(Vec::new());
        }
        collect_generated_columns(&self.logical_schema)
    }

    /// The physical schema ([`SchemaRef`]) of this table at this version.
    ///
    /// When column mapping is disabled, this is identical to
    /// [`logical_schema`](Self::logical_schema). Otherwise, field names are replaced with
    /// physical column names derived from column mapping metadata.
    #[internal_api]
    pub(crate) fn physical_schema(&self) -> SchemaRef {
        self.physical_schema
            .get_or_init(|| {
                Arc::new(
                    self.logical_schema
                        .make_validated_physical(self.column_mapping_mode),
                )
            })
            .clone()
    }

    /// Whether partition column values must be materialized into data files.
    /// Returns true when:
    ///   * The [`MaterializePartitionColumns`] writer feature is enabled, or
    ///   * [`IcebergCompatV2`] or [`IcebergCompatV3`] is enabled
    ///
    /// [`MaterializePartitionColumns`]: crate::table_features::TableFeature::MaterializePartitionColumns
    /// [`IcebergCompatV2`]: crate::table_features::TableFeature::IcebergCompatV2
    /// [`IcebergCompatV3`]: crate::table_features::TableFeature::IcebergCompatV3
    pub(crate) fn should_materialize_partition_columns(&self) -> Result<bool> {
        // TODO(#1125): add IcebergCompatV1 here when it is supported.
        Ok(
            self.is_feature_enabled(&TableFeature::MaterializePartitionColumns)?
                || self.is_feature_enabled(&TableFeature::IcebergCompatV2)?
                || self.is_feature_enabled(&TableFeature::IcebergCompatV3)?,
        )
    }

    /// The physical schema for writing data files.
    ///
    /// When [`should_materialize_partition_columns`] is true, returns the full physical schema
    /// (partition columns are materialized in data files). Otherwise, returns the physical
    /// schema with partition columns excluded. Void columns are always stripped from the
    /// returned schema, since they are never written to Parquet.
    ///
    /// [`should_materialize_partition_columns`]: Self::should_materialize_partition_columns
    pub(crate) fn physical_write_schema(&self) -> Result<SchemaRef> {
        let with_partition_cols = if self.should_materialize_partition_columns()? {
            self.physical_schema()
        } else {
            self.physical_data_schema_without_partition_columns()
        };
        Ok(strip_void_from_schema(with_partition_cols))
    }

    /// Returns the table properties at this version.
    #[internal_api]
    pub(crate) fn table_properties(&self) -> &TableProperties {
        self.metadata.table_properties()
    }

    /// Whether this table is catalog-managed (has the CatalogManaged or CatalogOwnedPreview
    /// table feature).
    #[internal_api]
    pub(crate) fn is_catalog_managed(&self) -> bool {
        self.is_feature_supported(&TableFeature::CatalogManaged)
            || self.is_feature_supported(&TableFeature::CatalogOwnedPreview)
    }

    /// The [`ColumnMappingMode`] for this table at this version.
    #[internal_api]
    pub(crate) fn column_mapping_mode(&self) -> ColumnMappingMode {
        self.column_mapping_mode
    }

    /// The logical partition columns of this table (empty if unpartitioned).
    #[internal_api]
    pub(crate) fn logical_partition_columns(&self) -> &[String] {
        self.metadata().partition_columns()
    }

    /// The physical partition columns of this table (empty if unpartitioned).
    pub(crate) fn physical_partition_columns(&self) -> impl Iterator<Item = String> + '_ {
        self.physical_partition_fields()
            .map(|(_, physical_name)| physical_name.to_owned())
    }

    /// The [`Url`] of the table this [`TableConfiguration`] belongs to
    #[internal_api]
    pub(crate) fn table_root(&self) -> &Url {
        &self.table_root
    }

    /// Table root for normalizing paths. `Some` iff adaptiveMetadata is enabled.
    pub(crate) fn dv_normalization_root(&self) -> Option<Url> {
        self.is_feature_supported(&TableFeature::AdaptiveMetadataPreview)
            .then(|| self.table_root.clone())
    }

    /// The [`Version`] which this [`TableConfiguration`] belongs to.
    #[internal_api]
    pub(crate) fn version(&self) -> Version {
        self.version
    }

    // TODO(#3020): Unify scan-state schema construction and write-context serialization to call
    // this.
    fn physical_partition_fields(&self) -> impl Iterator<Item = (&StructField, &str)> + '_ {
        let column_mapping_mode = self.column_mapping_mode();
        self.logical_partition_columns()
            .iter()
            .filter_map(move |name| {
                // SAFETY: Construction already validates that every partition column exists in
                // the schema. Keep this iterator infallible for a simpler return type, with a
                // defensive warning if the invariant is violated.
                let field = self.logical_schema.field(name);
                if field.is_none() {
                    warn!("Partition column '{name}' not found in table schema");
                }
                field.map(|field| (field, field.physical_name(column_mapping_mode)))
            })
    }

    /// Validates that all feature requirements for a given feature are satisfied.
    fn validate_feature_requirements(
        &self,
        feature: &TableFeature,
        validate_enabled: bool,
    ) -> Result<()> {
        for req in feature.info().feature_requirements {
            match req {
                FeatureRequirement::Supported(dep) => {
                    require!(
                        self.is_feature_supported(dep),
                        Error::Kernel(KernelError::invalid_protocol(format!(
                            "Feature '{feature}' requires '{dep}' to be supported"
                        )))
                    );
                }
                FeatureRequirement::Enabled(_) | FeatureRequirement::NotEnabled(_)
                    if !validate_enabled => {}
                FeatureRequirement::Enabled(dep) => {
                    if *feature == TableFeature::AdaptiveMetadataPreview
                        && *dep == TableFeature::ColumnMapping
                        && self.is_feature_supported(dep)
                        && !self.is_feature_enabled(dep)?
                        && let Some(mode) =
                            self.metadata.configuration().get_raw(COLUMN_MAPPING_MODE)
                    {
                        // The dependency check runs before the preview feature's id-mode
                        // check. Preserve the stored spelling when reporting a disabled mode.
                        return Err(DeltaError::adaptive_metadata_mapping_mode(
                            mode,
                            Some(Box::new(KernelError::invalid_protocol(format!(
                                "Feature '{feature}' requires '{dep}' to be enabled"
                            )))),
                        )
                        .into());
                    }
                    require!(
                        self.is_feature_enabled(dep)?,
                        Error::Kernel(KernelError::invalid_protocol(format!(
                            "Feature '{feature}' requires '{dep}' to be enabled"
                        )))
                    );
                }
                FeatureRequirement::NotSupported(dep) => {
                    require!(
                        !self.is_feature_supported(dep),
                        Error::Kernel(KernelError::invalid_protocol(format!(
                            "Feature '{feature}' requires '{dep}' to not be supported"
                        )))
                    );
                }
                FeatureRequirement::NotEnabled(dep) => {
                    require!(
                        !self.is_feature_enabled(dep)?,
                        Error::Kernel(KernelError::invalid_protocol(format!(
                            "Feature '{feature}' requires '{dep}' to not be enabled"
                        )))
                    );
                }
                FeatureRequirement::Custom(check) => {
                    check(feature, &self.protocol, self.table_properties())?;
                }
            }
        }
        Ok(())
    }

    /// Checks that kernel supports a feature for the given operation.
    /// Returns an error if the feature is unknown, not supported, or fails validation.
    fn check_feature_support(
        &self,
        feature: &TableFeature,
        operation: Operation,
        validate_enabled: bool,
    ) -> Result<()> {
        let info = feature.info();
        match &info.kernel_support {
            KernelSupport::Supported => {}
            KernelSupport::NotSupported => {
                return Err(Error::Kernel(KernelError::unsupported(format!(
                    "Feature '{feature}' is not supported"
                ))));
            }
            KernelSupport::Custom(check) => {
                check(&self.protocol, self.table_properties(), operation)?;
            }
            KernelSupport::SnapshotLoadOnly => snapshot_load_only(feature, operation)?,
        };
        self.validate_feature_requirements(feature, validate_enabled)
    }

    /// Returns all reader features enabled for this table based on protocol version.
    /// For table features protocol (v3), returns the explicit reader_features list.
    /// For legacy protocol (v1-2), infers features from the version number.
    fn get_enabled_reader_features(&self) -> Vec<TableFeature> {
        extract_enabled_reader_features(&self.protocol)
    }

    /// Returns all writer features enabled for this table based on protocol version.
    /// For table features protocol (v7), returns the explicit writer_features list.
    /// For legacy protocol (v1-6), infers features from the version number.
    fn get_enabled_writer_features(&self) -> Vec<TableFeature> {
        match self.protocol.min_writer_version() {
            TABLE_FEATURES_MIN_WRITER_VERSION => {
                // Table features writer: use explicit writer_features list
                self.protocol
                    .writer_features()
                    .map(|f| f.to_vec())
                    .unwrap_or_default()
            }
            v if (1..=6).contains(&v) => {
                // Legacy writer: infer features from version
                LEGACY_WRITER_FEATURES
                    .iter()
                    .filter(|f| f.is_valid_for_legacy_writer(v))
                    .cloned()
                    .collect()
            }
            _ => Vec::new(),
        }
    }

    /// Returns `Ok` if the kernel supports the given operation on this table. This checks that
    /// the protocol's features are all supported for the requested operation type.
    ///
    /// - For `SnapshotLoad`, `Scan` and `Cdf`: checks reader version and reader features
    /// - For `Write` operations: checks writer version and writer features
    #[internal_api]
    pub(crate) fn ensure_operation_supported(&self, operation: Operation) -> Result<()> {
        match operation {
            Operation::SnapshotLoad | Operation::Scan | Operation::Cdf => {
                self.ensure_read_supported(operation)?;
            }
            Operation::Write => self.ensure_write_supported()?,
        }
        if matches!(operation, Operation::Scan | Operation::Cdf) {
            self.validate_iceberg_compat(IcebergCompatValidationContext::TableConfiguration)?;
        }
        Ok(())
    }

    /// Ensures Kernel supports both scanning and writing this table.
    pub(crate) fn ensure_read_write_supported(&self) -> Result<()> {
        self.ensure_operation_supported(Operation::Scan)?;
        self.ensure_operation_supported(Operation::Write)
    }

    /// Returns an error if the table has a feature the kernel can only load. Metadata reads and
    /// log maintenance call this because they don't go through the scan and write checks.
    pub(crate) fn ensure_no_load_only_features(&self) -> KernelResult<()> {
        let mut features = self
            .get_enabled_writer_features()
            .into_iter()
            .chain(self.get_enabled_reader_features());
        match features.find(TableFeature::is_load_only) {
            Some(feature) => Err(KernelError::unsupported(format!(
                "Feature '{feature}' is not supported"
            ))),
            None => Ok(()),
        }
    }

    fn validate_iceberg_compat(&self, context: IcebergCompatValidationContext) -> Result<()> {
        for validator in [
            &V2_VALIDATOR,
            &V3_VALIDATOR,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            &V4_VALIDATOR,
        ] {
            validate_iceberg_compat_if_needed(self, validator, context)?;
        }
        Ok(())
    }

    /// Internal helper for read operations (Scan, Cdf, SnapshotLoad)
    fn ensure_read_supported(&self, operation: Operation) -> Result<()> {
        check_reader_version_range(&self.protocol)?;

        // Check all enabled reader features have kernel support
        for feature in self.get_enabled_reader_features() {
            self.check_feature_support(&feature, operation, true)?;
        }

        Ok(())
    }

    /// Internal helper for write operations
    pub(crate) fn ensure_write_supported(&self) -> Result<()> {
        self.ensure_write_supported_inner(true)?;
        self.validate_iceberg_compat(IcebergCompatValidationContext::Write)?;
        Ok(())
    }

    pub(crate) fn ensure_property_update_supported(&self) -> Result<()> {
        self.ensure_write_supported_inner(false)
    }

    fn ensure_write_supported_inner(&self, validate_enabled: bool) -> Result<()> {
        // Version check: kernel supports writer versions
        // MIN_VALID_RW_VERSION..=MAX_VALID_WRITER_VERSION
        require!(
            self.protocol.min_writer_version() >= MIN_VALID_RW_VERSION,
            Error::Kernel(KernelError::InvalidProtocol(format!(
                "min_writer_version must be >= {MIN_VALID_RW_VERSION}, got {}",
                self.protocol.min_writer_version()
            )))
        );
        // Version check: kernel supports writer versions 1..=MAX_VALID_WRITER_VERSION
        if self.protocol.min_writer_version() > MAX_VALID_WRITER_VERSION {
            return Err(Error::Kernel(KernelError::unsupported(format!(
                "Unsupported minimum writer version {}",
                self.protocol.min_writer_version()
            ))));
        }

        // Check all enabled writer features have kernel support
        // TODO(#3769): This validates requirements of supported-but-not-enabled features too,
        // which is stricter than the protocol.
        for feature in self.get_enabled_writer_features() {
            self.check_feature_support(&feature, Operation::Write, validate_enabled)?;
        }

        // The protocol allows CHECK constraints only on tables that support the `checkConstraints`
        // writer feature.
        require!(
            self.is_feature_supported(&TableFeature::CheckConstraints)
                || !self.has_check_constraints(),
            Error::Kernel(KernelError::invalid_protocol(
                "Table contains CHECK constraints but does not support the 'checkConstraints' \
                 writer feature",
            ))
        );

        // Run discovery to assert that every generated column's expression is a string, because
        // connectors receive it as SQL text. A non-string expression fails discovery with a schema
        // error and blocks the write.
        self.generated_columns()?;

        // Schema-dependent validation for Invariants (can't be in FeatureInfo)
        // TODO: Better story for schema validation for Invariants and other features
        if self.is_feature_supported(&TableFeature::Invariants)
            && schema_has_invariants(self.logical_schema.as_ref())
        {
            return Err(Error::Kernel(KernelError::unsupported(
                "Column invariants are not yet supported",
            )));
        }

        Ok(())
    }

    /// Returns information about in-commit timestamp enablement state.
    ///
    /// Returns an error if only one of the enablement properties is present, as this indicates
    /// an inconsistent state.
    #[allow(unused)]
    pub(crate) fn in_commit_timestamp_enablement(&self) -> Result<InCommitTimestampEnablement> {
        if !self.is_feature_enabled(&TableFeature::InCommitTimestamp)? {
            return Ok(InCommitTimestampEnablement::NotEnabled);
        }

        let enablement_version = self
            .table_properties()
            .get(&IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION_PROPERTY)?;
        let enablement_timestamp = self
            .table_properties()
            .get(&IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP_PROPERTY)?;

        match (enablement_version, enablement_timestamp) {
            (Some(version), Some(timestamp)) => Ok(InCommitTimestampEnablement::Enabled {
                enablement: Some((version, timestamp)),
            }),
            (Some(_), None) => Err(KernelError::generic(
                "In-commit timestamp enabled, but enablement timestamp is missing",
            )
            .into()),
            (None, Some(_)) => Err(KernelError::generic(
                "In-commit timestamp enabled, but enablement version is missing",
            )
            .into()),
            // If InCommitTimestamps was enabled at the beginning of the table's history,
            // it may have an empty enablement version and timestamp
            (None, None) => Ok(InCommitTimestampEnablement::Enabled { enablement: None }),
        }
    }

    /// Returns `true` if row tracking is suspended for this table.
    ///
    /// Row tracking is suspended when the `delta.rowTrackingSuspended` table property is set to
    /// `true`. Note that:
    /// - Row tracking can be _supported_ and _suspended_ at the same time.
    /// - Row tracking cannot be _enabled_ while _suspended_.
    pub(crate) fn is_row_tracking_suspended(&self) -> Result<bool> {
        self.table_properties()
            .get_effective(&ROW_TRACKING_SUSPENDED_PROPERTY)
    }

    /// Returns `true` if fresh Row IDs and fresh Row Commit Versions should be assigned for
    /// this table.
    ///
    /// Fresh Row IDs and fresh Row Commit Versions should be assigned when:
    /// - Row tracking is supported
    /// - Row tracking is not suspended
    pub(crate) fn should_assign_fresh_row_tracking_metadata(&self) -> Result<bool> {
        Ok(self.is_feature_supported(&TableFeature::RowTracking)
            && !self.is_row_tracking_suspended()?)
    }

    /// Returns true if the protocol uses legacy reader version (< 3)
    #[allow(dead_code)]
    fn is_legacy_reader_version(&self) -> bool {
        self.protocol.min_reader_version() < TABLE_FEATURES_MIN_READER_VERSION
    }

    /// Returns true if the protocol uses legacy writer version (< 7)
    #[allow(dead_code)]
    fn is_legacy_writer_version(&self) -> bool {
        self.protocol.min_writer_version() < TABLE_FEATURES_MIN_WRITER_VERSION
    }

    /// Helper to check if a feature is present in a feature list.
    fn has_feature(features: Option<&[TableFeature]>, feature: &TableFeature) -> bool {
        features
            .map(|features| features.contains(feature))
            .unwrap_or(false)
    }

    /// Helper method to check if a feature is supported.
    /// This checks protocol versions and feature lists but does NOT check enablement properties.
    #[internal_api]
    pub(crate) fn is_feature_supported(&self, feature: &TableFeature) -> bool {
        let info = feature.info();
        let min_legacy_version = info.min_legacy_version.as_ref();
        let min_reader_version =
            min_legacy_version.map_or(TABLE_FEATURES_MIN_READER_VERSION, |v| v.reader);
        let min_writer_version =
            min_legacy_version.map_or(TABLE_FEATURES_MIN_WRITER_VERSION, |v| v.writer);
        match info.feature_type {
            FeatureType::WriterOnly => {
                if self.is_legacy_writer_version() {
                    // Legacy writer: protocol writer version meets minimum requirement
                    self.protocol.min_writer_version() >= min_writer_version
                } else {
                    // Table features writer: feature is in writer_features list
                    Self::has_feature(self.protocol.writer_features(), feature)
                }
            }
            FeatureType::ReaderWriter => {
                let reader_supported = if self.is_legacy_reader_version() {
                    // Legacy reader: protocol reader version meets minimum requirement
                    self.protocol.min_reader_version() >= min_reader_version
                } else {
                    // Reader-supported if the feature is in reader_features, or it is a legacy
                    // ReaderWriter feature (only ColumnMapping) whose minimum reader version is
                    // met. The second case stays compatible with tables a past delta-spark bug
                    // created with ReaderWriter features in writerFeatures only, absent from
                    // readerFeatures.
                    Self::has_feature(self.protocol.reader_features(), feature)
                        || feature.is_valid_for_legacy_reader(self.protocol.min_reader_version())
                };

                let writer_supported = if self.is_legacy_writer_version() {
                    // Legacy writer: protocol writer version meets minimum requirement
                    self.protocol.min_writer_version() >= min_writer_version
                } else {
                    // Table features writer: feature is in writer_features list
                    Self::has_feature(self.protocol.writer_features(), feature)
                };

                reader_supported && writer_supported
            }
            FeatureType::Unknown => Self::has_feature(self.protocol.writer_features(), feature),
        }
    }

    /// Generic method to check if a feature is enabled.
    ///
    /// A feature is enabled if:
    /// 1. It is supported in the protocol
    /// 2. The enablement check passes
    #[internal_api]
    pub(crate) fn is_feature_enabled(&self, feature: &TableFeature) -> Result<bool> {
        if !self.is_feature_supported(feature) {
            return Ok(false);
        }

        match feature.info().enablement_check {
            EnablementCheck::AlwaysIfSupported => Ok(true),
            EnablementCheck::EnabledIf(check_fn) => check_fn(self.table_properties()),
            EnablementCheck::EnabledIfSchema(check_fn) => Ok(check_fn(&self.logical_schema)),
        }
    }

    /// Returns true when the table requires every AddFile to carry a non-null
    /// `stats.numRecords`.
    pub(crate) fn requires_stats_num_records(&self) -> Result<bool> {
        Ok(self.is_feature_enabled(&TableFeature::IcebergCompatV2)?
            || self.is_feature_enabled(&TableFeature::IcebergCompatV3)?)
    }

    pub(crate) fn validate_feature_support_for_remove(&self) -> Result<()> {
        if self.is_feature_enabled(&TableFeature::IcebergCompatV3)? {
            return Err(KernelError::unsupported(
                "Remove actions are not yet supported on tables with icebergCompatV3 enabled",
            )
            .into());
        }
        Ok(())
    }
}

/// Logical and physical schemas with partition columns excluded.
#[derive(Debug, Clone)]
struct FilteredDataSchemas {
    logical: SchemaRef,
    physical: SchemaRef,
}

/// Builds the `statsWithCollation` field holding the min/max bounds of `collation_stats`, whose
/// columns are named as in `data_schema`. Returns `None` if no requested column records bounds.
fn collation_stats_field(
    data_schema: &StructType,
    collation_stats: &BTreeMap<String, Vec<ColumnName>>,
) -> KernelResult<Option<StructField>> {
    let mut collations = Vec::new();
    for (collation, columns) in collation_stats {
        let columns: Vec<_> = columns
            .iter()
            .filter(|column| {
                data_schema.fields_of_path(column).is_ok_and(|fields| {
                    !fields
                        .iter()
                        .any(|field| matches!(field.data_type(), DataType::File(_)))
                        && fields
                            .last()
                            .is_some_and(|field| field.data_type() == &DataType::STRING)
                })
            })
            .cloned()
            .collect();
        let bounds = build_stats_schema_for_columns(
            data_schema,
            &columns,
            false,
            #[cfg(feature = "geo-type-in-dev")]
            false,
        )?;
        let (Some(min), Some(max)) = (bounds.field(MIN_VALUES), bounds.field(MAX_VALUES)) else {
            continue;
        };
        let min_max = StructType::try_new([min.clone(), max.clone()])?;
        collations.push(StructField::nullable(collation, min_max));
    }
    if collations.is_empty() {
        return Ok(None);
    }
    let collations = StructType::try_new(collations)?;
    Ok(Some(StructField::nullable(COLLATION_STATS, collations)))
}

#[cfg(test)]
mod test {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use rstest::rstest;

    use super::{InCommitTimestampEnablement, StatsOutputSchemas, TableConfiguration};
    use crate::actions::{COLLATION_STATS, MAX_VALUES, MIN_VALUES, Metadata, Protocol};
    use crate::scan::state_info::StateInfo;
    use crate::scan::{PartitionValuesOptions, StatsOptions};
    use crate::schema::{
        ColumnMetadataKey, ColumnName, DataType, MetadataValue, SchemaRef, StructField,
        column_name, schema, schema_ref,
    };
    use crate::table_features::{
        ColumnMappingMode, FeatureType, Operation, TABLE_FEATURES_MIN_READER_VERSION,
        TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature,
    };
    use crate::table_properties::{
        APPEND_ONLY, DATA_SKIPPING_NUM_INDEXED_COLS, DATA_SKIPPING_STATS_COLUMNS,
        ENABLE_CHANGE_DATA_FEED, ENABLE_DELETION_VECTORS, ENABLE_ICEBERG_COMPAT_V1,
        ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3, ENABLE_ICEBERG_NATIVE_V4,
        ENABLE_IN_COMMIT_TIMESTAMPS, ENABLE_ROW_TRACKING, ENABLE_TYPE_WIDENING,
        ENABLE_VARIANT_SHREDDING, IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
        IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, ROW_TRACKING_SUSPENDED,
    };
    use crate::unit_test_utils::{
        MockProtocolBuilder, MockTableConfigurationBuilder, assert_kernel_error,
        assert_result_error_with_message, assert_schema_feature_validation,
        field_with_generation_expression, test_schema_flat, test_schema_flat_with_column_mapping,
        test_schema_nested, test_schema_nested_with_column_mapping, test_schema_with_array,
        test_schema_with_array_and_column_mapping, test_schema_with_map,
        test_schema_with_map_and_column_mapping,
    };
    use crate::{DeltaErrorCondition, Error, KernelError, KernelResult, Result};

    #[rstest]
    fn collations_feature_without_annotations_requires_only_domain_metadata_for_writes(
        #[values(TableFeature::Collations, TableFeature::CollationsPreview)] feature: TableFeature,
        #[values(false, true)] domain_metadata: bool,
    ) {
        let features =
            std::iter::once(feature).chain(domain_metadata.then_some(TableFeature::DomainMetadata));
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! { nullable "value": STRING })
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_writer_features(features)
                    .build(),
            )
            .build();
        config.ensure_operation_supported(Operation::Scan).unwrap();
        let write = config.ensure_operation_supported(Operation::Write);
        if domain_metadata {
            write.unwrap();
        } else {
            assert_result_error_with_message(write, "domainMetadata");
        }
    }

    #[rstest]
    #[case::stable(TableFeature::Collations)]
    #[case::preview(TableFeature::CollationsPreview)]
    fn collated_schema_requires_feature_on_snapshot_load(#[case] feature: TableFeature) {
        let annotated = schema! {
            (StructField::nullable("value", DataType::STRING).with_metadata([(
                ColumnMetadataKey::Collations.as_ref(),
                MetadataValue::Other(serde_json::json!({ "value": "test.ASCII_CI" })),
            )])),
        };
        assert_schema_feature_validation(
            &annotated,
            &schema! { nullable "value": STRING },
            &MockProtocolBuilder::new()
                .with_writer_features([feature])
                .build(),
            &MockProtocolBuilder::new().build(),
            &[],
            "requires the 'collations' or 'collations-preview' table feature",
        );
    }

    #[test]
    fn stats_output_schemas_allow_aligned_physical_names() {
        let logical = schema_ref! {
            nullable "minValues": { nullable "logical_name": LONG },
        };
        let physical = schema_ref! {
            nullable "minValues": { nullable "physical_name": LONG },
        };

        StatsOutputSchemas::try_new(logical, physical).unwrap();
    }

    #[rstest]
    #[case::different_shape(
        schema_ref! { nullable "minValues": { nullable "a": LONG } },
        schema_ref! { nullable "minValues": {} },
        "differ at"
    )]
    #[case::different_type(
        schema_ref! { nullable "minValues": { nullable "a": LONG } },
        schema_ref! { nullable "minValues": { nullable "a": STRING } },
        "different types"
    )]
    fn stats_output_schemas_require_aligned_shapes(
        #[case] logical: SchemaRef,
        #[case] physical: SchemaRef,
        #[case] error: &str,
    ) {
        assert_result_error_with_message(StatsOutputSchemas::try_new(logical, physical), error);
    }

    #[test]
    fn unpartitioned_schema_views_share_backing() {
        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "value": INTEGER,
                nullable "part": STRING,
            })
            .build();

        assert!(Arc::ptr_eq(
            &table_config.logical_schema,
            &table_config.logical_schema_without_partition_columns()
        ));
        assert!(Arc::ptr_eq(
            &table_config.physical_schema(),
            &table_config.physical_data_schema_without_partition_columns()
        ));
    }

    #[rstest]
    fn physical_schema_is_lazy_and_preserves_eager_output(
        #[values(
            ColumnMappingMode::None,
            ColumnMappingMode::Name,
            ColumnMappingMode::Id
        )]
        mode: ColumnMappingMode,
        #[values(false, true)] file_column: bool,
    ) {
        let schema = test_schema_nested_with_column_mapping();
        let schema = if file_column {
            let field = StructField {
                data_type: DataType::file_type(),
                ..schema.fields().next().unwrap().clone()
            };
            schema_ref! { (field) }
        } else {
            schema
        };
        let expected = schema.make_physical(mode).unwrap();
        let mut features = vec![TableFeature::ColumnMapping];
        if file_column {
            features.push(TableFeature::FileType);
        }
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(Some(mode))
            .with_protocol(MockProtocolBuilder::new().with_features(features).build())
            .build();
        let untouched = config.clone();
        assert!(config.physical_schema.get().is_none());
        config.ensure_operation_supported(Operation::Scan).unwrap();
        assert!(config.physical_schema.get().is_none());
        let physical = config.physical_schema();
        assert_eq!(*physical, expected);
        assert!(Arc::ptr_eq(&physical, &config.physical_schema()));
        assert!(untouched.physical_schema.get().is_none());
        assert_eq!(config, untouched);
    }

    #[rstest]
    fn partitioned_schema_views_remain_filtered(
        #[values(
            ColumnMappingMode::None,
            ColumnMappingMode::Name,
            ColumnMappingMode::Id
        )]
        mode: ColumnMappingMode,
    ) {
        let schema = test_schema_nested_with_column_mapping();
        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(schema.clone())
            .with_column_mapping(Some(mode))
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .with_partition_columns(["id"])
            .build();

        let expected_logical = schema.project(&["info"]).unwrap();
        assert_eq!(
            table_config.logical_schema_without_partition_columns(),
            expected_logical
        );
        assert_eq!(
            *table_config.physical_data_schema_without_partition_columns(),
            expected_logical.make_physical(mode).unwrap()
        );
    }

    #[rstest]
    fn scan_schema_reuse_matches_fallback_and_preserves_projection_laziness(
        #[values(
            ColumnMappingMode::None,
            ColumnMappingMode::Name,
            ColumnMappingMode::Id
        )]
        mode: ColumnMappingMode,
        #[values(false, true)] partitioned: bool,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_nested_with_column_mapping())
            .with_column_mapping(Some(mode))
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .with_partition_columns(if partitioned { vec!["id"] } else { vec![] })
            .build();
        let table_schema = config.logical_schema();
        let stats = StatsOptions::default();
        let partition_values = PartitionValuesOptions::default();
        let projected_schema = table_schema.project(&["info"]).unwrap();
        let projected = StateInfo::try_new(
            projected_schema.clone(),
            table_schema.clone(),
            &config,
            None,
            &stats,
            &partition_values,
            (),
        )
        .unwrap();
        assert!(config.physical_schema.get().is_none());
        assert!(
            config
                .data_schemas_without_partition_columns
                .get()
                .is_none()
        );
        assert_eq!(
            *projected.physical_schema,
            projected_schema.make_physical(mode).unwrap()
        );

        let fallback = StateInfo::try_new(
            Arc::new(table_schema.as_ref().clone()),
            table_schema.clone(),
            &config,
            None,
            &stats,
            &partition_values,
            (),
        )
        .unwrap();
        assert!(config.physical_schema.get().is_none());
        let reused = StateInfo::try_new(
            table_schema.clone(),
            table_schema,
            &config,
            None,
            &stats,
            &partition_values,
            (),
        )
        .unwrap();
        assert!(config.physical_schema.get().is_some());
        assert_eq!(reused.logical_schema, fallback.logical_schema);
        assert_eq!(reused.physical_schema, fallback.physical_schema);
        assert_eq!(reused.transform_spec, fallback.transform_spec);
    }

    #[rstest]
    #[case::missing(vec!["missing"])]
    #[case::missing_before_duplicate(vec!["missing", "missing"])]
    fn table_configuration_rejects_partition_column_missing_from_schema(
        #[case] columns: Vec<&str>,
    ) {
        let result = MockTableConfigurationBuilder::new()
            .with_partition_columns(columns)
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .try_build();

        let Error::Delta(error) = result.unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.condition(),
            DeltaErrorCondition::DeltaPartitionColumnNotFound
        );
        assert_eq!(error.sql_state(), Some("42703"));
        assert_eq!(error.parameters()[0].value(), "missing");
        assert!(!error.parameters()[1].value().is_empty());
        assert!(std::error::Error::source(&error).is_some());
    }

    #[derive(Debug, PartialEq)]
    enum WriteSupport {
        Supported,
        InvalidProtocol,
        InvalidSchema,
        Unsupported,
    }

    impl WriteSupport {
        /// Runs the write-support check on `table_config` and classifies its outcome.
        fn for_table_config(table_config: &TableConfiguration) -> Self {
            match table_config.ensure_operation_supported(Operation::Write) {
                Ok(()) => Self::Supported,
                Err(Error::Kernel(KernelError::InvalidProtocol(_))) => Self::InvalidProtocol,
                Err(Error::Kernel(KernelError::Schema(_))) => Self::InvalidSchema,
                Err(Error::Kernel(KernelError::Unsupported(_))) => Self::Unsupported,
                Err(err) => panic!("unexpected write error: {err:?}"),
            }
        }
    }

    #[rstest]
    // Tables declaring CHECK constraints.
    #[case::without_feature(
        &[("delta.constraints.positive", "amount > 0")],
        MockProtocolBuilder::new().build(),
        WriteSupport::InvalidProtocol
    )]
    #[case::with_feature(
        &[("delta.constraints.positive", "amount > 0")],
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::CheckConstraints])
            .build(),
        if cfg!(feature = "check-constraints-in-dev") {
            WriteSupport::Supported
        } else {
            WriteSupport::Unsupported
        }
    )]
    #[case::legacy_writer_below_min_version(
        &[("delta.constraints.positive", "amount > 0")],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::InvalidProtocol
    )]
    #[case::legacy_writer_at_min_version(
        &[("delta.constraints.positive", "amount > 0")],
        MockProtocolBuilder::new().with_versions(1, 3).build(),
        if cfg!(feature = "check-constraints-in-dev") {
            WriteSupport::Supported
        } else {
            WriteSupport::Unsupported
        }
    )]
    // Unusual names, accepted only because other Delta writers can store and enforce them.
    #[case::bare_prefix(
        &[("delta.constraints.", "amount > 0")],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::InvalidProtocol
    )]
    #[case::names_differing_only_in_case(
        &[
            ("delta.constraints.positive", "amount > 0"),
            ("delta.constraints.POSITIVE", "amount > 1"),
        ],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::InvalidProtocol
    )]
    #[case::names_differing_only_in_case_with_feature(
        &[
            ("delta.constraints.positive", "amount > 0"),
            ("delta.constraints.POSITIVE", "amount > 1"),
        ],
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::CheckConstraints])
            .build(),
        if cfg!(feature = "check-constraints-in-dev") {
            WriteSupport::Supported
        } else {
            WriteSupport::Unsupported
        }
    )]
    // No CHECK constraint keys.
    #[case::no_properties(
        &[],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    #[case::unrelated_delta_property(
        &[("delta.appendOnly", "false")],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    #[case::prefix_without_trailing_dot(
        &[("delta.constraintsX", "amount > 0")],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    #[case::non_lowercase_prefix(
        &[("DELTA.CONSTRAINTS.positive", "amount > 0")],
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    fn write_and_read_support_for_check_constraints(
        #[case] properties: &[(&str, &str)],
        #[case] protocol: Protocol,
        #[case] expected_write_support: WriteSupport,
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_properties(properties)
            .with_protocol(protocol)
            .build();

        let write_support = WriteSupport::for_table_config(&table_config);
        assert_eq!(write_support, expected_write_support);

        let read_supported = table_config
            .ensure_operation_supported(Operation::Scan)
            .is_ok();
        assert!(read_supported);
    }

    #[rstest]
    // Names a user would expect.
    #[case::lowercase_prefix(&[("delta.constraints.positive", "amount > 0")], true)]
    // Unusual names, accepted only because other Delta writers can store and enforce them.
    #[case::bare_prefix(&[("delta.constraints.", "amount > 0")], true)]
    #[case::whitespace_only_name(&[("delta.constraints.   ", "amount > 0")], true)]
    // No CHECK constraint keys.
    #[case::no_properties(&[], false)]
    #[case::unrelated_delta_property(&[("delta.appendOnly", "false")], false)]
    #[case::prefix_without_trailing_dot(&[("delta.constraintsX", "amount > 0")], false)]
    #[case::non_lowercase_prefix(&[("DELTA.CONSTRAINTS.positive", "amount > 0")], false)]
    fn has_check_constraints_detects_constraint_keys(
        #[case] properties: &[(&str, &str)],
        #[case] expected: bool,
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_properties(properties)
            .build();

        let has_check_constraints = table_config.has_check_constraints();
        assert_eq!(has_check_constraints, expected);
    }

    /// A schema with a generation expression on the top-level `event_year` column.
    fn generated_event_year_schema() -> SchemaRef {
        schema_ref! {
            nullable "event_time": TIMESTAMP,
            (field_with_generation_expression("event_year", DataType::INTEGER, "YEAR(event_time)")),
        }
    }

    #[rstest]
    // Tables with top-level generation expressions, but without `generatedColumns` in the protocol.
    // Kernel ignores the expressions and writes the table as a normal table, like Delta Spark.
    #[case::without_feature(
        generated_event_year_schema(),
        MockProtocolBuilder::new().build(),
        WriteSupport::Supported
    )]
    #[case::legacy_writer_below_min_version(
        generated_event_year_schema(),
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    // Tables that support `generatedColumns`.
    #[case::with_feature(
        generated_event_year_schema(),
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::GeneratedColumns])
            .build(),
        WriteSupport::Supported
    )]
    // Connectors validate the SQL, so an empty expression gets the same results as a regular one.
    #[case::empty_expression_with_feature(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, "")) },
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::GeneratedColumns])
            .build(),
        WriteSupport::Supported
    )]
    #[case::empty_expression_without_feature(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, "")) },
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    // Connectors receive generation expressions as SQL text, so kernel rejects a non-string
    // expression on a table that supports `generatedColumns`.
    #[case::non_string_expression_with_feature(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, 7_i64)) },
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::GeneratedColumns])
            .build(),
        WriteSupport::InvalidSchema
    )]
    #[case::non_string_expression_without_feature(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, 7_i64)) },
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    // No top-level generation expressions. Writers must implement every table feature the protocol
    // lists, even an unused one.
    #[case::no_generation_expression_with_feature(
        schema_ref! { nullable "event_time": TIMESTAMP },
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::GeneratedColumns])
            .build(),
        WriteSupport::Supported
    )]
    #[case::no_generation_expression(
        schema_ref! { nullable "event_time": TIMESTAMP },
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    // Kernel ignores an expression on a nested field, like Delta Spark.
    #[case::nested_generation_expression(
        schema_ref! {
            nullable "details": (schema! {
                (field_with_generation_expression("nested", DataType::INTEGER, "1")),
            }),
        },
        MockProtocolBuilder::new().with_versions(1, 2).build(),
        WriteSupport::Supported
    )]
    fn write_and_read_support_for_generation_expressions(
        #[case] schema: SchemaRef,
        #[case] protocol: Protocol,
        #[case] expected_write_support: WriteSupport,
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_protocol(protocol)
            .build();

        let write_support = WriteSupport::for_table_config(&table_config);
        assert_eq!(write_support, expected_write_support);

        let read_supported = table_config
            .ensure_operation_supported(Operation::Scan)
            .is_ok();
        assert!(read_supported);
    }

    #[rstest]
    // Expressions a user would expect.
    #[case::function_call(generated_event_year_schema(), true)]
    #[case::multiplication(
        schema_ref! {
            nullable "id": LONG,
            (field_with_generation_expression("double_id", DataType::LONG, "id * 2")),
        },
        true
    )]
    #[case::addition(
        schema_ref! {
            nullable "age": INTEGER,
            (field_with_generation_expression("next_age", DataType::INTEGER, "age + 1")),
        },
        true
    )]
    #[case::string_function(
        schema_ref! {
            nullable "city": STRING,
            (field_with_generation_expression("city_upper", DataType::STRING, "UPPER(city)")),
        },
        true
    )]
    #[case::cast(
        schema_ref! {
            nullable "event_time": TIMESTAMP,
            (field_with_generation_expression(
                "event_date",
                DataType::DATE,
                "CAST(event_time AS DATE)"
            )),
        },
        true
    )]
    // Unusual values still count as generation expressions, since detection only checks that the
    // key is present.
    #[case::empty_expression(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, "")) },
        true
    )]
    #[case::whitespace_only_expression(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, "   ")) },
        true
    )]
    #[case::invalid_sql_expression(
        schema_ref! {
            (field_with_generation_expression("event_year", DataType::INTEGER, "YEAR(")),
        },
        true
    )]
    #[case::non_string_expression(
        schema_ref! { (field_with_generation_expression("event_year", DataType::INTEGER, 7_i64)) },
        true
    )]
    // No top-level generation expressions.
    #[case::no_expression(schema_ref! { nullable "event_time": TIMESTAMP }, false)]
    // Detection ignores an expression on a nested field, like Delta Spark.
    #[case::nested_expression_only(
        schema_ref! {
            nullable "details": (schema! {
                (field_with_generation_expression("nested", DataType::INTEGER, "1")),
            }),
        },
        false
    )]
    // Column metadata keys are case-sensitive, so only the exact `delta.generationExpression` key
    // declares an expression.
    #[case::case_variant_key(
        schema_ref! {
            (StructField::nullable("event_year", DataType::INTEGER)
                .add_metadata([("Delta.GenerationExpression", "YEAR(event_time)")])),
        },
        false
    )]
    #[case::unrelated_column_metadata(
        schema_ref! {
            (StructField::nullable("event_year", DataType::INTEGER)
                .add_metadata([("comment", "the year of event_time")])),
        },
        false
    )]
    fn has_generation_expressions_detects_top_level_expressions(
        #[case] schema: SchemaRef,
        #[case] expected: bool,
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .build();

        let has_generation_expressions = table_config.has_generation_expressions();
        assert_eq!(has_generation_expressions, expected);
    }

    #[rstest]
    // Protocols that support `generatedColumns`.
    #[case::with_feature(
        MockProtocolBuilder::new()
            .with_writer_features([TableFeature::GeneratedColumns])
            .build(),
        &[("event_year", "YEAR(event_time)")]
    )]
    #[case::legacy_writer_at_min_version(
        MockProtocolBuilder::new().with_versions(1, 4).build(),
        &[("event_year", "YEAR(event_time)")]
    )]
    // Protocols without `generatedColumns`, so the expressions define no generated columns.
    #[case::without_feature(MockProtocolBuilder::new().build(), &[])]
    #[case::legacy_writer_below_min_version(
        MockProtocolBuilder::new().with_versions(1, 3).build(),
        &[]
    )]
    fn generated_columns_returns_columns_only_with_protocol_support(
        #[case] protocol: Protocol,
        #[case] expected: &[(&str, &str)],
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(generated_event_year_schema())
            .with_protocol(protocol)
            .build();

        let generated_columns = table_config.generated_columns().unwrap();

        let column_pairs: Vec<_> = generated_columns
            .iter()
            .map(|column| (column.logical_name(), column.raw_sql()))
            .collect();
        assert_eq!(column_pairs, expected);
    }

    #[test]
    fn table_configuration_rejects_duplicate_partition_columns() {
        let result = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "value": INTEGER,
                nullable "part": STRING,
            })
            .with_partition_columns(["part", "part"])
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .try_build();

        let Error::Delta(error) = result.unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.condition(),
            DeltaErrorCondition::DeltaDuplicateColumnsFoundPartitionColumns
        );
        assert_eq!(error.sql_state(), Some("42711"));
        assert_eq!(error.parameters()[0].value(), "part");
        assert!(std::error::Error::source(&error).is_some());
    }

    #[test]
    fn dv_supported_not_enabled() {
        use crate::table_properties::ENABLE_CHANGE_DATA_FEED;

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors, TableFeature::ChangeDataFeed])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::DeletionVectors));
        assert!(
            !table_config
                .is_feature_enabled(&TableFeature::DeletionVectors)
                .unwrap()
        );
    }

    #[test]
    fn dv_enabled() {
        use crate::table_properties::{ENABLE_CHANGE_DATA_FEED, ENABLE_DELETION_VECTORS};

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([
                (ENABLE_CHANGE_DATA_FEED, "true"),
                (ENABLE_DELETION_VECTORS, "true"),
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors, TableFeature::ChangeDataFeed])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::DeletionVectors));
        assert!(
            table_config
                .is_feature_enabled(&TableFeature::DeletionVectors)
                .unwrap()
        );
    }

    #[rstest]
    #[case::no_constraint(&[])]
    #[case::named_constraint(&[("delta.constraints.positive", "amount > 0")])]
    #[case::non_lowercase_prefix(&[("DELTA.CONSTRAINTS.positive", "amount > 0")])]
    #[case::bare_prefix_empty_name(&[("delta.constraints.", "1 > 0")])]
    #[case::whitespace_only_name(&[("delta.constraints.   ", "1 > 0")])]
    fn check_constraints_enabled_exactly_when_supported(
        #[case] properties: &[(&str, &str)],
        #[values(true, false)] feature_listed: bool,
    ) {
        let writer_features = if feature_listed {
            vec![TableFeature::CheckConstraints]
        } else {
            vec![]
        };
        let table_config = MockTableConfigurationBuilder::new()
            .with_properties(properties)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_writer_features(writer_features)
                    .build(),
            )
            .build();
        let is_enabled = table_config
            .is_feature_enabled(&TableFeature::CheckConstraints)
            .unwrap();
        assert_eq!(is_enabled, feature_listed);
    }

    #[rstest]
    #[case(-1, 2, Operation::Scan)]
    #[case(1, -1, Operation::Write)]
    fn reject_protocol_version_below_minimum(
        #[case] rv: i32,
        #[case] wv: i32,
        #[case] op: Operation,
    ) {
        let table_config = MockTableConfigurationBuilder::new()
            .with_protocol(Protocol::new_unchecked(
                rv,
                wv,
                TableFeature::NO_LIST,
                TableFeature::NO_LIST,
            ))
            .build();
        let expected = if rv < 1 {
            format!(
                "Invalid protocol action in the delta log: min_reader_version must be >= 1, got {rv}"
            )
        } else {
            format!(
                "Invalid protocol action in the delta log: min_writer_version must be >= 1, got {wv}"
            )
        };
        assert_result_error_with_message(table_config.ensure_operation_supported(op), &expected);
    }

    #[test]
    fn write_with_cdf() {
        use TableFeature::*;

        use crate::table_properties::{APPEND_ONLY, ENABLE_CHANGE_DATA_FEED};
        let cases = [
            (
                // Writing to CDF-enabled table is supported for writes
                MockTableConfigurationBuilder::new()
                    .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([ChangeDataFeed])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
            (
                // Should succeed even if AppendOnly is supported but not enabled
                MockTableConfigurationBuilder::new()
                    .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([ChangeDataFeed, AppendOnly])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
            (
                // Should succeed since AppendOnly is enabled
                MockTableConfigurationBuilder::new()
                    .with_properties([(ENABLE_CHANGE_DATA_FEED, "true"), (APPEND_ONLY, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([ChangeDataFeed, AppendOnly])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
            (
                // Writer version > 7 is not supported
                MockTableConfigurationBuilder::new()
                    .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
                    .with_protocol(MockProtocolBuilder::new().with_versions(1, 8).build())
                    .build(),
                Err(KernelError::unsupported(
                    "Unsupported minimum writer version 8",
                )),
            ),
            // Column mapping is now supported for writes.
            (
                // CDF + column mapping: both supported, should succeed
                MockTableConfigurationBuilder::new()
                    .with_properties([(ENABLE_CHANGE_DATA_FEED, "true"), (APPEND_ONLY, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([ChangeDataFeed, ColumnMapping, AppendOnly])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
            (
                // Column mapping + AppendOnly, no CDF enabled: should succeed
                MockTableConfigurationBuilder::new()
                    .with_properties([(APPEND_ONLY, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([ChangeDataFeed, ColumnMapping, AppendOnly])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
            (
                // Should succeed since change data feed is not enabled
                MockTableConfigurationBuilder::new()
                    .with_properties([(APPEND_ONLY, "true")])
                    .with_protocol(
                        MockProtocolBuilder::new()
                            .with_features([AppendOnly])
                            .build(),
                    )
                    .build(),
                Ok(()),
            ),
        ];

        for (table_configuration, result) in cases {
            match (
                table_configuration.ensure_operation_supported(Operation::Write),
                result,
            ) {
                (Ok(()), Ok(())) => { /* Correct result */ }
                (actual_result, Err(expected)) => {
                    assert_result_error_with_message(actual_result, &expected.to_string());
                }
                (Err(actual_result), Ok(())) => {
                    panic!("Expected Ok but got error: {actual_result}");
                }
            }
        }
    }
    #[test]
    fn ict_enabled_from_table_creation() {
        use crate::table_properties::ENABLE_IN_COMMIT_TIMESTAMPS;

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_IN_COMMIT_TIMESTAMPS, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::InCommitTimestamp));
        assert!(
            table_config
                .is_feature_enabled(&TableFeature::InCommitTimestamp)
                .unwrap()
        );
        // When ICT is enabled from table creation (version 0), it's perfectly normal
        // for enablement properties to be missing
        let info = table_config.in_commit_timestamp_enablement().unwrap();
        assert_eq!(
            info,
            InCommitTimestampEnablement::Enabled { enablement: None }
        );
    }
    #[test]
    fn ict_supported_and_enabled() {
        use crate::table_properties::{
            ENABLE_IN_COMMIT_TIMESTAMPS, IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP,
            IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION,
        };

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([
                (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
                (IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, "5"),
                (IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP, "100"),
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::InCommitTimestamp));
        assert!(
            table_config
                .is_feature_enabled(&TableFeature::InCommitTimestamp)
                .unwrap()
        );
        let info = table_config.in_commit_timestamp_enablement().unwrap();
        assert_eq!(
            info,
            InCommitTimestampEnablement::Enabled {
                enablement: Some((5, 100))
            }
        )
    }
    #[test]
    fn ict_enabled_with_partial_enablement_info() {
        use crate::table_properties::{
            ENABLE_IN_COMMIT_TIMESTAMPS, IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION,
        };

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([
                (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
                (IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, "5"),
                // Missing enablement timestamp
            ])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::InCommitTimestamp));
        assert!(
            table_config
                .is_feature_enabled(&TableFeature::InCommitTimestamp)
                .unwrap()
        );
        assert!(matches!(
            assert_kernel_error(&table_config.in_commit_timestamp_enablement().unwrap_err()).without_backtrace(),
            KernelError::Generic(msg) if msg.contains("In-commit timestamp enabled, but enablement timestamp is missing")
        ));
    }
    #[test]
    fn ict_supported_and_not_enabled() {
        let table_config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .build(),
            )
            .build();
        assert!(table_config.is_feature_supported(&TableFeature::InCommitTimestamp));
        assert!(
            !table_config
                .is_feature_enabled(&TableFeature::InCommitTimestamp)
                .unwrap()
        );
        let info = table_config.in_commit_timestamp_enablement().unwrap();
        assert_eq!(info, InCommitTimestampEnablement::NotEnabled);
    }
    #[test]
    fn fails_on_unsupported_feature() {
        let unknown = TableFeature::unknown("unknown");
        let table_config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([&unknown])
                    .with_writer_features([&unknown])
                    .build(),
            )
            .build();
        table_config
            .ensure_operation_supported(Operation::Scan)
            .expect_err("Unknown feature is not supported in kernel");
    }
    #[test]
    fn dv_not_supported() {
        use crate::table_properties::ENABLE_CHANGE_DATA_FEED;

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::TimestampWithoutTimezone,
                        TableFeature::ChangeDataFeed,
                    ])
                    .build(),
            )
            .build();
        assert!(!table_config.is_feature_supported(&TableFeature::DeletionVectors));
        assert!(
            !table_config
                .is_feature_enabled(&TableFeature::DeletionVectors)
                .unwrap()
        );
    }

    #[test]
    fn test_try_new_from() {
        use crate::table_properties::{ENABLE_CHANGE_DATA_FEED, ENABLE_DELETION_VECTORS};

        let table_config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_CHANGE_DATA_FEED, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors, TableFeature::ChangeDataFeed])
                    .build(),
            )
            .build();

        let new_schema = schema_ref! { nullable "value": INTEGER };
        let new_metadata = Metadata::try_new(
            None,
            None,
            new_schema,
            vec![],
            0,
            HashMap::from_iter([
                (ENABLE_CHANGE_DATA_FEED.to_string(), "false".to_string()),
                (ENABLE_DELETION_VECTORS.to_string(), "true".to_string()),
            ]),
        )
        .unwrap();
        let new_protocol = Protocol::try_new_modern(
            [TableFeature::DeletionVectors, TableFeature::V2Checkpoint],
            [
                TableFeature::DeletionVectors,
                TableFeature::V2Checkpoint,
                TableFeature::AppendOnly,
                TableFeature::ChangeDataFeed,
            ],
        )
        .unwrap();
        let new_version = 1;
        let new_table_config = TableConfiguration::try_new_from(
            &table_config,
            Some(new_metadata.clone()),
            Some(new_protocol.clone()),
            new_version,
        )
        .unwrap();

        assert_eq!(new_table_config.version(), new_version);
        assert_eq!(new_table_config.metadata(), &new_metadata);
        assert_eq!(new_table_config.protocol(), &new_protocol);
        assert_eq!(
            new_table_config.logical_schema(),
            table_config.logical_schema()
        );
        assert_eq!(
            new_table_config
                .table_properties()
                .get(&crate::table_properties::ENABLE_CHANGE_DATA_FEED_PROPERTY)
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            new_table_config
                .table_properties()
                .get(&crate::table_properties::ENABLE_DELETION_VECTORS_PROPERTY)
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            new_table_config.column_mapping_mode(),
            table_config.column_mapping_mode()
        );
        assert_eq!(new_table_config.table_root(), table_config.table_root());
    }

    #[test]
    fn test_timestamp_ntz_validation_integration() {
        // Schema with TIMESTAMP_NTZ column
        let ntz_config = |features: &[TableFeature]| {
            MockTableConfigurationBuilder::new()
                .with_schema(schema! { nullable "ts": TIMESTAMP_NTZ })
                .with_protocol(MockProtocolBuilder::new().with_features(features).build())
                .try_build()
        };

        let result = ntz_config(&[]);
        assert_result_error_with_message(
            result,
            "Unsupported: Table contains TIMESTAMP_NTZ columns but does not have the required 'timestampNtz' feature in reader and writer features",
        );

        let result = ntz_config(&[TableFeature::TimestampWithoutTimezone]);
        assert!(
            result.is_ok(),
            "Should succeed when TIMESTAMP_NTZ is used with required features"
        );
    }

    #[test]
    fn test_timestamp_ntz_legacy_alias_unblocks_read_and_write() {
        // Build the protocol from the legacy string alias to exercise the real read path.
        let protocol =
            Protocol::try_new_modern(["timestampWithoutTimezone"], ["timestampWithoutTimezone"])
                .unwrap();

        assert_eq!(
            protocol.reader_features(),
            Some([TableFeature::TimestampWithoutTimezone].as_slice())
        );
        assert_eq!(
            protocol.writer_features(),
            Some([TableFeature::TimestampWithoutTimezone].as_slice())
        );

        let table_config = MockTableConfigurationBuilder::new()
            .with_schema(schema! { nullable "ts": TIMESTAMP_NTZ })
            .with_protocol(protocol)
            .build();

        table_config
            .ensure_operation_supported(Operation::Scan)
            .unwrap();
        table_config
            .ensure_operation_supported(Operation::Write)
            .unwrap();
    }

    #[test]
    fn test_variant_validation_integration() {
        // Schema with VARIANT column
        let variant_config = |features: &[TableFeature]| {
            MockTableConfigurationBuilder::new()
                .with_schema(schema! { nullable "v": (DataType::unshredded_variant()) })
                .with_protocol(MockProtocolBuilder::new().with_features(features).build())
                .try_build()
        };

        let result = variant_config(&[]);
        assert_result_error_with_message(
            result,
            "Unsupported: Table contains VARIANT columns but does not have the required 'variantType' feature in reader and writer features",
        );

        let result = variant_config(&[TableFeature::VariantType]);
        assert!(
            result.is_ok(),
            "Should succeed when VARIANT is used with required features"
        );
    }

    #[derive(Debug, Clone, Copy)]
    enum UnknownFeatureShape {
        NotListed,
        WriterOnly,
        ReaderWriter,
    }

    fn create_unknown_feature_config(
        shape: UnknownFeatureShape,
    ) -> (TableFeature, TableConfiguration) {
        let unknown = TableFeature::unknown("futureFeature");
        let reader_features = match shape {
            UnknownFeatureShape::ReaderWriter => vec![unknown.clone()],
            _ => vec![],
        };
        let writer_features = match shape {
            UnknownFeatureShape::NotListed => vec![],
            _ => vec![unknown.clone()],
        };
        let tc = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features(reader_features)
                    .with_writer_features(writer_features)
                    .build(),
            )
            .build();
        (unknown, tc)
    }

    #[rstest]
    #[case::not_listed(UnknownFeatureShape::NotListed, false)]
    #[case::writer_only(UnknownFeatureShape::WriterOnly, true)]
    #[case::reader_writer(UnknownFeatureShape::ReaderWriter, true)]
    fn test_unknown_feature_protocol_support(
        #[case] shape: UnknownFeatureShape,
        #[case] expected_supported: bool,
    ) {
        let (unknown, config) = create_unknown_feature_config(shape);
        assert_eq!(config.is_feature_supported(&unknown), expected_supported);
    }

    #[rstest]
    #[case::not_listed(UnknownFeatureShape::NotListed, false)]
    #[case::writer_only(UnknownFeatureShape::WriterOnly, true)]
    #[case::reader_writer(UnknownFeatureShape::ReaderWriter, true)]
    fn test_unknown_feature_protocol_enablement(
        #[case] shape: UnknownFeatureShape,
        #[case] expected_enabled: bool,
    ) {
        let (unknown, config) = create_unknown_feature_config(shape);
        assert_eq!(
            config.is_feature_enabled(&unknown).unwrap(),
            expected_enabled
        );
    }

    #[rstest]
    fn test_unknown_feature_capabilities(
        #[values(
            UnknownFeatureShape::NotListed,
            UnknownFeatureShape::WriterOnly,
            UnknownFeatureShape::ReaderWriter
        )]
        shape: UnknownFeatureShape,
        #[values(
            Operation::SnapshotLoad,
            Operation::Scan,
            Operation::Cdf,
            Operation::Write
        )]
        operation: Operation,
    ) {
        let (_, config) = create_unknown_feature_config(shape);
        let expected_ok = match shape {
            UnknownFeatureShape::NotListed => true,
            UnknownFeatureShape::WriterOnly => operation != Operation::Write,
            UnknownFeatureShape::ReaderWriter => false,
        };
        assert_eq!(
            config.ensure_operation_supported(operation).is_ok(),
            expected_ok
        );
    }

    #[test]
    fn test_is_feature_supported_writer_only() {
        let feature = TableFeature::AppendOnly;

        // Test with legacy protocol writer v2 - should be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();
        assert!(config.is_feature_supported(&feature));

        // Test with legacy protocol writer v1 - should NOT be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 1).build())
            .build();
        assert!(!config.is_feature_supported(&feature));

        // reader=2 (legacy), writer=7 (non-legacy) - feature in list, should be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::AppendOnly])
                    .with_versions(2, 7)
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&feature));

        // reader=2 (legacy), writer=7 (non-legacy) - feature NOT in list, should NOT be supported
        // Use ChangeDataFeed which is also a WriterOnly feature
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ChangeDataFeed])
                    .with_versions(2, 7)
                    .build(),
            )
            .build();
        assert!(!config.is_feature_supported(&feature));

        // Test with protocol reader=3, writer=7 (both non-legacy) - feature in list, should be
        // supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::AppendOnly])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&feature));

        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors])
                    .build(),
            )
            .build();
        assert!(!config.is_feature_supported(&feature));
    }

    #[test]
    fn test_is_feature_supported_reader_writer() {
        let feature = TableFeature::ColumnMapping;

        // Test with sufficient versions (legacy mode) - should be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        assert!(config.is_feature_supported(&feature));

        // Test with insufficient reader version - should NOT be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 5).build())
            .build();
        assert!(!config.is_feature_supported(&feature));

        // Test with insufficient writer version - should NOT be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 4).build())
            .build();
        assert!(!config.is_feature_supported(&feature));

        // Test with asymmetric: reader=2 (legacy), writer=7 (non-legacy)
        // ReaderWriter features CANNOT be enabled in this protocol state (protocol validation)
        // But we still need to test that the code correctly identifies them as NOT supported
        // Create a table with only WriterOnly features (e.g., AppendOnly)
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::AppendOnly])
                    .with_versions(2, 7)
                    .build(),
            )
            .build();
        // ColumnMapping (ReaderWriter) should NOT be supported because:
        // - reader=2 (legacy) checks version: 2 >= 2 (reader_supported = true)
        // - writer=7 (non-legacy) checks list: ColumnMapping not in writer_features
        //   (writer_supported = false)
        // - Result: false (requires BOTH to be true)
        assert!(!config.is_feature_supported(&feature));

        // Test with non-legacy mode (3,7) - feature in list, should be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&feature));

        // Test with non-legacy mode (3,7) - feature NOT in list, should NOT be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors])
                    .build(),
            )
            .build();
        assert!(!config.is_feature_supported(&feature));
    }

    #[test]
    fn test_is_feature_supported_orphaned_column_mapping() {
        // A (3, 7) table with ColumnMapping in writerFeatures but missing from readerFeatures.
        // ColumnMapping is a legacy ReaderWriter feature whose minimum reader version (2) is met by
        // reader version 3, so it counts as reader-supported even though it is absent from
        // readerFeatures. It is in writerFeatures, so it is writer-supported too.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features(TableFeature::EMPTY_LIST)
                    .with_writer_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&TableFeature::ColumnMapping));

        // A non-legacy ReaderWriter feature in the same writer-only position has no legacy reader
        // version to fall back on, so the protocol is rejected outright rather than tolerated.
        assert!(
            Protocol::try_new(
                TABLE_FEATURES_MIN_READER_VERSION,
                TABLE_FEATURES_MIN_WRITER_VERSION,
                Some(TableFeature::EMPTY_LIST),
                Some(vec![TableFeature::DeletionVectors]),
            )
            .is_err()
        );

        // The conformant shape (ColumnMapping in both lists) is still reported supported: the
        // legacy-version fallback does not perturb the normal reader_features membership path.
        let conformant = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ColumnMapping])
                    .build(),
            )
            .build();
        assert!(conformant.is_feature_supported(&TableFeature::ColumnMapping));
    }

    #[test]
    fn test_column_mapping_absent_from_both_lists_is_unsupported() {
        // ColumnMapping in neither list must not be treated as supported: the writer half fails.
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::AppendOnly])
                    .build(),
            )
            .build();
        assert!(!config.is_feature_supported(&TableFeature::ColumnMapping));
    }

    #[test]
    fn test_is_feature_enabled_with_property_check() {
        let feature = TableFeature::AppendOnly;

        // Test when property check fails - should be supported but not enabled
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();
        assert!(config.is_feature_supported(&feature));
        assert!(!config.is_feature_enabled(&feature).unwrap());

        // Test when property check passes - should be both supported and enabled
        let config = MockTableConfigurationBuilder::new()
            .with_properties([(APPEND_ONLY, "true")])
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();
        assert!(config.is_feature_supported(&feature));
        assert!(config.is_feature_enabled(&feature).unwrap());

        // Test when property is set but feature is not supported by protocol versions.
        // TODO: Reject this orphaned metadata
        let config = MockTableConfigurationBuilder::new()
            .with_properties([(APPEND_ONLY, "true")])
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 1).build())
            .build();
        assert!(!config.is_feature_supported(&feature));
        assert!(!config.is_feature_enabled(&feature).unwrap());
    }

    #[rstest]
    #[case::append_only(TableFeature::AppendOnly, APPEND_ONLY)]
    #[case::change_data_feed(TableFeature::ChangeDataFeed, ENABLE_CHANGE_DATA_FEED)]
    #[case::in_commit_timestamp(TableFeature::InCommitTimestamp, ENABLE_IN_COMMIT_TIMESTAMPS)]
    #[case::row_tracking(TableFeature::RowTracking, ENABLE_ROW_TRACKING)]
    #[case::iceberg_v1(TableFeature::IcebergCompatV1, ENABLE_ICEBERG_COMPAT_V1)]
    #[case::iceberg_v2(TableFeature::IcebergCompatV2, ENABLE_ICEBERG_COMPAT_V2)]
    #[case::iceberg_v3(TableFeature::IcebergCompatV3, ENABLE_ICEBERG_COMPAT_V3)]
    #[case::deletion_vectors(TableFeature::DeletionVectors, ENABLE_DELETION_VECTORS)]
    #[case::type_widening(TableFeature::TypeWidening, ENABLE_TYPE_WIDENING)]
    #[case::type_widening_preview(TableFeature::TypeWideningPreview, ENABLE_TYPE_WIDENING)]
    #[case::variant_shredding_preview(
        TableFeature::VariantShreddingPreview,
        ENABLE_VARIANT_SHREDDING
    )]
    fn property_controlled_features_validate_flags_only_when_supported(
        #[case] feature: TableFeature,
        #[case] key: &str,
        #[values(false, true)] supported: bool,
        #[values(None, Some("true"), Some("false"), Some("invalid"))] raw: Option<&str>,
    ) {
        // GIVEN: protocol support and the stored flag vary independently.
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features(supported.then_some(feature.clone()))
                    .build(),
            )
            .with_properties(raw.map(|value| (key, value)))
            .build();
        assert_eq!(config.is_feature_supported(&feature), supported);

        // WHEN: the feature's enablement is requested.
        let enabled = config.is_feature_enabled(&feature);

        // THEN: unsupported features skip the flag; supported features propagate invalid values.
        if !supported {
            assert!(!enabled.unwrap());
        } else if raw == Some("invalid") {
            let error = enabled.unwrap_err().to_string();
            assert!(error.contains(key), "{error}");
            assert!(error.contains("invalid"), "{error}");
        } else {
            assert_eq!(enabled.unwrap(), raw == Some("true"));
        }
        assert_eq!(config.table_properties().get_raw(key), raw);
    }

    #[rstest]
    #[case::absent(None, None, Ok(false))]
    #[case::disabled(Some("false"), None, Ok(false))]
    #[case::suspended(Some("false"), Some("true"), Ok(false))]
    #[case::unused_invalid_suspension(Some("false"), Some("invalid"), Ok(false))]
    #[case::enabled(Some("true"), None, Ok(true))]
    #[case::explicitly_unsuspended(Some("true"), Some("false"), Ok(true))]
    #[case::conflicting_flags(
        Some("true"),
        Some("true"),
        Err("Row tracking cannot be enabled and suspended")
    )]
    #[case::invalid_enablement(Some("invalid"), None, Err(ENABLE_ROW_TRACKING))]
    #[case::invalid_suspension(Some("true"), Some("invalid"), Err(ROW_TRACKING_SUSPENDED))]
    fn row_tracking_enablement_validates_only_relevant_flag_combinations(
        #[case] enabled: Option<&str>,
        #[case] suspended: Option<&str>,
        #[case] expected: KernelResult<bool, &str>,
        #[values(false, true)] supported: bool,
    ) {
        // GIVEN: independent enablement and suspension flags on a table-feature protocol.
        let properties = [
            (ENABLE_ROW_TRACKING, enabled),
            (ROW_TRACKING_SUSPENDED, suspended),
        ]
        .into_iter()
        .filter_map(|(key, raw)| raw.map(|value| (key, value)));
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features(supported.then_some(TableFeature::RowTracking))
                    .build(),
            )
            .with_properties(properties)
            .build();

        // WHEN: enablement consumes the flags needed for the supported feature.
        let result = config.is_feature_enabled(&TableFeature::RowTracking);

        // THEN: irrelevant flags remain unvalidated; enabled-and-suspended state is rejected.
        if !supported {
            assert!(!result.unwrap());
        } else {
            match expected {
                Ok(enabled) => assert_eq!(result.unwrap(), enabled),
                Err(message) => assert_result_error_with_message(result, message),
            }
        }
    }

    #[rstest]
    #[case::stats_schema(|config: &TableConfiguration| config.stats_schema_builder().build().map(|_| ()))]
    #[case::stats_columns(|config: &TableConfiguration| config.physical_stats_column_names(None).map(|_| ()))]
    #[case::stats_column_set(|config: &TableConfiguration| config.physical_stats_columns_set(None).map(|_| ()))]
    #[case::stats_output_schemas(|config: &TableConfiguration| config.build_indexed_stats_output_schemas(
        &[],
        false, /* variant_min_max */
        #[cfg(feature = "geo-type-in-dev")]
        false, /* geometry_min_max */
    ).map(|_| ()))]
    fn statistics_consumers_validate_properties_when_used(
        #[case] consume: fn(&TableConfiguration) -> Result<()>,
        #[values(
            (DATA_SKIPPING_NUM_INDEXED_COLS, "invalid"),
            (DATA_SKIPPING_STATS_COLUMNS, "`unterminated"),
        )]
        property: (&str, &str),
    ) {
        // GIVEN: snapshot configuration retains malformed optional statistics settings.
        let config = MockTableConfigurationBuilder::new()
            .with_properties([property])
            .build();

        // WHEN: an operation consumes those settings to plan statistics.
        let result = consume(&config);

        // THEN: the operation reports the property, retaining its original value for repair.
        assert_result_error_with_message(result, property.0);
        assert_eq!(
            config.table_properties().get_raw(property.0),
            Some(property.1)
        );
    }

    #[rstest]
    #[case::materialization_v2(
        TableFeature::IcebergCompatV2,
        &[(ENABLE_ICEBERG_COMPAT_V2, "invalid")],
        |config: &TableConfiguration| config.should_materialize_partition_columns().map(|_| ()),
    )]
    #[case::materialization_v3(
        TableFeature::IcebergCompatV3,
        &[(ENABLE_ICEBERG_COMPAT_V3, "invalid")],
        |config: &TableConfiguration| config.should_materialize_partition_columns().map(|_| ()),
    )]
    #[case::write_schema_v2(
        TableFeature::IcebergCompatV2,
        &[(ENABLE_ICEBERG_COMPAT_V2, "invalid")],
        |config: &TableConfiguration| config.physical_write_schema().map(|_| ()),
    )]
    #[case::write_schema_v3(
        TableFeature::IcebergCompatV3,
        &[(ENABLE_ICEBERG_COMPAT_V3, "invalid")],
        |config: &TableConfiguration| config.physical_write_schema().map(|_| ()),
    )]
    #[case::record_counts_v2(
        TableFeature::IcebergCompatV2,
        &[(ENABLE_ICEBERG_COMPAT_V2, "invalid")],
        |config: &TableConfiguration| config.requires_stats_num_records().map(|_| ()),
    )]
    #[case::record_counts_v3(
        TableFeature::IcebergCompatV3,
        &[(ENABLE_ICEBERG_COMPAT_V3, "invalid")],
        |config: &TableConfiguration| config.requires_stats_num_records().map(|_| ()),
    )]
    #[case::remove_support(
        TableFeature::IcebergCompatV3,
        &[(ENABLE_ICEBERG_COMPAT_V3, "invalid")],
        TableConfiguration::validate_feature_support_for_remove,
    )]
    #[case::timestamp_enablement(
        TableFeature::InCommitTimestamp,
        &[(ENABLE_IN_COMMIT_TIMESTAMPS, "invalid")],
        |config: &TableConfiguration| config.in_commit_timestamp_enablement().map(|_| ()),
    )]
    #[case::timestamp_version(
        TableFeature::InCommitTimestamp,
        &[
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
            (IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION, "invalid"),
        ],
        |config: &TableConfiguration| config.in_commit_timestamp_enablement().map(|_| ()),
    )]
    #[case::timestamp_millis(
        TableFeature::InCommitTimestamp,
        &[
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
            (IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP, "invalid"),
        ],
        |config: &TableConfiguration| config.in_commit_timestamp_enablement().map(|_| ()),
    )]
    #[case::row_tracking_suspension(
        TableFeature::RowTracking,
        &[(ROW_TRACKING_SUSPENDED, "invalid")],
        |config: &TableConfiguration| config.should_assign_fresh_row_tracking_metadata().map(|_| ()),
    )]
    fn feature_consumers_validate_properties_when_used(
        #[case] feature: TableFeature,
        #[case] properties: &[(&str, &str)],
        #[case] consume: fn(&TableConfiguration) -> Result<()>,
    ) {
        // GIVEN: the protocol supports a feature whose optional configuration is malformed.
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features([feature]).build())
            .with_properties(properties)
            .build();
        let (key, raw) = *properties.last().unwrap();

        // WHEN: an operation consumes the feature's enablement or dependent settings.
        let result = consume(&config);

        // THEN: the error identifies the malformed property and keeps the raw value repairable.
        assert_result_error_with_message(result, key);
        assert_eq!(config.table_properties().get_raw(key), Some(raw));
    }

    #[rstest]
    fn test_dv_normalization_root_is_some_iff_adaptive_metadata_enabled(
        #[values(false, true)] adaptive_metadata: bool,
    ) {
        let features = adaptive_metadata.then_some(TableFeature::AdaptiveMetadataPreview);
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features(features).build())
            .build();
        let expected = adaptive_metadata.then(|| config.table_root().clone());
        assert_eq!(config.dv_normalization_root(), expected);
    }

    #[test]
    fn test_is_feature_enabled_always_if_supported() {
        let feature = TableFeature::V2Checkpoint;

        // Test when supported - should be both supported and enabled
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::V2Checkpoint])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&feature));
        assert!(config.is_feature_enabled(&feature).unwrap());

        // Test when not supported - should be neither supported nor enabled
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors])
                    .build(),
            )
            .build();
        assert!(!config.is_feature_supported(&feature));
        assert!(!config.is_feature_enabled(&feature).unwrap());
    }

    #[test]
    fn test_ensure_operation_supported_reads() {
        let config = MockTableConfigurationBuilder::new().build();
        assert!(
            config
                .ensure_operation_supported(Operation::SnapshotLoad)
                .is_ok()
        );
        assert!(config.ensure_operation_supported(Operation::Scan).is_ok());

        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::V2Checkpoint])
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Scan).is_ok());

        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();
        assert!(config.ensure_operation_supported(Operation::Scan).is_ok());

        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::InCommitTimestamp])
                    .with_versions(2, 7)
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Scan).is_ok());

        #[cfg(feature = "geo-type-in-dev")]
        {
            let config = MockTableConfigurationBuilder::new()
                .with_protocol(
                    MockProtocolBuilder::new()
                        .with_features([TableFeature::GeospatialType])
                        .build(),
                )
                .build();
            assert!(config.ensure_operation_supported(Operation::Scan).is_ok());
            assert!(config.ensure_operation_supported(Operation::Cdf).is_ok());
            assert!(
                config
                    .ensure_operation_supported(Operation::SnapshotLoad)
                    .is_ok()
            );
        }
    }

    #[test]
    fn snapshot_load_validates_reader_feature_requirements() {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::CatalogManaged])
                    .build(),
            )
            .build();

        assert_result_error_with_message(
            config.ensure_operation_supported(Operation::SnapshotLoad),
            "Feature 'catalogManaged' requires 'inCommitTimestamp' to be enabled",
        );
    }

    #[rstest]
    #[case::no_variant_type(&[TableFeature::VariantShredding], false)]
    #[case::only_preview_variant_type(
        &[TableFeature::VariantTypePreview, TableFeature::VariantShredding],
        false
    )]
    #[case::ga_variant_type(&[TableFeature::VariantType, TableFeature::VariantShredding], true)]
    #[case::preview_shredding_with_preview_variant_type(
        &[TableFeature::VariantTypePreview, TableFeature::VariantShreddingPreview],
        true
    )]
    fn ga_variant_shredding_requires_ga_variant_type(
        #[case] features: &[TableFeature],
        #[case] supported: bool,
        #[values(Operation::SnapshotLoad, Operation::Scan, Operation::Write)] operation: Operation,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features(features).build())
            .build();

        let result = config.ensure_operation_supported(operation);
        if supported {
            assert!(result.is_ok(), "{result:?}");
        } else {
            assert_result_error_with_message(
                result,
                "Feature 'variantShredding' requires 'variantType' to be supported",
            );
        }
    }

    #[rstest]
    #[case::flag_unset(None, false)]
    #[case::flag_false(Some("false"), false)]
    #[case::flag_true(Some("true"), true)]
    fn variant_shredding_is_enabled_only_with_its_flag(
        #[case] flag: Option<&str>,
        #[case] expected: bool,
        #[values(TableFeature::VariantShredding, TableFeature::VariantShreddingPreview)]
        shredding: TableFeature,
    ) {
        let variant_type = if shredding == TableFeature::VariantShredding {
            TableFeature::VariantType
        } else {
            TableFeature::VariantTypePreview
        };
        let config = MockTableConfigurationBuilder::new()
            .with_properties(flag.map(|value| (ENABLE_VARIANT_SHREDDING, value)))
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([variant_type, shredding.clone()])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&shredding));
        assert_eq!(config.is_feature_enabled(&shredding).unwrap(), expected);
    }

    #[test]
    fn test_ensure_operation_supported_writes() {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::AppendOnly,
                        TableFeature::DeletionVectors,
                        TableFeature::DomainMetadata,
                        TableFeature::Invariants,
                        TableFeature::RowTracking,
                    ])
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Write).is_ok());

        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::TypeWidening])
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Write).is_ok());

        #[cfg(feature = "geo-type-in-dev")]
        {
            let config = MockTableConfigurationBuilder::new()
                .with_protocol(
                    MockProtocolBuilder::new()
                        .with_features([TableFeature::GeospatialType])
                        .build(),
                )
                .build();
            assert!(config.ensure_operation_supported(Operation::Write).is_ok());
        }
    }

    #[rstest]
    fn checkpoint_protection_allows_reads_and_writes(
        #[values(1, 2, 3)] reader_version: i32,
        #[values(
            Operation::SnapshotLoad,
            Operation::Scan,
            Operation::Cdf,
            Operation::Write
        )]
        operation: Operation,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::CheckpointProtection])
                    .with_versions(reader_version, 7 /* writer_version */)
                    .build(),
            )
            .build();

        config.ensure_operation_supported(operation).unwrap();
    }

    #[cfg(not(feature = "geo-type-in-dev"))]
    #[rstest]
    fn test_geospatial_not_supported_without_cargo_feature(
        #[values(
            Operation::SnapshotLoad,
            Operation::Scan,
            Operation::Cdf,
            Operation::Write
        )]
        operation: Operation,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::GeospatialType])
                    .build(),
            )
            .build();
        assert_result_error_with_message(
            config.ensure_operation_supported(operation),
            "Feature 'geospatial' is not supported",
        );
    }

    /// A column-mapped table with `adaptive_metadata` and all its dependencies. When given,
    /// `iceberg_native_v4` is enabled and listed first among the writer features, so write
    /// checks reach it before `adaptive_metadata`.
    fn load_only_table_config(
        adaptive_metadata: &TableFeature,
        iceberg_native_v4: Option<&TableFeature>,
        column_mapping_mode: Option<ColumnMappingMode>,
    ) -> TableConfiguration {
        let mut properties = all_adaptive_metadata_props();
        if iceberg_native_v4.is_some() {
            properties.push((ENABLE_ICEBERG_NATIVE_V4, "true"));
        }
        let writer_features = iceberg_native_v4
            .into_iter()
            .chain([adaptive_metadata])
            .cloned()
            .chain(all_adaptive_metadata_deps());
        MockTableConfigurationBuilder::new()
            .with_schema(test_schema_for_column_mapping(column_mapping_mode))
            .with_properties(properties)
            .with_column_mapping(column_mapping_mode)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([
                        adaptive_metadata.clone(),
                        TableFeature::ColumnMapping,
                        TableFeature::DeletionVectors,
                    ])
                    .with_writer_features(writer_features)
                    .build(),
            )
            .build()
    }

    #[rstest]
    #[case::released(TableFeature::AdaptiveMetadata)]
    #[case::dev(TableFeature::AdaptiveMetadataDev)]
    #[cfg_attr(
        not(feature = "adaptive-metadata-in-dev"),
        case::preview(TableFeature::AdaptiveMetadataPreview)
    )]
    fn adaptive_metadata_loads_but_blocks_scans_cdf_and_writes(#[case] feature: TableFeature) {
        let config = load_only_table_config(&feature, None, Some(ColumnMappingMode::Id));
        config
            .ensure_operation_supported(Operation::SnapshotLoad)
            .expect("snapshot load is supported");
        for (result, suffix) in [
            (config.ensure_operation_supported(Operation::Scan), ""),
            (
                config.ensure_operation_supported(Operation::Cdf),
                " for CDF",
            ),
            (
                config.ensure_operation_supported(Operation::Write),
                " for writes",
            ),
            (
                config.ensure_no_load_only_features().map_err(Into::into),
                "",
            ),
        ] {
            assert_result_error_with_message(
                result,
                &format!("Feature '{feature}' is not supported{suffix}"),
            );
        }
    }

    #[rstest]
    #[case::released(TableFeature::IcebergNativeV4, TableFeature::AdaptiveMetadata)]
    #[case::dev(TableFeature::IcebergNativeV4Dev, TableFeature::AdaptiveMetadataDev)]
    #[cfg_attr(
        not(feature = "adaptive-metadata-in-dev"),
        case::preview(
            TableFeature::IcebergNativeV4Preview,
            TableFeature::AdaptiveMetadataPreview
        )
    )]
    fn iceberg_native_v4_loads_but_blocks_writes(
        #[case] iceberg_native_v4: TableFeature,
        #[case] adaptive_metadata: TableFeature,
    ) {
        let config = load_only_table_config(
            &adaptive_metadata,
            Some(&iceberg_native_v4),
            Some(ColumnMappingMode::Id),
        );
        config
            .ensure_operation_supported(Operation::SnapshotLoad)
            .expect("snapshot load is supported");
        assert_result_error_with_message(
            config.ensure_operation_supported(Operation::Write),
            &format!("Feature '{iceberg_native_v4}' is not supported for writes"),
        );
        assert_result_error_with_message(
            config.ensure_no_load_only_features(),
            &format!("Feature '{iceberg_native_v4}' is not supported"),
        );
    }

    #[rstest]
    fn released_adaptive_metadata_names_load_with_name_or_id_column_mapping(
        #[values(TableFeature::AdaptiveMetadata, TableFeature::AdaptiveMetadataDev)]
        feature: TableFeature,
        #[values(ColumnMappingMode::Name, ColumnMappingMode::Id)] mode: ColumnMappingMode,
    ) {
        load_only_table_config(&feature, None, Some(mode))
            .ensure_operation_supported(Operation::SnapshotLoad)
            .expect("snapshot load is supported");
    }

    #[rstest]
    fn released_adaptive_metadata_names_require_column_mapping(
        #[values(TableFeature::AdaptiveMetadata, TableFeature::AdaptiveMetadataDev)]
        feature: TableFeature,
        #[values(Some(ColumnMappingMode::None), None)] mode: Option<ColumnMappingMode>,
    ) {
        assert_result_error_with_message(
            load_only_table_config(&feature, None, mode)
                .validate_feature_requirements(&feature, true),
            &format!("Feature '{feature}' requires 'columnMapping' to be enabled"),
        );
    }

    #[test]
    fn ensure_no_load_only_features_accepts_supported_features() {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::DeletionVectors])
                    .build(),
            )
            .build();
        config
            .ensure_no_load_only_features()
            .expect("no load-only features");
    }

    #[test]
    fn test_illegal_writer_feature_combination() {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::RowTracking])
                    .build(),
            )
            .build();
        assert_result_error_with_message(
            config.ensure_operation_supported(Operation::Write),
            "Feature 'rowTracking' requires 'domainMetadata' to be supported",
        );
    }

    #[test]
    fn test_row_tracking_with_domain_metadata_requirement() {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::RowTracking, TableFeature::DomainMetadata])
                    .build(),
            )
            .build();
        assert!(
            config.ensure_operation_supported(Operation::Write).is_ok(),
            "RowTracking with DomainMetadata should be supported for writes"
        );
    }

    #[test]
    fn test_catalog_managed_writes() {
        // CatalogManaged requires ICT to be supported and enabled
        let config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_IN_COMMIT_TIMESTAMPS, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::CatalogManaged,
                        TableFeature::InCommitTimestamp,
                    ])
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Write).is_ok());

        let config = MockTableConfigurationBuilder::new()
            .with_properties([(ENABLE_IN_COMMIT_TIMESTAMPS, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::CatalogOwnedPreview,
                        TableFeature::InCommitTimestamp,
                    ])
                    .build(),
            )
            .build();
        assert!(config.ensure_operation_supported(Operation::Write).is_ok());
    }

    // A catalog-managed table requires inCommitTimestamp to be enabled.
    #[rstest]
    #[case::catalog_managed(
        TableFeature::CatalogManaged,
        "Feature 'catalogManaged' requires 'inCommitTimestamp' to be enabled"
    )]
    #[case::catalog_owned_preview(
        TableFeature::CatalogOwnedPreview,
        "Feature 'catalogOwned-preview' requires 'inCommitTimestamp' to be enabled"
    )]
    fn test_catalog_managed_requires_in_commit_timestamp(
        #[case] feature: TableFeature,
        #[case] expected_error: &str,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features([feature]).build())
            .build();
        let result = config.ensure_operation_supported(Operation::Write);
        assert_result_error_with_message(result, expected_error);
    }

    fn test_schema_for_column_mapping(mode: Option<ColumnMappingMode>) -> SchemaRef {
        match mode {
            Some(ColumnMappingMode::Name) | Some(ColumnMappingMode::Id) => {
                test_schema_flat_with_column_mapping()
            }
            Some(ColumnMappingMode::None) | None => test_schema_flat(),
        }
    }

    /// Helper to create a schema with column mapping metadata using JSON deserialization
    fn schema_with_column_mapping() -> SchemaRef {
        let field_a: StructField = serde_json::from_str(
            r#"{
                "name": "col_a",
                "type": "long",
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 1,
                    "delta.columnMapping.physicalName": "phys_col_a"
                }
            }"#,
        )
        .unwrap();

        let field_b: StructField = serde_json::from_str(
            r#"{
                "name": "col_b",
                "type": "string",
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 2,
                    "delta.columnMapping.physicalName": "phys_col_b"
                }
            }"#,
        )
        .unwrap();

        schema_ref! {
            (field_a),
            (field_b),
        }
    }

    #[test]
    fn test_stats_schema_builder_no_column_mapping() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "col_a": LONG,
                nullable "col_b": STRING,
            })
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();

        assert_eq!(config.column_mapping_mode(), ColumnMappingMode::None);

        let stats_schema = config.stats_schema_builder().build().unwrap();

        // Verify field names are logical names
        let min_values = stats_schema.field(MIN_VALUES).unwrap().data_type();
        if let DataType::Struct(inner) = min_values {
            assert!(inner.field("col_a").is_some());
            assert!(inner.field("col_b").is_some());
        } else {
            panic!("Expected minValues to be a struct");
        }
    }

    #[test]
    fn test_stats_schema_builder_with_column_mapping() {
        // With column mapping, physical schema should have physical names
        let schema = schema_with_column_mapping();
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        assert_eq!(config.column_mapping_mode(), ColumnMappingMode::Name);

        let stats_schema = config.stats_schema_builder().build().unwrap();

        // Verify physical schema has physical names
        let physical_min_values = stats_schema.field(MIN_VALUES).unwrap().data_type();
        if let DataType::Struct(inner) = physical_min_values {
            assert!(
                inner.field("phys_col_a").is_some(),
                "Physical schema should have phys_col_a"
            );
            assert!(
                inner.field("phys_col_b").is_some(),
                "Physical schema should have phys_col_b"
            );
            assert!(inner.field("col_a").is_none());
        } else {
            panic!("Expected minValues to be a struct");
        }
    }

    #[test]
    fn test_stats_schema_builder_id_mode_has_no_parquet_field_ids() {
        // With column mapping mode `id`, make_physical() injects ParquetFieldId metadata for
        // data file reading. But the physical stats schema must NOT contain these field IDs
        // because stats are read from JSON commit files or checkpoint Parquet files, neither of
        // which use parquet field IDs.
        use crate::schema::{ColumnMetadataKey, MetadataValue};

        let schema = schema_with_column_mapping();
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(ColumnMappingMode::Id)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        assert_eq!(config.column_mapping_mode(), ColumnMappingMode::Id);

        let stats_schema = config.stats_schema_builder().build().unwrap();

        // Verify physical schema has physical names
        let physical_min_values = stats_schema.field(MIN_VALUES).unwrap().data_type();
        let DataType::Struct(inner) = physical_min_values else {
            panic!("Expected minValues to be a struct");
        };
        assert!(
            inner.field("phys_col_a").is_some(),
            "Physical schema should have phys_col_a"
        );
        assert!(
            inner.field("phys_col_b").is_some(),
            "Physical schema should have phys_col_b"
        );
        assert!(inner.field("col_a").is_none());

        // Verify no field has ParquetFieldId metadata
        for field in inner.fields() {
            assert!(
                field
                    .get_config_value(&ColumnMetadataKey::ParquetFieldId)
                    .is_none(),
                "Physical stats schema field '{}' should not have ParquetFieldId metadata",
                field.name()
            );
        }

        // Verify that make_physical on the same schema DOES produce ParquetFieldId (sanity check)
        let data_schema = schema_with_column_mapping();
        let physical_data = data_schema.make_physical(ColumnMappingMode::Id).unwrap();
        let data_field = physical_data.field("phys_col_a").unwrap();
        assert!(
            matches!(
                data_field.get_config_value(&ColumnMetadataKey::ParquetFieldId),
                Some(MetadataValue::Number(_))
            ),
            "make_physical should inject ParquetFieldId for data schemas in Id mode"
        );
    }

    /// Schema with a data column and two partition columns, all with column mapping metadata.
    /// data_col (long) -> phys_data, part_a (string) -> phys_part_a, part_b (integer) ->
    /// phys_part_b
    fn partitioned_schema_with_column_mapping() -> SchemaRef {
        let data_col: StructField = serde_json::from_str(
            r#"{
                "name": "data_col",
                "type": "long",
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 1,
                    "delta.columnMapping.physicalName": "phys_data"
                }
            }"#,
        )
        .unwrap();
        let part_a: StructField = serde_json::from_str(
            r#"{
                "name": "part_a",
                "type": "string",
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 2,
                    "delta.columnMapping.physicalName": "phys_part_a"
                }
            }"#,
        )
        .unwrap();
        let part_b: StructField = serde_json::from_str(
            r#"{
                "name": "part_b",
                "type": "integer",
                "nullable": true,
                "metadata": {
                    "delta.columnMapping.id": 3,
                    "delta.columnMapping.physicalName": "phys_part_b"
                }
            }"#,
        )
        .unwrap();
        schema_ref! {
            (data_col),
            (part_a),
            (part_b),
        }
    }

    #[test]
    fn test_stats_schema_builder_excludes_partition_columns() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let stats_schema = config.stats_schema_builder().build().unwrap();

        let DataType::Struct(inner) = stats_schema.field(MIN_VALUES).unwrap().data_type() else {
            panic!("Expected minValues to be a struct");
        };
        assert!(
            inner.field("phys_data").is_some(),
            "Data column should be present with physical name"
        );
        assert!(
            inner.field("phys_part_a").is_none(),
            "Partition column a should be excluded"
        );
        assert!(
            inner.field("phys_part_b").is_none(),
            "Partition column b should be excluded"
        );
    }

    #[test]
    fn stats_schema_builder_adds_collation_bounds_for_requested_string_columns() {
        // GIVEN: a column-mapped table with a LONG column and a STRING column.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        // WHEN: bounds are requested for both columns under one collation and for the LONG
        // column alone under another.
        let both = vec![column_name!("phys_col_a"), column_name!("phys_col_b")];
        let requested = BTreeMap::from([
            ("test.ASCII_CI.1".to_string(), both),
            (
                "test.ASCII_CI.2".to_string(),
                vec![column_name!("phys_col_a")],
            ),
        ]);
        let stats_schema = config
            .stats_schema_builder()
            .with_collation_stats(&requested)
            .build()
            .unwrap();

        // THEN: the schema gains only the bounds of the STRING column, under the first collation.
        let collation_stats = schema! {
            nullable "test.ASCII_CI.1": {
                nullable MIN_VALUES: { nullable "phys_col_b": STRING },
                nullable MAX_VALUES: { nullable "phys_col_b": STRING },
            },
        };
        let expected = config
            .stats_schema_builder()
            .build()
            .unwrap()
            .add([StructField::nullable(COLLATION_STATS, collation_stats)])
            .unwrap();
        assert_eq!(stats_schema.as_ref(), &expected);
    }

    #[rstest]
    #[case::name_mapped(
        test_schema_flat_with_column_mapping(),
        ColumnMappingMode::Name,
        vec![column_name!("name"), column_name!("missing"), column_name!("id")],
        vec![column_name!("phys_name"), column_name!("phys_id")]
    )]
    #[case::nested_name_mapped(
        test_schema_nested_with_column_mapping(),
        ColumnMappingMode::Name,
        vec![column_name!("info.age"), column_name!("info.missing")],
        vec![column_name!("phys_info.phys_age")]
    )]
    #[case::no_column_mapping(
        test_schema_flat(),
        ColumnMappingMode::None,
        vec![column_name!("id"), column_name!("missing")],
        vec![column_name!("id")]
    )]
    fn resolve_physical_columns_translates_logical_names_and_drops_unresolvable_columns(
        #[case] schema: SchemaRef,
        #[case] mode: ColumnMappingMode,
        #[case] logical: Vec<ColumnName>,
        #[case] expected: Vec<ColumnName>,
        #[values(false, true)] warn_on_error: bool,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(mode)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let physical = config.resolve_physical_columns(&logical, warn_on_error);
        assert_eq!(physical, expected);
    }

    #[rstest]
    fn physical_collation_stats_resolves_columns_per_collation(
        #[values(false, true)] warn_on_error: bool,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let requested = BTreeMap::from([
            (
                "test.ASCII_CI.1".to_string(),
                vec![column_name!("name"), column_name!("missing")],
            ),
            ("test.ASCII_CI.2".to_string(), vec![column_name!("id")]),
        ]);
        let resolved = config.physical_collation_stats(&requested, warn_on_error);
        assert_eq!(
            resolved,
            BTreeMap::from([
                (
                    "test.ASCII_CI.1".to_string(),
                    vec![column_name!("phys_name")]
                ),
                ("test.ASCII_CI.2".to_string(), vec![column_name!("phys_id")]),
            ])
        );
    }

    #[test]
    fn add_collation_stats_output_appends_bounds_to_logical_and_physical_schemas() {
        // GIVEN: a column-mapped table whose stats schemas cover the LONG column.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        let schemas = config
            .build_selected_stats_output_schemas(
                &[column_name!("id")],
                false,
                #[cfg(feature = "geo-type-in-dev")]
                false,
            )
            .unwrap()
            .unwrap();

        // WHEN: bounds are requested for the STRING column under one collation.
        let stats = BTreeMap::from([("test.ASCII_CI.1".to_string(), vec![column_name!("name")])]);
        let output = config
            .add_collation_stats_output(schemas.clone(), &stats)
            .unwrap();

        // THEN: both schemas gain the bounds under the requested collation, named logically in
        // the logical schema and physically in the physical schema.
        let logical_bounds = schema! {
            nullable "test.ASCII_CI.1": {
                nullable MIN_VALUES: { nullable "name": STRING },
                nullable MAX_VALUES: { nullable "name": STRING },
            },
        };
        let physical_bounds = schema! {
            nullable "test.ASCII_CI.1": {
                nullable MIN_VALUES: { nullable "phys_name": STRING },
                nullable MAX_VALUES: { nullable "phys_name": STRING },
            },
        };
        let expected_logical = schemas
            .logical
            .add([StructField::nullable(COLLATION_STATS, logical_bounds)])
            .unwrap();
        let expected_physical = schemas
            .physical
            .add([StructField::nullable(COLLATION_STATS, physical_bounds)])
            .unwrap();
        assert_eq!(output.logical.as_ref(), &expected_logical);
        assert_eq!(output.physical.as_ref(), &expected_physical);
    }

    #[rstest]
    #[case::empty_request(BTreeMap::new())]
    #[case::unresolvable_and_non_string_columns(BTreeMap::from([(
        "test.ASCII_CI.1".to_string(),
        vec![column_name!("missing"), column_name!("data_col")],
    )]))]
    #[case::string_partition_column(BTreeMap::from([(
        "test.ASCII_CI.1".to_string(),
        vec![column_name!("part_a")],
    )]))]
    fn add_collation_stats_output_adds_nothing_without_requested_string_data_columns(
        #[case] collation_stats: BTreeMap<String, Vec<ColumnName>>,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        let schemas = config
            .build_selected_stats_output_schemas(
                &[column_name!("data_col")],
                false,
                #[cfg(feature = "geo-type-in-dev")]
                false,
            )
            .unwrap()
            .unwrap();

        let output = config
            .add_collation_stats_output(schemas.clone(), &collation_stats)
            .unwrap();
        assert_eq!(output.logical, schemas.logical);
        assert_eq!(output.physical, schemas.physical);
    }

    #[test]
    fn test_partition_columns_are_logical_under_column_mapping() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        assert_eq!(config.logical_partition_columns(), ["part_a", "part_b"]);
        let partition_schema = config
            .build_partition_values_parsed_schema()
            .expect("partition schema should be present");
        assert!(partition_schema.field("phys_part_a").is_some());
        assert!(partition_schema.field("phys_part_b").is_some());
        assert!(partition_schema.field("part_a").is_none());
        assert!(partition_schema.field("part_b").is_none());
    }

    #[rstest]
    #[case::none(ColumnMappingMode::None, ["part_a", "part_b"])]
    #[case::name(ColumnMappingMode::Name, ["phys_part_a", "phys_part_b"])]
    #[case::id(ColumnMappingMode::Id, ["phys_part_a", "phys_part_b"])]
    fn test_physical_partition_columns(
        #[case] column_mapping_mode: ColumnMappingMode,
        #[case] expected: [&str; 2],
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(column_mapping_mode)
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        assert_eq!(
            config.physical_partition_columns().collect::<Vec<_>>(),
            expected
        );
    }

    #[rstest]
    fn partition_filtered_schemas_share_fields(
        #[values(
            ColumnMappingMode::None,
            ColumnMappingMode::Name,
            ColumnMappingMode::Id
        )]
        mode: ColumnMappingMode,
        #[values(vec![], vec!["part_a"], vec!["part_b"], vec!["part_a", "part_b"])] partitions: Vec<
            &str,
        >,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(mode)
            .with_partition_columns(partitions.clone())
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let logical = config.logical_schema_without_partition_columns();
        let physical = config.physical_data_schema_without_partition_columns();
        let physical_schema = config.physical_schema();
        assert_eq!(logical.fields().len(), 3 - partitions.len());
        assert_eq!(physical.fields().len(), logical.fields().len());
        for logical_field in config.logical_schema.fields() {
            let physical_field = physical_schema
                .field(logical_field.physical_name(mode))
                .unwrap();
            let retained_logical = logical.field(logical_field.name());
            let retained_physical = physical.field(physical_field.name());
            if partitions.contains(&logical_field.name().as_str()) {
                assert!(retained_logical.is_none());
                assert!(retained_physical.is_none());
            } else {
                assert!(std::ptr::eq(retained_logical.unwrap(), logical_field));
                assert!(std::ptr::eq(retained_physical.unwrap(), physical_field));
            }
        }
    }

    #[test]
    fn test_physical_stats_column_names_excludes_partition_columns() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(partitioned_schema_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let column_names = config.physical_stats_column_names(None).unwrap();
        assert_eq!(column_names, vec![column_name!("phys_data")]);

        // Also verify partition columns are excluded when passed as required columns
        let required = [column_name!("phys_part_a"), column_name!("phys_part_b")];
        let column_names = config.physical_stats_column_names(Some(&required)).unwrap();
        assert_eq!(column_names, vec![column_name!("phys_data")]);
    }

    #[test]
    fn test_physical_stats_column_names_excludes_partition_columns_no_column_mapping() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "data_col": LONG,
                nullable "part_a": STRING,
                nullable "part_b": INTEGER,
            })
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();

        let column_names = config.physical_stats_column_names(None).unwrap();
        assert_eq!(column_names, vec![column_name!("data_col")]);
    }

    #[test]
    fn test_physical_stats_column_names_all_partition_columns_returns_empty() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "part_a": STRING,
                nullable "part_b": INTEGER,
            })
            .with_partition_columns(["part_a", "part_b"])
            .with_protocol(MockProtocolBuilder::new().with_versions(1, 2).build())
            .build();

        let column_names = config.physical_stats_column_names(None).unwrap();
        assert!(column_names.is_empty());
    }

    #[test]
    fn test_physical_stats_column_names_returns_physical_names() {
        // physical_stats_column_names should return physical column names
        let schema = schema_with_column_mapping();
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();

        let column_names = config
            .physical_stats_column_names(None /* required_columns */)
            .unwrap();

        // Should return physical names, not logical names
        assert_eq!(
            column_names,
            vec![column_name!("phys_col_a"), column_name!("phys_col_b"),],
            "Expected physical column names, not logical names"
        );
    }

    /// The skipping gate keeps a `file` column's sub-fields except `checksum`, whose string type
    /// would otherwise admit min/max predicates although it has no min/max statistics, at top
    /// level or nested. A plain string field named `checksum` stays.
    #[test]
    fn test_physical_stats_columns_set_leaves_out_file_checksum() {
        let schema = schema_ref! {
            nullable "id": LONG,
            nullable "f": (DataType::file_type()),
            nullable "s": {
                nullable "f": (DataType::file_type()),
                nullable "checksum": STRING,
            },
        };
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::FileTypePreview])
                    .build(),
            )
            .build();
        let mut columns: Vec<_> = config
            .physical_stats_columns_set(None)
            .unwrap()
            .into_iter()
            .map(|col| col.to_string())
            .collect();
        columns.sort();
        let file_columns = |prefix: &str| {
            ["content_type", "inline", "offset", "size", "uri"]
                .map(|name| format!("{prefix}.{name}"))
        };
        let mut expected = [file_columns("f"), file_columns("s.f")].concat();
        expected.extend(["id".to_string(), "s.checksum".to_string()]);
        expected.sort();
        assert_eq!(columns, expected);
    }

    #[test]
    fn test_physical_stats_column_names_with_data_skipping_stats_columns() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_nested_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_properties([("delta.dataSkippingStatsColumns", "id,info.name")])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        let column_names = config.physical_stats_column_names(None).unwrap();
        assert_eq!(
            column_names,
            vec![column_name!("phys_id"), column_name!("phys_info.phys_name"),],
        );
    }

    #[test]
    fn test_physical_stats_column_names_skips_nonexistent_data_skipping_stats_column() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_nested_with_column_mapping())
            .with_column_mapping(ColumnMappingMode::Name)
            .with_properties([("delta.dataSkippingStatsColumns", "id,nonexistent")])
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        let column_names = config.physical_stats_column_names(None).unwrap();
        assert_eq!(column_names, vec![column_name!("phys_id")],);
    }

    #[rstest]
    // --- flat schema ---
    #[case::flat_none(
        test_schema_flat(),
        ColumnMappingMode::None,
        vec![column_name!("id"), column_name!("name")],
    )]
    #[case::flat_name(
        test_schema_flat_with_column_mapping(),
        ColumnMappingMode::Name,
        vec![column_name!("phys_id"), column_name!("phys_name")],
    )]
    #[case::flat_id(
        test_schema_flat_with_column_mapping(),
        ColumnMappingMode::Id,
        vec![column_name!("phys_id"), column_name!("phys_name")],
    )]
    // --- nested schema (includes map/array inside struct as leaf columns) ---
    #[case::nested_none(
        test_schema_nested(),
        ColumnMappingMode::None,
        vec![
            column_name!("id"),
            column_name!("info.name"),
            column_name!("info.age"),
            column_name!("info.tags"),
            column_name!("info.scores"),
        ],
    )]
    #[case::nested_name(
        test_schema_nested_with_column_mapping(),
        ColumnMappingMode::Name,
        vec![
            column_name!("phys_id"),
            column_name!("phys_info.phys_name"),
            column_name!("phys_info.phys_age"),
            column_name!("phys_info.phys_tags"),
            column_name!("phys_info.phys_scores"),
        ],
    )]
    #[case::nested_id(
        test_schema_nested_with_column_mapping(),
        ColumnMappingMode::Id,
        vec![
            column_name!("phys_id"),
            column_name!("phys_info.phys_name"),
            column_name!("phys_info.phys_age"),
            column_name!("phys_info.phys_tags"),
            column_name!("phys_info.phys_scores"),
        ],
    )]
    // --- schema with map (included as leaf for nullCount stats) ---
    #[case::map_none(
        test_schema_with_map(),
        ColumnMappingMode::None,
        vec![column_name!("id"), column_name!("entries"), column_name!("name")],
    )]
    #[case::map_name(
        test_schema_with_map_and_column_mapping(),
        ColumnMappingMode::Name,
        vec![column_name!("phys_id"), column_name!("phys_entries"), column_name!("phys_name")],
    )]
    #[case::map_id(
        test_schema_with_map_and_column_mapping(),
        ColumnMappingMode::Id,
        vec![column_name!("phys_id"), column_name!("phys_entries"), column_name!("phys_name")],
    )]
    // --- schema with array (included as leaf for nullCount stats) ---
    #[case::array_none(
        test_schema_with_array(),
        ColumnMappingMode::None,
        vec![column_name!("id"), column_name!("items"), column_name!("name")],
    )]
    #[case::array_name(
        test_schema_with_array_and_column_mapping(),
        ColumnMappingMode::Name,
        vec![column_name!("phys_id"), column_name!("phys_items"), column_name!("phys_name")],
    )]
    #[case::array_id(
        test_schema_with_array_and_column_mapping(),
        ColumnMappingMode::Id,
        vec![column_name!("phys_id"), column_name!("phys_items"), column_name!("phys_name")],
    )]
    fn test_physical_stats_column_names_all_schemas(
        #[case] schema: SchemaRef,
        #[case] mode: ColumnMappingMode,
        #[case] expected_physical: Vec<ColumnName>,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema)
            .with_column_mapping(mode)
            .with_protocol(MockProtocolBuilder::new().with_versions(2, 5).build())
            .build();
        let physical_names = config.physical_stats_column_names(None).unwrap();
        assert_eq!(
            physical_names, expected_physical,
            "Incorrect physical column names for mode '{mode:?}'"
        );
    }

    #[test]
    fn test_clustered_table_writes() {
        // ClusteredTable requires DomainMetadata to be supported
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::ClusteredTable, TableFeature::DomainMetadata])
                    .build(),
            )
            .build();
        assert!(
            config.ensure_operation_supported(Operation::Write).is_ok(),
            "ClusteredTable with DomainMetadata should be supported for writes"
        );
    }

    // V3 supported + property set -> partition column materialized into the write schema;
    // V3 supported but property unset -> partition column stripped from the write schema.
    #[rstest]
    #[case::v3_enabled(
        &[(ENABLE_ICEBERG_COMPAT_V3, "true"), (ENABLE_ROW_TRACKING, "true")],
        // pcol is included, meaning we expect the partition col to be materialized to disk.
        vec!["value", "pcol"],
    )]
    #[case::v3_supported_but_property_unset(&[], vec!["value"])]
    fn test_physical_write_schema_materializes_pv_when_iceberg_compat_v3_enabled(
        #[case] extra_props: &[(&str, &str)],
        #[case] expected_field_names: Vec<&str>,
    ) {
        // Partitioned schema: one data col + one partition col. No column mapping, so physical
        // names equal logical names.
        // IcebergCompatV3 requires column mapping. This test bypasses that requirement for
        // convenience.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "value": INTEGER,
                nullable "pcol": STRING,
            })
            .with_partition_columns(["pcol"])
            .with_properties(extra_props)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::IcebergCompatV3,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ])
                    .build(),
            )
            .build();

        let write_schema = config.physical_write_schema().unwrap();
        // This is the final check: whether the partition column `pcol` is present in the
        // physical schema as expected.
        let field_names: Vec<&str> = write_schema.fields().map(|f| f.name.as_str()).collect();
        assert_eq!(field_names, expected_field_names);
    }

    #[test]
    fn test_physical_write_schema_strips_void_columns() {
        // Pins the invariant that `physical_write_schema()` strips void columns from the
        // returned schema (top level and nested), so callers receive a Parquet-writable
        // schema without needing to apply `strip_void_from_schema` themselves.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! {
                nullable "id": INTEGER,
                nullable "v": VOID,
                nullable "s": {
                    nullable "a": INTEGER,
                    nullable "nested_void": VOID,
                },
            })
            .build();

        let write_schema = config.physical_write_schema().unwrap();

        // Top-level void is dropped.
        let top_names: Vec<&str> = write_schema.fields().map(|f| f.name().as_str()).collect();
        assert_eq!(top_names, vec!["id", "s"]);

        // Nested void is also dropped, leaving only `a` inside `s`.
        let s_field = write_schema.field("s").expect("s present after strip");
        let DataType::Struct(s_inner) = s_field.data_type() else {
            panic!("s should still be a struct");
        };
        let s_names: Vec<&str> = s_inner.fields().map(|f| f.name().as_str()).collect();
        assert_eq!(s_names, vec!["a"]);
    }

    #[test]
    fn test_iceberg_compat_v3_write_supported() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_properties([
                (ENABLE_ICEBERG_COMPAT_V3, "true"),
                (ENABLE_ROW_TRACKING, "true"),
            ])
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        TableFeature::IcebergCompatV3,
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ])
                    .build(),
            )
            .build();
        config
            .ensure_operation_supported(Operation::Write)
            .expect("V3 write should be supported once kernel_support flips to Supported");
    }

    #[rstest]
    #[case::unset(None, false)]
    #[case::true_(Some("true"), true)]
    #[case::false_(Some("false"), false)]
    fn test_iceberg_compat_v3_enablement_follows_table_property(
        #[case] property_value: Option<&str>,
        #[case] expected_enabled: bool,
    ) {
        let extra = property_value
            .map(|v| vec![(ENABLE_ICEBERG_COMPAT_V3, v)])
            .unwrap_or_default();
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_properties(&extra)
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        TableFeature::IcebergCompatV3,
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ])
                    .build(),
            )
            .build();
        assert_eq!(
            config
                .is_feature_enabled(&TableFeature::IcebergCompatV3)
                .unwrap(),
            expected_enabled,
        );
    }

    #[rstest]
    #[case::column_mapping_not_supported(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        None,
        vec![],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        Some("requires 'columnMapping' to be enabled"),
    )]
    #[case::column_mapping_mode_none(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::None),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        // column mapping mode = none is considered as not enabled.
        Some("requires 'columnMapping' to be enabled"),
    )]
    // RowTracking feature supported but `delta.enableRowTracking` is unset, so it's not enabled.
    #[case::row_tracking_not_enabled(
        &[(ENABLE_ICEBERG_COMPAT_V3, "true")],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        Some("requires 'rowTracking' to be enabled"),
    )]
    #[case::with_iceberg_compat_v1_enabled(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ICEBERG_COMPAT_V1, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::IcebergCompatV1,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        Some("requires 'icebergCompatV1' to not be enabled"),
    )]
    #[case::with_iceberg_compat_v2_enabled(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ICEBERG_COMPAT_V2, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::IcebergCompatV2,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        Some("requires 'icebergCompatV2' to not be enabled"),
    )]
    // Positive paths for both supported column-mapping modes (`name` and `id`).
    #[case::all_satisfied_cm_name_mode(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        None,
    )]
    #[case::all_satisfied_cm_id_mode(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::Id),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        None,
    )]
    fn test_iceberg_compat_v3_feature_requirements(
        #[case] props: &[(&str, &str)],
        #[case] cm_mode: Option<ColumnMappingMode>,
        #[case] reader_features: Vec<TableFeature>,
        #[case] writer_features: Vec<TableFeature>,
        #[case] expected_error_substring: Option<&str>,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_for_column_mapping(cm_mode))
            .with_properties(props)
            .with_column_mapping(cm_mode)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features(&reader_features)
                    .with_writer_features(&writer_features)
                    .build(),
            )
            .build();
        let result = config.validate_feature_requirements(&TableFeature::IcebergCompatV3, true);
        match expected_error_substring {
            Some(msg) => assert_result_error_with_message(result, msg),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    // `validate_feature_requirements` reads only `feature_requirements`, which is compiled
    // regardless of the `adaptive-metadata-in-dev` gate, so these cases run in the default build.
    // See the adaptiveMetadata RFC (delta-io/delta#6978) for the enablement rules being checked.
    #[rstest]
    #[case::all_satisfied(
        all_adaptive_metadata_props(),
        Some(ColumnMappingMode::Id),
        all_adaptive_metadata_deps(),
        None
    )]
    // Column mapping enabled but in `name` mode -> the `id`-mode Custom check fires.
    #[case::cm_name_mode_rejected(
        all_adaptive_metadata_props(),
        Some(ColumnMappingMode::Name),
        all_adaptive_metadata_deps(),
        Some("column mapping in 'id' mode")
    )]
    #[case::cm_none_mode_rejected(
        all_adaptive_metadata_props(),
        Some(ColumnMappingMode::None),
        all_adaptive_metadata_deps(),
        Some("explicit mapping mode")
    )]
    #[case::cm_mode_absent(
        all_adaptive_metadata_props(),
        None,
        all_adaptive_metadata_deps(),
        Some("requires 'columnMapping' to be enabled")
    )]
    // Column mapping feature absent entirely -> the `Enabled(ColumnMapping)` arm fires first.
    #[case::column_mapping_not_supported(
        all_adaptive_metadata_props(),
        None,
        adaptive_metadata_deps_without(TableFeature::ColumnMapping),
        Some("requires 'columnMapping' to be enabled")
    )]
    #[case::row_tracking_not_enabled(
        adaptive_metadata_props_without(ENABLE_ROW_TRACKING),
        Some(ColumnMappingMode::Id),
        all_adaptive_metadata_deps(),
        Some("requires 'rowTracking' to be enabled")
    )]
    #[case::domain_metadata_not_supported(
        all_adaptive_metadata_props(),
        Some(ColumnMappingMode::Id),
        adaptive_metadata_deps_without(TableFeature::DomainMetadata),
        Some("requires 'domainMetadata' to be enabled")
    )]
    #[case::deletion_vectors_not_enabled(
        adaptive_metadata_props_without(ENABLE_DELETION_VECTORS),
        Some(ColumnMappingMode::Id),
        all_adaptive_metadata_deps(),
        Some("requires 'deletionVectors' to be enabled")
    )]
    #[case::in_commit_timestamp_not_enabled(
        adaptive_metadata_props_without(ENABLE_IN_COMMIT_TIMESTAMPS),
        Some(ColumnMappingMode::Id),
        all_adaptive_metadata_deps(),
        Some("requires 'inCommitTimestamp' to be enabled")
    )]
    // adaptiveMetadata and v2Checkpoint are mutually exclusive -> the NotSupported arm fires.
    #[case::v2_checkpoint_supported_rejected(
        all_adaptive_metadata_props(),
        Some(ColumnMappingMode::Id),
        adaptive_metadata_deps_with(TableFeature::V2Checkpoint),
        Some("requires 'v2Checkpoint' to not be supported")
    )]
    #[case::unrecognized_mapping_mode(
        all_adaptive_metadata_props().into_iter().chain([("delta.columnMapping.mode", "custom")]).collect(),
        None,
        all_adaptive_metadata_deps(),
        Some("Invalid value 'custom' for table property 'delta.columnMapping.mode'")
    )]
    // A raw mode in `props` overrides the lowercase value `cm_mode` stores, while `cm_mode` still
    // picks the schema annotations.
    #[case::mixed_case_id_mode(
        all_adaptive_metadata_props().into_iter().chain([("delta.columnMapping.mode", "Id")]).collect(),
        Some(ColumnMappingMode::Id),
        all_adaptive_metadata_deps(),
        None
    )]
    #[case::mixed_case_none_mode_rejected(
        all_adaptive_metadata_props().into_iter().chain([("delta.columnMapping.mode", "None")]).collect(),
        Some(ColumnMappingMode::None),
        all_adaptive_metadata_deps(),
        None
    )]
    fn test_adaptive_metadata_feature_requirements(
        #[case] props: Vec<(&str, &str)>,
        #[case] cm_mode: Option<ColumnMappingMode>,
        #[case] deps: Vec<TableFeature>,
        #[case] expected_error_substring: Option<&str>,
    ) {
        // Reader+writer features (adaptiveMetadata-preview itself, columnMapping, deletionVectors)
        // must appear in both protocol lists to count as supported.
        let reader_features: Vec<TableFeature> =
            std::iter::once(TableFeature::AdaptiveMetadataPreview)
                .chain(
                    deps.iter()
                        .filter(|f| f.feature_type() == FeatureType::ReaderWriter)
                        .cloned(),
                )
                .collect();
        let writer_features: Vec<TableFeature> =
            std::iter::once(TableFeature::AdaptiveMetadataPreview)
                .chain(deps.iter().cloned())
                .collect();
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_for_column_mapping(cm_mode))
            .with_column_mapping(cm_mode)
            .with_properties(&props)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features(&reader_features)
                    .with_writer_features(&writer_features)
                    .build(),
            )
            .try_build();
        let result = config.and_then(|config| {
            config.validate_feature_requirements(&TableFeature::AdaptiveMetadataPreview, true)
        });
        let stored_mode = props
            .iter()
            .find_map(|(key, value)| (*key == "delta.columnMapping.mode").then_some(*value))
            .or_else(|| {
                cm_mode.map(|mode| match mode {
                    ColumnMappingMode::None => "none",
                    ColumnMappingMode::Name => "name",
                    ColumnMappingMode::Id => "id",
                })
            });
        if stored_mode.is_some_and(|mode| {
            mode.parse::<ColumnMappingMode>()
                .is_ok_and(|mode| mode != ColumnMappingMode::Id)
        }) && deps.contains(&TableFeature::ColumnMapping)
        {
            let Error::Delta(error) = result.unwrap_err() else {
                panic!("expected Delta error")
            };
            assert_eq!(
                error.condition(),
                DeltaErrorCondition::DeltaAdaptiveMetadataRequiresColumnMappingIdMode
            );
            assert_eq!(error.sql_state(), Some("42000"));
            let parameters: Vec<_> = error
                .parameters()
                .iter()
                .map(|p| (p.name(), p.value()))
                .collect();
            assert_eq!(
                parameters,
                vec![
                    ("feature", "adaptiveMetadata-preview"),
                    ("prop", "delta.columnMapping.mode"),
                    ("mode", stored_mode.unwrap()),
                ]
            );
            assert!(std::error::Error::source(&error).is_some());
            return;
        }
        match expected_error_substring {
            Some(msg) => assert_result_error_with_message(result, msg),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    /// The table properties that enable adaptiveMetadata-preview's property-gated dependencies.
    fn all_adaptive_metadata_props() -> Vec<(&'static str, &'static str)> {
        vec![
            (ENABLE_ROW_TRACKING, "true"),
            (ENABLE_DELETION_VECTORS, "true"),
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
        ]
    }

    /// The adaptiveMetadata-preview enabling properties with `excluded` removed, to drive the
    /// "dependency not enabled" requirement checks.
    fn adaptive_metadata_props_without(excluded: &str) -> Vec<(&'static str, &'static str)> {
        all_adaptive_metadata_props()
            .into_iter()
            .filter(|(k, _)| *k != excluded)
            .collect()
    }

    /// The full set of adaptiveMetadata-preview dependency features.
    fn all_adaptive_metadata_deps() -> Vec<TableFeature> {
        vec![
            TableFeature::ColumnMapping,
            TableFeature::DeletionVectors,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
            TableFeature::InCommitTimestamp,
        ]
    }

    /// The adaptiveMetadata-preview dependencies with `excluded` removed, to drive the
    /// "dependency not supported" requirement checks.
    fn adaptive_metadata_deps_without(excluded: TableFeature) -> Vec<TableFeature> {
        all_adaptive_metadata_deps()
            .into_iter()
            .filter(|f| *f != excluded)
            .collect()
    }

    /// The full set of adaptiveMetadata-preview dependencies plus `extra`, to drive the
    /// "conflicting feature must not be supported" requirement checks.
    fn adaptive_metadata_deps_with(extra: TableFeature) -> Vec<TableFeature> {
        let mut deps = all_adaptive_metadata_deps();
        deps.push(extra);
        deps
    }

    /// Which adaptive metadata name a table lists next to an Iceberg-native V4 name.
    enum ListedAdaptiveMetadata {
        Matching,
        Other,
        Missing,
    }

    /// The result of validating an Iceberg-native V4 name's requirements.
    enum Outcome {
        Valid,
        AdaptiveMetadataNotEnabled,
        WriterFeatureNotAllowed,
    }

    #[rstest]
    #[case::all_satisfied(ListedAdaptiveMetadata::Matching, None, Outcome::Valid)]
    #[case::checkpoint_protection(
        ListedAdaptiveMetadata::Matching,
        Some(TableFeature::CheckpointProtection),
        Outcome::Valid
    )]
    #[case::missing_adaptive_metadata(
        ListedAdaptiveMetadata::Missing,
        None,
        Outcome::AdaptiveMetadataNotEnabled
    )]
    #[case::mismatched_adaptive_metadata(
        ListedAdaptiveMetadata::Other,
        None,
        Outcome::AdaptiveMetadataNotEnabled
    )]
    #[case::non_allow_listed_writer_feature(
        ListedAdaptiveMetadata::Matching,
        Some(TableFeature::AllowColumnDefaults),
        Outcome::WriterFeatureNotAllowed
    )]
    fn test_iceberg_native_v4_feature_requirements(
        #[case] listed: ListedAdaptiveMetadata,
        #[case] extra_writer_feature: Option<TableFeature>,
        #[case] outcome: Outcome,
        // (Iceberg-native V4 name, its matching adaptive metadata name, another adaptive
        // metadata name)
        #[values(
            (
                TableFeature::IcebergNativeV4Preview,
                TableFeature::AdaptiveMetadataPreview,
                TableFeature::AdaptiveMetadata
            ),
            (
                TableFeature::IcebergNativeV4,
                TableFeature::AdaptiveMetadata,
                TableFeature::AdaptiveMetadataPreview
            ),
            (
                TableFeature::IcebergNativeV4Dev,
                TableFeature::AdaptiveMetadataDev,
                TableFeature::AdaptiveMetadata
            )
        )]
        names: (TableFeature, TableFeature, TableFeature),
    ) {
        let (iceberg_native_v4, matching, other) = names;
        let listed_adaptive_metadata = match listed {
            ListedAdaptiveMetadata::Matching => Some(matching.clone()),
            ListedAdaptiveMetadata::Other => Some(other),
            ListedAdaptiveMetadata::Missing => None,
        };
        let expected_error = match outcome {
            Outcome::Valid => None,
            Outcome::AdaptiveMetadataNotEnabled => {
                Some(format!("requires '{matching}' to be enabled"))
            }
            Outcome::WriterFeatureNotAllowed => Some(format!(
                "Feature '{iceberg_native_v4}' requires 'allowColumnDefaults' to not be supported"
            )),
        };
        let features = listed_adaptive_metadata
            .into_iter()
            .chain(extra_writer_feature)
            .chain([iceberg_native_v4.clone()]);
        let config = MockTableConfigurationBuilder::new()
            .with_protocol(MockProtocolBuilder::new().with_features(features).build())
            .build();
        let result = config.validate_feature_requirements(&iceberg_native_v4, true);
        match expected_error {
            Some(msg) => assert_result_error_with_message(result, &msg),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    #[test]
    fn test_iceberg_native_v4_with_invariants_enabled() {
        let mut field = StructField::nullable("value", DataType::INTEGER);
        field.metadata.insert(
            crate::schema::ColumnMetadataKey::Invariants.as_ref().into(),
            crate::schema::MetadataValue::String(
                r#"{"expression": {"expression": "value > 0"}}"#.to_string(),
            ),
        );
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! { (field) })
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::AdaptiveMetadataPreview,
                        TableFeature::IcebergNativeV4Preview,
                        TableFeature::Invariants,
                    ])
                    .build(),
            )
            .build();
        let result =
            config.validate_feature_requirements(&TableFeature::IcebergNativeV4Preview, true);
        assert_result_error_with_message(result, "requires 'invariants' to not be enabled");
    }

    #[test]
    fn test_iceberg_native_v4_with_invariants_supported_but_not_enabled() {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! { not_null "value": INTEGER })
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([
                        TableFeature::AdaptiveMetadataPreview,
                        TableFeature::IcebergNativeV4Preview,
                        TableFeature::Invariants,
                    ])
                    .build(),
            )
            .build();
        let result =
            config.validate_feature_requirements(&TableFeature::IcebergNativeV4Preview, true);
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::unset(None, false)]
    #[case::true_(Some("true"), true)]
    #[case::false_(Some("false"), false)]
    fn test_iceberg_native_v4_enablement_follows_table_property(
        #[case] property_value: Option<&str>,
        #[case] expected_enabled: bool,
    ) {
        let properties = property_value
            .map(|v| vec![(ENABLE_ICEBERG_NATIVE_V4, v)])
            .unwrap_or_default();
        let config = MockTableConfigurationBuilder::new()
            .with_properties(&properties)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::IcebergNativeV4Preview])
                    .build(),
            )
            .build();
        assert!(config.is_feature_supported(&TableFeature::IcebergNativeV4Preview));
        assert_eq!(
            config
                .is_feature_enabled(&TableFeature::IcebergNativeV4Preview)
                .unwrap(),
            expected_enabled,
        );
    }

    // IcebergCompatV1/V2/V3 are pairwise mutually exclusive.
    #[rstest]
    #[case::v1_rejects_v2(
        TableFeature::IcebergCompatV1,
        TableFeature::IcebergCompatV2,
        "requires 'icebergCompatV2' to not be enabled"
    )]
    #[case::v1_rejects_v3(
        TableFeature::IcebergCompatV1,
        TableFeature::IcebergCompatV3,
        "requires 'icebergCompatV3' to not be enabled"
    )]
    #[case::v2_rejects_v1(
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV1,
        "requires 'icebergCompatV1' to not be enabled"
    )]
    #[case::v2_rejects_v3(
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        "requires 'icebergCompatV3' to not be enabled"
    )]
    #[case::v3_rejects_v1(
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergCompatV1,
        "requires 'icebergCompatV1' to not be enabled"
    )]
    #[case::v3_rejects_v2(
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergCompatV2,
        "requires 'icebergCompatV2' to not be enabled"
    )]
    fn test_iceberg_compat_mutual_exclusion(
        #[case] feature_to_enable: TableFeature,
        #[case] conflicting_feature: TableFeature,
        #[case] expected_error_substring: &str,
    ) {
        // Map each IcebergCompat feature to the table property that enables it.
        let conflicting_enable_property = match conflicting_feature {
            TableFeature::IcebergCompatV1 => ENABLE_ICEBERG_COMPAT_V1,
            TableFeature::IcebergCompatV2 => ENABLE_ICEBERG_COMPAT_V2,
            TableFeature::IcebergCompatV3 => ENABLE_ICEBERG_COMPAT_V3,
            ref other => panic!("unexpected feature in iceberg-compat exclusion test: {other:?}"),
        };
        // V3 also requires Column mapping and RowTracking enabled; enable them unconditionally so
        // V3 cases reach the mutual-exclusion check.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_properties([
                (conflicting_enable_property, "true"),
                (ENABLE_ROW_TRACKING, "true"),
            ])
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        feature_to_enable.clone(),
                        conflicting_feature,
                        TableFeature::ColumnMapping,
                        TableFeature::RowTracking,
                        TableFeature::DomainMetadata,
                    ])
                    .build(),
            )
            .build();
        assert_result_error_with_message(
            config.validate_feature_requirements(&feature_to_enable, true),
            expected_error_substring,
        );
    }

    // V2's feature_requirements: ColumnMapping enabled, and V1/V3/DeletionVectors not enabled.
    #[rstest]
    #[case::column_mapping_not_supported(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true")],
        None,
        vec![],
        vec![TableFeature::IcebergCompatV2],
        Some("requires 'columnMapping' to be enabled"),
    )]
    #[case::column_mapping_mode_none(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true")],
        Some(ColumnMappingMode::None),
        vec![TableFeature::ColumnMapping],
        vec![TableFeature::IcebergCompatV2, TableFeature::ColumnMapping],
        Some("requires 'columnMapping' to be enabled"),
    )]
    #[case::with_iceberg_compat_v1_enabled(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true"), (ENABLE_ICEBERG_COMPAT_V1, "true")],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV2,
            TableFeature::IcebergCompatV1,
            TableFeature::ColumnMapping,
        ],
        Some("requires 'icebergCompatV1' to not be enabled"),
    )]
    #[case::with_iceberg_compat_v3_enabled(
        &[
            (ENABLE_ICEBERG_COMPAT_V2, "true"),
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![
            TableFeature::IcebergCompatV2,
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
        Some("requires 'icebergCompatV3' to not be enabled"),
    )]
    #[case::with_deletion_vectors_enabled(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true"), (ENABLE_DELETION_VECTORS, "true")],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping, TableFeature::DeletionVectors],
        vec![
            TableFeature::IcebergCompatV2,
            TableFeature::ColumnMapping,
            TableFeature::DeletionVectors,
        ],
        Some("requires 'deletionVectors' to not be enabled"),
    )]
    #[case::all_satisfied_cm_name_mode(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true")],
        Some(ColumnMappingMode::Name),
        vec![TableFeature::ColumnMapping],
        vec![TableFeature::IcebergCompatV2, TableFeature::ColumnMapping],
        None,
    )]
    #[case::all_satisfied_cm_id_mode(
        &[(ENABLE_ICEBERG_COMPAT_V2, "true")],
        Some(ColumnMappingMode::Id),
        vec![TableFeature::ColumnMapping],
        vec![TableFeature::IcebergCompatV2, TableFeature::ColumnMapping],
        None,
    )]
    fn test_iceberg_compat_v2_feature_requirements(
        #[case] props: &[(&str, &str)],
        #[case] cm_mode: Option<ColumnMappingMode>,
        #[case] reader_features: Vec<TableFeature>,
        #[case] writer_features: Vec<TableFeature>,
        #[case] expected_error_substring: Option<&str>,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_for_column_mapping(cm_mode))
            .with_properties(props)
            .with_column_mapping(cm_mode)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features(&reader_features)
                    .with_writer_features(&writer_features)
                    .build(),
            )
            .build();
        let result = config.validate_feature_requirements(&TableFeature::IcebergCompatV2, true);
        match expected_error_substring {
            Some(msg) => assert_result_error_with_message(result, msg),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    #[rstest]
    fn iceberg_compat_v2_rejects_unsupported_type_when_consumed(
        #[values(Operation::Scan, Operation::Cdf)] operation: Operation,
    ) {
        // GIVEN: a valid Delta schema contains a type IcebergCompatV2 cannot represent.
        let config = MockTableConfigurationBuilder::new()
            .with_schema(schema! { nullable "maybe": VOID })
            .with_properties([(ENABLE_ICEBERG_COMPAT_V2, "true")])
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::IcebergCompatV2])
                    .build(),
            )
            .try_build()
            .unwrap();

        // WHEN: metadata is loaded without consuming Iceberg compatibility.
        config
            .ensure_operation_supported(Operation::SnapshotLoad)
            .unwrap();

        // THEN: consuming the feature retains the upstream Delta condition and its source.
        let Error::Delta(error) = config.ensure_operation_supported(operation).unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE"
        );
        assert_eq!(error.parameters()[0].value(), "2");
        assert_eq!(error.parameters()[1].value(), "void");
        let source = error.try_into_kernel_error().unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(_)
        ));
    }

    /// IcebergCompatV2 implies partition-column materialization and the `numRecords` stat
    /// requirement, matching V3.
    #[test]
    fn test_iceberg_compat_v2_implies_materialization_and_num_records() {
        let v2 = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat_with_column_mapping())
            .with_properties([(ENABLE_ICEBERG_COMPAT_V2, "true")])
            .with_column_mapping(ColumnMappingMode::Name)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_reader_features([TableFeature::ColumnMapping])
                    .with_writer_features([
                        TableFeature::IcebergCompatV2,
                        TableFeature::ColumnMapping,
                    ])
                    .build(),
            )
            .build();
        assert!(v2.should_materialize_partition_columns().unwrap());
        assert!(v2.requires_stats_num_records().unwrap());

        let plain = MockTableConfigurationBuilder::new()
            .with_schema(test_schema_flat())
            .build();
        assert!(!plain.should_materialize_partition_columns().unwrap());
        assert!(!plain.requires_stats_num_records().unwrap());
    }

    #[rstest]
    #[case::iceberg_compat_v3_supported(&[], None)]
    #[case::iceberg_compat_v3_enabled(
        &[
            (ENABLE_ICEBERG_COMPAT_V3, "true"),
            (ENABLE_ROW_TRACKING, "true"),
        ],
        Some("icebergCompatV3"),
    )]
    fn validate_feature_support_for_remove_respects_iceberg_compat_v3_enablement(
        #[case] properties: &[(&str, &str)],
        #[case] expected_error: Option<&str>,
    ) {
        let config = MockTableConfigurationBuilder::new()
            .with_properties(properties)
            .with_protocol(
                MockProtocolBuilder::new()
                    .with_features([TableFeature::IcebergCompatV3, TableFeature::RowTracking])
                    .build(),
            )
            .build();
        let result = config.validate_feature_support_for_remove();
        if let Some(expected_error) = expected_error {
            assert_result_error_with_message(result, expected_error);
        } else {
            assert!(result.is_ok(), "expected Ok, got {result:?}");
        }
    }
}
