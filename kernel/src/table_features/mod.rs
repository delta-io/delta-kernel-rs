use std::collections::HashSet;
use std::sync::LazyLock;

pub use column_mapping::ColumnMappingMode;
#[internal_api]
pub(crate) use column_mapping::get_any_level_column_physical_name;
#[deprecated = "Enable internal-api and use TableConfiguration instead"]
pub use column_mapping::validate_schema_column_mapping;
pub(crate) use column_mapping::{
    StaleAnnotationPolicy, column_mapping_mode, get_column_mapping_mode_from_properties,
    physical_to_logical_column_name_and_type, schema_has_column_mapping_metadata,
    strip_stray_column_mapping_metadata, try_assign_flat_column_mapping_info,
    validate_and_extract_column_mapping_annotations, validate_column_mapping_id,
};
#[internal_api]
pub(crate) use column_mapping::{assign_column_mapping_metadata, find_max_column_id_in_schema};
use delta_kernel_derive::internal_api;
#[cfg(feature = "geo-type-in-dev")]
pub(crate) use geospatial::{schema_contains_geospatial, validate_geospatial_feature_support};
pub(crate) use iceberg_compat::v2::V2_VALIDATOR;
pub(crate) use iceberg_compat::v3::V3_VALIDATOR;
#[cfg(feature = "adaptive-metadata-in-dev")]
pub(crate) use iceberg_compat::v4::V4_VALIDATOR;
pub(crate) use iceberg_compat::{
    IcebergCompatValidationContext, validate_iceberg_compat_if_needed,
};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use strum::{
    AsRefStr, Display as StrumDisplay, EnumCount, EnumIter, EnumString, IntoEnumIterator as _,
};
pub(crate) use timestamp_ntz::{
    schema_contains_timestamp_ntz, validate_timestamp_ntz_feature_support,
};

use crate::actions::Protocol;
use crate::expressions::Scalar;
use crate::schema::derive_macro_utils::ToDataType;
use crate::schema::variant_utils::schema_contains_variant_type;
use crate::schema::{DataType, Schema, schema_has_invariants};
use crate::table_properties::{CheckpointPolicy, TableProperties};
use crate::utils::require;
use crate::{DeltaError, KernelError, KernelResult, Result};

mod column_mapping;
#[cfg(feature = "geo-type-in-dev")]
mod geospatial;
mod iceberg_compat;
mod timestamp_ntz;

/// Minimum reader/writer protocol version that the kernel can handle.
pub const MIN_VALID_RW_VERSION: i32 = 1;

/// Maximum reader protocol version that the kernel can handle.
pub const MAX_VALID_READER_VERSION: i32 = 3;

/// Maximum writer protocol version that the kernel can handle.
pub const MAX_VALID_WRITER_VERSION: i32 = 7;

/// Minimum reader version for tables that use table features.
/// When set to 3, the protocol requires an explicit `readerFeatures` array.
pub const TABLE_FEATURES_MIN_READER_VERSION: i32 = 3;

/// Minimum writer version for tables that use table features.
/// When set to 7, the protocol requires an explicit `writerFeatures` array.
pub const TABLE_FEATURES_MIN_WRITER_VERSION: i32 = 7;

/// Prefix for table feature override properties.
/// Properties with this prefix (e.g., `delta.feature.deletionVectors`) are used to
/// explicitly turn on support for the feature in the protocol.
pub const SET_TABLE_FEATURE_SUPPORTED_PREFIX: &str = "delta.feature.";

/// Value to add support for a table feature when used with [`SET_TABLE_FEATURE_SUPPORTED_PREFIX`].
/// Example: `"delta.feature.deletionVectors" -> "supported"`
pub const SET_TABLE_FEATURE_SUPPORTED_VALUE: &str = "supported";

/// Table features represent protocol capabilities required to correctly read or write a given
/// table.
/// - Readers must implement all features required for correct table reads.
/// - Writers must implement all features required for correct table writes.
///
/// Each variant corresponds to one such feature. A feature is either:
/// - **ReaderWriter** (must be supported by both readers and writers), or
/// - **WriterOnly** (applies only to writers).
/// There are no ReaderOnly features. See `TableFeature::feature_type` for the category of each.
///
/// The kernel currently supports all reader features.
#[derive(
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Eq,
    PartialEq,
    EnumString,
    StrumDisplay,
    AsRefStr,
    EnumCount,
    Hash,
)]
#[strum(serialize_all = "camelCase")]
#[serde(rename_all = "camelCase")]
#[internal_api]
#[derive(EnumIter)]
// ^^ We must derive EnumIter only after internal_api adjusts visibility. Otherwise, internal-api
// builds will fail because the now-public `TableFeature::iter()` returns a pub(crate) type.
pub(crate) enum TableFeature {
    //////////////////////////
    // Writer-only features //
    //////////////////////////
    /// Append Only Tables
    AppendOnly,
    /// Table invariants
    Invariants,
    /// Check constraints on columns
    CheckConstraints,
    /// Protects checkpoints and JSON logs.
    CheckpointProtection,
    /// CDF on a table
    ChangeDataFeed,
    /// Columns with generated values
    GeneratedColumns,
    /// ID Columns
    IdentityColumns,
    /// Monotonically increasing timestamps in the CommitInfo
    InCommitTimestamp,
    /// Row tracking on tables
    RowTracking,
    /// domain specific metadata
    DomainMetadata,
    /// Iceberg V1 compatibility support
    IcebergCompatV1,
    /// Iceberg V2 compatibility support
    IcebergCompatV2,
    /// Iceberg V3 compatibility support
    IcebergCompatV3,
    /// Iceberg V4 native interop. Spec: delta-io/delta#7374
    #[strum(serialize = "icebergNativeV4-preview")]
    #[serde(rename = "icebergNativeV4-preview")]
    IcebergNativeV4Preview,
    /// Released name of the feature previewed by [`Self::IcebergNativeV4Preview`].
    IcebergNativeV4,
    /// In-development name of the feature previewed by [`Self::IcebergNativeV4Preview`].
    #[strum(serialize = "icebergNativeV4-dev")]
    #[serde(rename = "icebergNativeV4-dev")]
    IcebergNativeV4Dev,
    /// The Clustered Table feature facilitates the physical clustering of rows
    /// that share similar values on a predefined set of clustering columns.
    #[strum(serialize = "clustering")]
    #[serde(rename = "clustering")]
    ClusteredTable,
    /// Materialize partition columns in parquet data files.
    MaterializePartitionColumns,
    /// Column Default Values.
    AllowColumnDefaults,
    /// Collation annotations and statistics for STRING columns.
    ///
    /// Kernel string predicates remain binary. See
    /// [`ScanBuilder::with_predicate`](crate::scan::ScanBuilder::with_predicate).
    Collations,
    /// Preview form of [`Self::Collations`], with the same binary-predicate contract.
    #[strum(serialize = "collations-preview")]
    #[serde(rename = "collations-preview")]
    CollationsPreview,

    ///////////////////////////
    // ReaderWriter features //
    ///////////////////////////
    /// CatalogManaged tables:
    /// <https://github.com/delta-io/delta/blob/master/protocol_rfcs/catalog-managed.md>
    CatalogManaged,
    #[strum(serialize = "catalogOwned-preview")]
    #[serde(rename = "catalogOwned-preview")]
    CatalogOwnedPreview,
    /// Mapping of one column to another
    ColumnMapping,
    /// Deletion vectors for merge, update, delete
    DeletionVectors,
    /// Timestamps without timezone support. The canonical protocol feature name is `timestampNtz`.
    ///
    /// `timestampWithoutTimezone` is not a Delta protocol feature name, but some existing tables
    /// carry it in their reader/writer feature arrays. Kernel accepts it on read for compatibility
    /// with those tables and always writes the canonical `timestampNtz`. See
    /// <https://github.com/delta-io/delta-kernel-rs/issues/2557>.
    #[strum(to_string = "timestampNtz", serialize = "timestampWithoutTimezone")]
    #[serde(rename = "timestampNtz", alias = "timestampWithoutTimezone")]
    TimestampWithoutTimezone,
    // Allow columns to change type
    TypeWidening,
    #[strum(serialize = "typeWidening-preview")]
    #[serde(rename = "typeWidening-preview")]
    TypeWideningPreview,
    /// version 2 of checkpointing
    V2Checkpoint,
    /// vacuumProtocolCheck ReaderWriter feature ensures consistent application of reader and
    /// writer protocol checks during VACUUM operations
    VacuumProtocolCheck,
    /// This feature enables support for the variant data type, which stores semi-structured data.
    VariantType,
    #[strum(serialize = "variantType-preview")]
    #[serde(rename = "variantType-preview")]
    VariantTypePreview,
    VariantShredding,
    #[strum(serialize = "variantShredding-preview")]
    #[serde(rename = "variantShredding-preview")]
    VariantShreddingPreview,
    /// This feature enables support for the file data type, which stores a reference to a range of
    /// bytes located inline or in an external file.
    FileType,
    #[strum(serialize = "fileType-preview")]
    #[serde(rename = "fileType-preview")]
    FileTypePreview,
    /// Iceberg V4 adaptive metadata tree as the table's native content metadata format.
    ///
    /// TODO(#2866): gated by the `adaptive-metadata-in-dev` cargo feature until fully supported.
    #[strum(serialize = "adaptiveMetadata-preview")]
    #[serde(rename = "adaptiveMetadata-preview")]
    AdaptiveMetadataPreview,
    /// Released name of the feature previewed by [`Self::AdaptiveMetadataPreview`].
    AdaptiveMetadata,
    /// In-development name of the feature previewed by [`Self::AdaptiveMetadataPreview`].
    #[strum(serialize = "adaptiveMetadata-dev")]
    #[serde(rename = "adaptiveMetadata-dev")]
    AdaptiveMetadataDev,
    /// Geospatial type support (geometry and geography columns)
    #[strum(serialize = "geospatial")]
    #[serde(rename = "geospatial")]
    GeospatialType,

    #[serde(untagged)]
    #[strum(default)]
    Unknown(String),
}

/// ReaderWriter features that can be supported by legacy readers (min_reader_version < 3).
/// Only ColumnMapping qualifies with min_reader_version = 2.
pub(crate) static LEGACY_READER_FEATURES: [TableFeature; 1] = [TableFeature::ColumnMapping];

/// Writer and ReaderWriter features that can be supported by legacy writers (min_writer_version <
/// 7). These are features with min_writer_version in range [1, 6].
pub(crate) static LEGACY_WRITER_FEATURES: [TableFeature; 7] = [
    // Writer-only features (min_writer < 7)
    TableFeature::AppendOnly,       // min_writer = 2
    TableFeature::Invariants,       // min_writer = 2
    TableFeature::CheckConstraints, // min_writer = 3
    TableFeature::ChangeDataFeed,   // min_writer = 4
    TableFeature::GeneratedColumns, // min_writer = 4
    TableFeature::IdentityColumns,  // min_writer = 6
    // ReaderWriter features (min_writer < 7)
    TableFeature::ColumnMapping, // min_writer = 5
];

/// Classifies table features by their type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FeatureType {
    /// Feature only affects write operations
    WriterOnly,
    /// Feature affects both read and write operations (must appear in both feature lists)
    ReaderWriter,
    /// Unknown feature type (for forward compatibility)
    Unknown,
}

/// Defines how a feature's enablement is determined
#[derive(Debug, Clone, Copy)]
pub(crate) enum EnablementCheck {
    /// Feature is enabled if it's supported (appears in protocol feature lists)
    AlwaysIfSupported,
    /// Feature is enabled if supported AND the provided function returns true when checking table
    /// properties
    EnabledIf(fn(&TableProperties) -> bool),
    /// Feature is enabled if supported AND the provided function returns true when checking the
    /// logical table schema
    EnabledIfSchema(fn(&Schema) -> bool),
}

/// Represents the type of operation being performed on a table
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[internal_api]
pub(crate) enum Operation {
    /// Create a [`Snapshot`](crate::Snapshot) on the table.
    SnapshotLoad,
    /// Read operations on regular table data
    Scan,
    /// Read operations on change data feed data
    Cdf,
    /// Write operations on regular table data
    Write,
}

/// Defines whether the Rust kernel has implementation support for a feature's operation
pub(crate) enum KernelSupport {
    /// Kernel has full support for any operation on this feature
    Supported,
    /// Kernel does not support this operation on this feature
    NotSupported,
    /// Custom logic to determine support based on operation type and table properties.
    /// For example: Column Mapping may support Scan but not CDF, or CDF writes may only
    /// be supported when AppendOnly is true.
    Custom(fn(&Protocol, &TableProperties, Operation) -> KernelResult<()>),
    /// Kernel allows only snapshot loads of tables with this feature, to read their protocol,
    /// metadata, and schema. It rejects writes and the snapshot operations that rely on log replay.
    /// A writer-only feature with this support does not block scans or CDF.
    SnapshotLoadOnly,
}

/// Types of requirements for feature dependencies
#[derive(Debug)]
pub(crate) enum FeatureRequirement {
    /// Feature must be supported (in protocol)
    Supported(TableFeature),
    /// Feature must be enabled (supported + property set)
    Enabled(TableFeature),
    /// Feature must NOT be supported
    NotSupported(TableFeature),
    /// Feature must NOT be enabled (may be supported but property must not activate it)
    NotEnabled(TableFeature),
    /// Custom validation logic run against the feature, the protocol, and the table properties.
    Custom(fn(&TableFeature, &Protocol, &TableProperties) -> Result<()>),
}

/// Minimum protocol versions for legacy (pre-feature-list) inference.
pub(crate) struct MinReaderWriterVersion {
    pub reader: i32,
    pub writer: i32,
}

impl MinReaderWriterVersion {
    pub(crate) const fn new(reader: i32, writer: i32) -> Self {
        Self { reader, writer }
    }
}

/// Static metadata defining a table feature's protocol requirements and Kernel behavior.
///
/// A [`TableFeature`] identifies a capability. [`TableFeature::info`] returns the `FeatureInfo`
/// that holds its rules: version requirements, dependencies, Kernel support, and how the feature
/// is enabled and requested.
pub(crate) struct FeatureInfo {
    /// The type of feature (WriterOnly, ReaderWriter, or Unknown)
    pub feature_type: FeatureType,
    /// Minimum legacy protocol versions for version-based feature inference.
    /// `Some` for features that predate feature lists and can be inferred from protocol version.
    /// `None` for features that require explicit feature lists (reader v3+ / writer v7+).
    pub min_legacy_version: Option<MinReaderWriterVersion>,
    /// Requirements that must hold whenever the protocol supports this feature, enabled or not.
    /// Kernel checks them when it validates a table, and uses them to find the dependencies a
    /// transaction must add together with this feature.
    pub requirements_when_supported: &'static [FeatureRequirement],
    /// Additional requirements that must hold when this feature is enabled. An enabled feature
    /// must satisfy both groups, so a dependency can appear in both at different levels: for
    /// example, IcebergCompatV2 requires columnMapping support, and also requires columnMapping
    /// enablement once V2 is enabled. Like the other group, these rules constrain table state.
    /// They do not enable a dependency by themselves.
    pub requirements_when_enabled: &'static [FeatureRequirement],
    /// Rust kernel's support for this feature (may vary by Operation type)
    ///
    /// Note: `kernel_support` validation depends on `feature_type`:
    /// WriterOnly features: Only checked during `Operation::Write`
    /// ReaderWriter features: Checked during every operation
    /// Read operations (SnapshotLoad, Scan, Cdf) only validate reader features, so they do not
    /// invoke `kernel_support` for WriterOnly features.
    pub kernel_support: KernelSupport,
    /// How to check if this feature is enabled in a table
    pub enablement_check: EnablementCheck,
    /// Whether proposed metadata requires the protocol to support this feature, even when support
    /// is missing. The protocol selects between compatible names, such as preview and stable.
    /// `None` means no property or schema requires the feature (see
    /// [`FeatureInfo::metadata_requires_feature`]).
    pub metadata_requirement: Option<MetadataRequirement>,
    /// Whether `delta.feature.<name>=supported` may add this feature to the protocol. Table
    /// creation also auto-enables only these features from their enablement properties.
    pub accepts_feature_signal: bool,
    /// How UPDATE TABLE can add this feature to an existing table's protocol.
    pub existing_table_policy: ExistingTableFeaturePolicy,
}

/// Decides from a protocol, proposed table properties and a proposed schema whether the metadata
/// requires a feature.
pub(crate) type MetadataRequirement = fn(&Protocol, &TableProperties, &Schema) -> bool;

/// The state a feature with protocol support is checked or required at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FeatureLevel {
    /// The protocol supports the feature. The feature may also be enabled.
    Supported,
    /// The protocol supports the feature and its enablement condition holds.
    Enabled,
}

impl FeatureInfo {
    /// Returns the requirements that apply to this feature at `level`, including exclusions and
    /// custom checks. The enabled group applies at [`FeatureLevel::Enabled`], and always for a
    /// feature that support alone enables ([`EnablementCheck::AlwaysIfSupported`]).
    pub(crate) fn direct_requirements(
        &self,
        level: FeatureLevel,
    ) -> impl Iterator<Item = &'static FeatureRequirement> {
        let include_enabled_requirements = level == FeatureLevel::Enabled
            || matches!(self.enablement_check, EnablementCheck::AlwaysIfSupported);
        let enabled_requirements: &'static [FeatureRequirement] = if include_enabled_requirements {
            self.requirements_when_enabled
        } else {
            &[]
        };
        self.requirements_when_supported
            .iter()
            .chain(enabled_requirements)
    }

    /// Returns whether these properties or this schema require protocol support for the feature,
    /// using `protocol` only to choose between compatible names. A missing protocol entry does not
    /// suppress the requirement.
    pub(crate) fn metadata_requires_feature(
        &self,
        protocol: &Protocol,
        properties: &TableProperties,
        schema: &Schema,
    ) -> bool {
        self.metadata_requirement
            .is_some_and(|requires| requires(protocol, properties, schema))
    }
}

/// How UPDATE TABLE treats a feature on an existing table, which may already have data files.
///
/// The policy decides whether proposed metadata selects missing protocol support for the feature,
/// and which changes to the feature UPDATE TABLE rejects. It does not describe whether Kernel can
/// read or write a table that already has the feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExistingTableFeaturePolicy {
    /// Add missing protocol support that the proposed metadata requires (see
    /// [`FeatureInfo::metadata_requires_feature`]). This includes a property already stored on the
    /// table, once any metadata change is made.
    Automatic,
    /// Metadata alone does not select missing support. A `delta.feature.<name>=supported` signal,
    /// for features that accept one, or a dependency of another added feature can request it.
    Manual,
    /// Reject changes to the feature's protocol support or enablement on an existing table.
    /// `name` is used in error messages.
    Unsupported { name: &'static str },
}

// Static FeatureInfo instances for each table feature
static APPEND_ONLY_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 2)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| props.append_only == Some(true)),
    metadata_requirement: Some(|_, props, _| props.append_only == Some(true)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

// Although kernel marks invariants as "Supported", invariants must NOT actually be present in the
// table schema. Kernel will fail to write to any table that actually uses invariants (see check in
// TableConfiguration::ensure_write_supported). This is to allow legacy tables with the Invariants
// feature supported but not in use. It is enabled only if the schema has invariant metadata, since
// it has no table property.
static INVARIANTS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 2)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIfSchema(schema_has_invariants),
    metadata_requirement: None,
    // Added automatically when the schema has non-nullable fields. The signal lets a table with
    // only nullable fields add a non-nullable field later without a protocol upgrade.
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

// Enabled whenever the writer protocol supports it, even if the table declares no constraint.
static CHECK_CONSTRAINTS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 3)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    #[cfg(feature = "check-constraints-in-dev")]
    kernel_support: KernelSupport::Supported,
    #[cfg(not(feature = "check-constraints-in-dev"))]
    kernel_support: KernelSupport::NotSupported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel cannot add CHECK constraints yet, and the feature does nothing without
    // them.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

// checkpointProtection uses delta.requireCheckpointProtectionBeforeVersion as a protection
// boundary:
// - Metadata cleanup must preserve checkpoints before the boundary.
// - Creating a checkpoint before the boundary requires support for all features in that version's
//   protocol.
// - History cleanup requires support for every removed version's protocol, unless a single cleanup
//   operation removes all history before the boundary.
// - Cleanup must remove commits before their associated checkpoints.
//
// The checkpoint write requirement is satisfied when creating a `CheckpointWriter`: Kernel
// validates read and write support for the snapshot being checkpointed.
// The metadata cleanup requirements are trivially satisfied because Kernel does not perform
// metadata cleanup. Any future metadata cleanup implementation must follow the above writer
// requirements. Reference:
// https://github.com/delta-io/delta/blob/master/protocol_rfcs/checkpoint-protection.md
//
// TODO(#2337): When enabling log compaction, account for feature drops: Kernel may not support
// all features used by earlier commits in the compacted range. Make sure this is handled (e.g.,
// skip ranges containing checkpoints).
static CHECKPOINT_PROTECTION_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // By design: dropping a feature adds this protection boundary; users do not request it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static CHANGE_DATA_FEED_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 4)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_change_data_feed == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_change_data_feed == Some(true)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

// Enabled whenever the writer protocol supports it, even if no column declares a generation
// expression.
static GENERATED_COLUMNS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 4)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel cannot add generation expressions yet, and the feature does nothing
    // without them.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static IDENTITY_COLUMNS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: Some(MinReaderWriterVersion::new(1, 6)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::NotSupported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel cannot write identity columns.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static IN_COMMIT_TIMESTAMP_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_in_commit_timestamps == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_in_commit_timestamps == Some(true)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

// Row Tracking rewrites require connectors to preserve stable row metadata. Kernel records the
// connector acknowledgment but does not validate materialized values. IcebergCompatV3 removals
// remain unsupported.
//
// TODO: When kernel writes the materialized `row_id` / `row_commit_version` columns, they must
// use the reserved parquet field IDs defined by the protocol on IcebergCompatV3 tables, not
// auto-assigned IDs.
static ROW_TRACKING_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::DomainMetadata)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_row_tracking == Some(true) && props.row_tracking_suspended != Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_row_tracking == Some(true)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Unsupported {
        name: "row tracking",
    },
};

static DOMAIN_METADATA_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

// TODO(#1125): IcebergCompatV1 requires schema type validation to block Map, Array, and Void types.
// This validation is not yet implemented. The feature is marked as NotSupported for writes until
// proper validation is added.
//
// See Delta Spark: IcebergCompat.scala CheckNoListMapNullType (lines 422-433)
// See Java Kernel: IcebergWriterCompatMetadataValidatorAndUpdater.java
// UNSUPPORTED_TYPES_CHECK See https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv1 for more requirements to support
static ICEBERG_COMPAT_V1_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[
        FeatureRequirement::Enabled(TableFeature::ColumnMapping),
        FeatureRequirement::NotSupported(TableFeature::DeletionVectors),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV2),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV3),
    ],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::NotSupported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_iceberg_compat_v1 == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_iceberg_compat_v1 == Some(true)),
    // Feature gap: Kernel cannot write IcebergCompatV1 tables.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Unsupported {
        name: "IcebergCompatV1",
    },
};

/// IcebergCompatV2 ensures that Delta tables can be converted to Iceberg format.
/// Spec: <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#iceberg-compatibility-v2>.
/// See
/// <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-icebergcompatv2>
/// for more requirements to support.
///
/// TODO(#1125): Implement the schema-evolution requirements for IcebergCompatV2.
/// TODO: Support ALTER TABLE on tables with IcebergCompatV2 enabled.
///
/// Requirements to enforce when the corresponding write paths are supported:
/// - REPLACE TABLE: when supported, partition columns must not change across the replace.
/// - Timestamp parquet encoding: if/when kernel can write INT96 or INT64, IcebergCompatV2 tables
///   must always use INT64; INT96 is forbidden.
/// - ALTER TABLE SET/UNSET TBLPROPERTIES: reject any property change that would disable
///   IcebergCompatV2 on an existing table.
///
/// Tracking issue: <https://github.com/delta-io/delta-kernel-rs/issues/1125>
static ICEBERG_COMPAT_V2_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::ColumnMapping)],
    requirements_when_enabled: &[
        FeatureRequirement::Enabled(TableFeature::ColumnMapping),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV1),
        FeatureRequirement::NotEnabled(TableFeature::DeletionVectors),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV3),
    ],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_iceberg_compat_v2 == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_iceberg_compat_v2 == Some(true)),
    // Table creation also adds the required columnMapping feature.
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Unsupported {
        name: "IcebergCompatV2",
    },
};

/// IcebergCompatV3 ensures tables can be converted to Apache Iceberg V3.
///
/// Spec: <https://github.com/delta-io/delta/blob/master/protocol_rfcs/iceberg-compat-v3.md>
///
/// TODO(#2492): Implement the schema-evolution requirements for IcebergCompatV3.
/// TODO: Support ALTER TABLE on tables with IcebergCompatV3 enabled.
///
/// Requirements to enforce when the corresponding write paths are supported:
/// - Geo types: when supported, they must not be usable as partition columns on IcebergCompatV3
///   tables.
/// - REPLACE TABLE: when supported, partition columns must not change across the replace.
/// - Timestamp parquet encoding: when kernel can write INT96 or INT64, IcebergCompatV3 tables must
///   always use INT64; INT96 is forbidden.
/// - ALTER TABLE SET/UNSET TBLPROPERTIES: reject any property change that would disable
///   IcebergCompatV3 on an existing table.
/// - Void type: when delta-spark supports VOID type on icebergCompatV3 tables, add it to V3's type
///   allowlist (`is_v3_supported_type` in `iceberg_compat::v3`).
///
/// Tracking issue: <https://github.com/delta-io/delta-kernel-rs/issues/2492>
static ICEBERG_COMPAT_V3_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[
        FeatureRequirement::Enabled(TableFeature::ColumnMapping),
        FeatureRequirement::Enabled(TableFeature::RowTracking),
        // Unlike V1/V2, V3 intentionally permits DeletionVectors per the RFC. No
        // `NotEnabled(DeletionVectors)` requirement is needed.
        //
        // V1/V2 may remain in `writerFeatures` (supported) as long as they are not active,
        // hence `NotEnabled` rather than `NotSupported`.
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV1),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV2),
    ],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_iceberg_compat_v3 == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_iceberg_compat_v3 == Some(true)),
    // Table creation also adds the required columnMapping, rowTracking, and domainMetadata
    // features.
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Unsupported {
        name: "IcebergCompatV3",
    },
};

/// Requirements of an Iceberg-native V4 feature whose table uses `adaptive_metadata`.
const fn iceberg_native_v4_requirements(
    adaptive_metadata: TableFeature,
) -> [FeatureRequirement; 11] {
    [
        // adaptiveMetadata transitively enforces the structural dependencies.
        FeatureRequirement::Enabled(adaptive_metadata),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV1),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV2),
        FeatureRequirement::NotEnabled(TableFeature::IcebergCompatV3),
        FeatureRequirement::NotEnabled(TableFeature::AppendOnly),
        FeatureRequirement::NotEnabled(TableFeature::ChangeDataFeed),
        FeatureRequirement::NotEnabled(TableFeature::Invariants),
        FeatureRequirement::NotEnabled(TableFeature::CheckConstraints),
        FeatureRequirement::NotEnabled(TableFeature::GeneratedColumns),
        FeatureRequirement::NotEnabled(TableFeature::IdentityColumns),
        FeatureRequirement::Custom(|feature, protocol, _| {
            check_iceberg_native_v4_allowed_writer_features(protocol, feature).map_err(Into::into)
        }),
    ]
}

const fn iceberg_native_v4_info(
    requirements_when_supported: &'static [FeatureRequirement],
    kernel_support: KernelSupport,
    metadata_requirement: Option<MetadataRequirement>,
    accepts_feature_signal: bool,
    existing_table_policy: ExistingTableFeaturePolicy,
) -> FeatureInfo {
    FeatureInfo {
        feature_type: FeatureType::WriterOnly,
        min_legacy_version: None,
        requirements_when_supported,
        requirements_when_enabled: &[],
        kernel_support,
        enablement_check: EnablementCheck::EnabledIf(|props| {
            props.enable_iceberg_native_v4 == Some(true)
        }),
        metadata_requirement,
        accepts_feature_signal,
        existing_table_policy,
    }
}

static ICEBERG_NATIVE_V4_PREVIEW_REQUIREMENTS: [FeatureRequirement; 11] =
    iceberg_native_v4_requirements(TableFeature::AdaptiveMetadataPreview);
static ICEBERG_NATIVE_V4_REQUIREMENTS: [FeatureRequirement; 11] =
    iceberg_native_v4_requirements(TableFeature::AdaptiveMetadata);
static ICEBERG_NATIVE_V4_DEV_REQUIREMENTS: [FeatureRequirement; 11] =
    iceberg_native_v4_requirements(TableFeature::AdaptiveMetadataDev);

/// Support for the preview names of adaptive metadata and Iceberg-native V4, which the
/// `adaptive-metadata-in-dev` cargo feature gates together.
#[cfg(feature = "adaptive-metadata-in-dev")]
const ADAPTIVE_METADATA_IN_DEV_SUPPORT: KernelSupport = KernelSupport::Supported;
#[cfg(not(feature = "adaptive-metadata-in-dev"))]
const ADAPTIVE_METADATA_IN_DEV_SUPPORT: KernelSupport = KernelSupport::SnapshotLoadOnly;

/// IcebergNativeV4 native interop. Spec: delta-io/delta#7374.
///
/// TODO(#2866): gated by `adaptive-metadata-in-dev` until adaptiveMetadata is fully supported.
static ICEBERG_NATIVE_V4_PREVIEW_INFO: FeatureInfo = iceberg_native_v4_info(
    &ICEBERG_NATIVE_V4_PREVIEW_REQUIREMENTS,
    ADAPTIVE_METADATA_IN_DEV_SUPPORT,
    Some(|_, props, _| props.enable_iceberg_native_v4 == Some(true)),
    cfg!(feature = "adaptive-metadata-in-dev"),
    // Converting an existing table also needs nested field IDs and an initial manifest tree,
    // which UPDATE TABLE cannot verify or supply yet.
    ExistingTableFeaturePolicy::Unsupported {
        name: "IcebergNativeV4",
    },
);

// The in-development read and write paths only handle the preview names, so the released and
// dev names stay load-only even with `adaptive-metadata-in-dev`.
// TODO(#2866): support these names once call sites stop matching only the preview variant.
static ICEBERG_NATIVE_V4_INFO: FeatureInfo = iceberg_native_v4_info(
    &ICEBERG_NATIVE_V4_REQUIREMENTS,
    KernelSupport::SnapshotLoadOnly,
    None,
    false,
    ExistingTableFeaturePolicy::Manual,
);
static ICEBERG_NATIVE_V4_DEV_INFO: FeatureInfo = iceberg_native_v4_info(
    &ICEBERG_NATIVE_V4_DEV_REQUIREMENTS,
    KernelSupport::SnapshotLoadOnly,
    None,
    false,
    ExistingTableFeaturePolicy::Manual,
);

/// Allows `SnapshotLoad` of a [`KernelSupport::SnapshotLoadOnly`] feature and rejects every other
/// operation. The messages match other features' rejections so connectors classify them the same
/// way.
pub(crate) fn snapshot_load_only(feature: &TableFeature, operation: Operation) -> KernelResult<()> {
    let suffix = match operation {
        Operation::SnapshotLoad => return Ok(()),
        Operation::Scan => "",
        Operation::Cdf => " for CDF",
        Operation::Write => " for writes",
    };
    Err(KernelError::unsupported(format!(
        "Feature '{feature}' is not supported{suffix}"
    )))
}

/// Writer features an Iceberg-native V4 table may list.
// TODO(#3769): The RFC does not cover fileType, geospatial, and type widening yet. Update their
// entries once it does.
const ICEBERG_NATIVE_V4_ALLOWED_WRITER_FEATURES: &[TableFeature] = &[
    TableFeature::IcebergNativeV4Preview,
    TableFeature::AdaptiveMetadataPreview,
    TableFeature::IcebergNativeV4,
    TableFeature::IcebergNativeV4Dev,
    TableFeature::AdaptiveMetadata,
    TableFeature::AdaptiveMetadataDev,
    TableFeature::ColumnMapping,
    TableFeature::DeletionVectors,
    TableFeature::RowTracking,
    TableFeature::DomainMetadata,
    TableFeature::InCommitTimestamp,
    TableFeature::VacuumProtocolCheck,
    TableFeature::ClusteredTable,
    TableFeature::TimestampWithoutTimezone,
    TableFeature::TypeWidening,
    TableFeature::TypeWideningPreview,
    TableFeature::VariantType,
    TableFeature::VariantTypePreview,
    TableFeature::VariantShredding,
    TableFeature::VariantShreddingPreview,
    TableFeature::GeospatialType,
    TableFeature::CatalogManaged,
    TableFeature::CatalogOwnedPreview,
    TableFeature::CheckpointProtection,
    // Allowed only while inactive. The `NotEnabled` requirements check this.
    TableFeature::AppendOnly,
    TableFeature::ChangeDataFeed,
    TableFeature::Invariants,
    TableFeature::CheckConstraints,
    TableFeature::GeneratedColumns,
    TableFeature::IdentityColumns,
    TableFeature::IcebergCompatV1,
    TableFeature::IcebergCompatV2,
    TableFeature::IcebergCompatV3,
];

static ICEBERG_NATIVE_V4_ALLOWED_WRITER_FEATURE_SET: LazyLock<HashSet<TableFeature>> =
    LazyLock::new(|| {
        ICEBERG_NATIVE_V4_ALLOWED_WRITER_FEATURES
            .iter()
            .cloned()
            .collect()
    });

static CLUSTERED_TABLE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::DomainMetadata)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // By design: clustering columns are set with `with_data_layout()`, not with a feature signal.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static MATERIALIZE_PARTITION_COLUMNS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Has no `delta.*` enablement property, so the signal is the only way to opt in.
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static ALLOW_COLUMN_DEFAULTS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel cannot add column defaults yet, and the feature does nothing without
    // them.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static COLLATIONS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::DomainMetadata)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static COLLATIONS_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::WriterOnly,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::DomainMetadata)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // By design: new tables get the stable `collations` name. Tables that already list the preview
    // keep it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static CATALOG_MANAGED_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Enabled(TableFeature::InCommitTimestamp)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Custom(|_, _, op| match op {
        Operation::SnapshotLoad | Operation::Scan | Operation::Write => Ok(()),
        Operation::Cdf => Err(KernelError::unsupported(
            "Feature 'catalogManaged' is not supported for CDF",
        )),
    }),
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static CATALOG_OWNED_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Enabled(TableFeature::InCommitTimestamp)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Custom(|_, _, op| match op {
        Operation::SnapshotLoad | Operation::Scan | Operation::Write => Ok(()),
        Operation::Cdf => Err(KernelError::unsupported(
            "Feature 'catalogOwned-preview' is not supported for CDF",
        )),
    }),
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // By design: new tables get the stable `catalogManaged` name. Tables that already list the
    // preview keep it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static COLUMN_MAPPING_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: Some(MinReaderWriterVersion::new(2, 5)),
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.column_mapping_mode.is_some()
            && props.column_mapping_mode != Some(ColumnMappingMode::None)
    }),
    metadata_requirement: Some(|_, props, _| {
        matches!(
            props.column_mapping_mode,
            Some(ColumnMappingMode::Name | ColumnMappingMode::Id)
        )
    }),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static DELETION_VECTORS_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    // The kernel can read DV-bearing tables and install connector-authored DV descriptors via
    // `Transaction::update_deletion_vectors`, including through the FFI
    // `transaction_update_deletion_vectors` path.
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_deletion_vectors == Some(true)
    }),
    metadata_requirement: Some(|_, props, _| props.enable_deletion_vectors == Some(true)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

static TIMESTAMP_WITHOUT_TIMEZONE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: Some(|_, _, schema| schema_contains_timestamp_ntz(schema)),
    // Also added whenever the final schema has timestamp-without-time-zone columns.
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

static TYPE_WIDENING_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    // TODO(#2492): When type widening is supported on ALTER TABLE, restrict the allowed widenings
    // on IcebergCompatV3 tables to the subset permitted by Iceberg V3 schema-evolution rules.
    // Ref: <https://iceberg.apache.org/spec/#schema-evolution>
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| props.enable_type_widening == Some(true)),
    metadata_requirement: Some(|protocol, props, _| {
        props.enable_type_widening == Some(true)
            && !protocol.supports_feature(&TableFeature::TypeWideningPreview)
    }),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

static TYPE_WIDENING_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    // TODO(#2492): When type widening is supported on ALTER TABLE, restrict the allowed widenings
    // on IcebergCompatV3 tables to the subset permitted by Iceberg V3 schema-evolution rules.
    // Ref: <https://iceberg.apache.org/spec/#schema-evolution>
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| props.enable_type_widening == Some(true)),
    metadata_requirement: Some(|protocol, props, _| {
        props.enable_type_widening == Some(true)
            && protocol.supports_feature(&TableFeature::TypeWideningPreview)
    }),
    // By design: new tables get the stable `typeWidening` name. Tables that already list the
    // preview keep it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static V2_CHECKPOINT_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: Some(|_, props, _| props.checkpoint_policy == Some(CheckpointPolicy::V2)),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

static VACUUM_PROTOCOL_CHECK_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static VARIANT_TYPE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: Some(|protocol, _, schema| {
        schema_contains_variant_type(schema)
            && !protocol.supports_feature(&TableFeature::VariantTypePreview)
    }),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static VARIANT_TYPE_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: Some(|protocol, _, schema| {
        schema_contains_variant_type(schema)
            && protocol.supports_feature(&TableFeature::VariantTypePreview)
    }),
    // By design: new tables get the stable `variantType` name. Tables that already list the preview
    // keep it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static VARIANT_SHREDDING_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[FeatureRequirement::Supported(TableFeature::VariantType)],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_variant_shredding == Some(true)
    }),
    metadata_requirement: Some(|protocol, props, _| {
        props.enable_variant_shredding == Some(true)
            && !protocol.supports_feature(&TableFeature::VariantShreddingPreview)
    }),
    accepts_feature_signal: true,
    existing_table_policy: ExistingTableFeaturePolicy::Automatic,
};

// Shredded variant data needs the variant type, so GA `variantShredding` requires GA `variantType`.
// Preview shredding has no such requirement, so tables that list only the preview features still
// load.
static VARIANT_SHREDDING_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::EnabledIf(|props| {
        props.enable_variant_shredding == Some(true)
    }),
    metadata_requirement: Some(|protocol, props, _| {
        props.enable_variant_shredding == Some(true)
            && protocol.supports_feature(&TableFeature::VariantShreddingPreview)
    }),
    // By design: new tables get the stable `variantShredding` name. Tables that already list the
    // preview keep it.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static FILE_TYPE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel writes only `fileType-preview` while the FILE type is a preview.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

static FILE_TYPE_PREVIEW_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::Supported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Feature gap: Kernel adds this feature only for FILE columns in the schema while the type is a
    // preview.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

/// Requirements of an adaptive metadata feature. `column_mapping_mode` rejects the column mapping
/// modes that this name does not allow.
// Dependencies and mutual exclusions per the adaptiveMetadata RFC (delta-io/delta#6978) "Table
// Feature Enablement" section. Enforcement is covered by
// `test_adaptive_metadata_feature_requirements`.
const fn adaptive_metadata_requirements(
    column_mapping_mode: fn(&TableFeature, &Protocol, &TableProperties) -> Result<()>,
) -> [FeatureRequirement; 7] {
    [
        FeatureRequirement::Enabled(TableFeature::ColumnMapping),
        FeatureRequirement::Custom(column_mapping_mode),
        FeatureRequirement::Enabled(TableFeature::RowTracking),
        FeatureRequirement::Enabled(TableFeature::DomainMetadata),
        FeatureRequirement::Enabled(TableFeature::DeletionVectors),
        FeatureRequirement::Enabled(TableFeature::InCommitTimestamp),
        // adaptiveMetadata and v2Checkpoint are mutually exclusive: once adaptiveMetadata is
        // enabled, checkpoint state is carried by the `checkpoint` action rather than by V2
        // checkpoint files, so a table must not enable both.
        FeatureRequirement::NotSupported(TableFeature::V2Checkpoint),
    ]
}

const fn adaptive_metadata_info(
    requirements_when_supported: &'static [FeatureRequirement],
    kernel_support: KernelSupport,
) -> FeatureInfo {
    FeatureInfo {
        feature_type: FeatureType::ReaderWriter,
        min_legacy_version: None,
        requirements_when_supported,
        requirements_when_enabled: &[],
        kernel_support,
        enablement_check: EnablementCheck::AlwaysIfSupported,
        metadata_requirement: None,
        // Feature gap: adaptive metadata is in development. Kernel adds it only as an
        // icebergNativeV4 prerequisite.
        accepts_feature_signal: false,
        existing_table_policy: ExistingTableFeaturePolicy::Manual,
    }
}

static ADAPTIVE_METADATA_PREVIEW_REQUIREMENTS: [FeatureRequirement; 7] =
    adaptive_metadata_requirements(|feature, _protocol, properties| {
        if let Some(mode) = properties
            .column_mapping_mode
            .filter(|mode| *mode != ColumnMappingMode::Id)
        {
            return Err(DeltaError::adaptive_metadata_mapping_mode(
                mode,
                Some(Box::new(KernelError::invalid_protocol(format!(
                    "Feature '{feature}' requires column mapping in 'id' mode"
                )))),
            )
            .into());
        }
        require!(
            properties.column_mapping_mode == Some(ColumnMappingMode::Id),
            KernelError::invalid_protocol(format!(
                "Feature '{feature}' requires column mapping in 'id' mode"
            ))
            .into()
        );
        Ok(())
    });
// `Enabled(ColumnMapping)` already limits the mode to `name` or `id`, which is what the RFC
// requires, so the released and dev names need no extra mode check.
static ADAPTIVE_METADATA_REQUIREMENTS: [FeatureRequirement; 7] =
    adaptive_metadata_requirements(|_, _, _| Ok(()));

// TODO(#2866): drop the `adaptive-metadata-in-dev` gate once adaptiveMetadata is fully supported.
static ADAPTIVE_METADATA_PREVIEW_INFO: FeatureInfo = adaptive_metadata_info(
    &ADAPTIVE_METADATA_PREVIEW_REQUIREMENTS,
    ADAPTIVE_METADATA_IN_DEV_SUPPORT,
);

// The in-development read and write paths only handle the preview name, so the released and dev
// names stay load-only even with `adaptive-metadata-in-dev`.
// TODO(#2866): support these names once call sites stop matching only the preview variant.
static ADAPTIVE_METADATA_INFO: FeatureInfo = adaptive_metadata_info(
    &ADAPTIVE_METADATA_REQUIREMENTS,
    KernelSupport::SnapshotLoadOnly,
);

// TODO(#2949): drop the `geo-type-in-dev` gate once full geospatial support ships.
static GEOSPATIAL_TYPE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::ReaderWriter,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    #[cfg(feature = "geo-type-in-dev")]
    kernel_support: KernelSupport::Supported,
    #[cfg(not(feature = "geo-type-in-dev"))]
    kernel_support: KernelSupport::NotSupported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // Added automatically when the schema has geometry or geography columns. The signal lets a
    // table take a later geospatial column without a protocol upgrade.
    accepts_feature_signal: cfg!(feature = "geo-type-in-dev"),
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

/// By definition, kernel cannot know how to handle unknown features and must assume they're always
/// enabled if supported in protocol. However, the read path ignores all writer-only features,
/// including unknown ones. Unknown features are never inferred from legacy protocol versions.
static UNKNOWN_FEATURE_INFO: FeatureInfo = FeatureInfo {
    feature_type: FeatureType::Unknown,
    min_legacy_version: None,
    requirements_when_supported: &[],
    requirements_when_enabled: &[],
    kernel_support: KernelSupport::NotSupported,
    enablement_check: EnablementCheck::AlwaysIfSupported,
    metadata_requirement: None,
    // By design: Kernel cannot add a feature it does not know.
    accepts_feature_signal: false,
    existing_table_policy: ExistingTableFeaturePolicy::Manual,
};

impl TableFeature {
    #[cfg(test)]
    pub(crate) const NO_LIST: Option<Vec<TableFeature>> = None;
    #[cfg(test)]
    pub(crate) const EMPTY_LIST: Vec<TableFeature> = vec![];

    /// Returns whether the feature is reader-writer, writer-only, or unknown to Kernel.
    pub(crate) fn feature_type(&self) -> FeatureType {
        self.info().feature_type
    }

    /// Returns true if this feature can be inferred from a legacy reader protocol version.
    /// Always returns false for modern features (use feature lists instead).
    pub(crate) fn is_valid_for_legacy_reader(&self, reader_version: i32) -> bool {
        matches!(&self.info().min_legacy_version, Some(v) if reader_version >= v.reader)
    }

    /// Returns true if this feature can be inferred from a legacy writer protocol version.
    /// Always returns false for modern features (use feature lists instead).
    pub(crate) fn is_valid_for_legacy_writer(&self, writer_version: i32) -> bool {
        matches!(&self.info().min_legacy_version, Some(v) if writer_version >= v.writer)
    }

    /// Whether this feature's support is [`KernelSupport::SnapshotLoadOnly`].
    pub(crate) fn is_load_only(&self) -> bool {
        matches!(self.info().kernel_support, KernelSupport::SnapshotLoadOnly)
    }

    /// Returns the [`FeatureInfo`] that holds this feature's rules and Kernel behavior.
    pub(crate) fn info(&self) -> &FeatureInfo {
        match self {
            // Writer-only features
            TableFeature::AppendOnly => &APPEND_ONLY_INFO,
            TableFeature::Invariants => &INVARIANTS_INFO,
            TableFeature::CheckConstraints => &CHECK_CONSTRAINTS_INFO,
            TableFeature::CheckpointProtection => &CHECKPOINT_PROTECTION_INFO,
            TableFeature::ChangeDataFeed => &CHANGE_DATA_FEED_INFO,
            TableFeature::GeneratedColumns => &GENERATED_COLUMNS_INFO,
            TableFeature::IdentityColumns => &IDENTITY_COLUMNS_INFO,
            TableFeature::InCommitTimestamp => &IN_COMMIT_TIMESTAMP_INFO,
            TableFeature::RowTracking => &ROW_TRACKING_INFO,
            TableFeature::DomainMetadata => &DOMAIN_METADATA_INFO,
            TableFeature::IcebergCompatV1 => &ICEBERG_COMPAT_V1_INFO,
            TableFeature::IcebergCompatV2 => &ICEBERG_COMPAT_V2_INFO,
            TableFeature::IcebergCompatV3 => &ICEBERG_COMPAT_V3_INFO,
            TableFeature::IcebergNativeV4Preview => &ICEBERG_NATIVE_V4_PREVIEW_INFO,
            TableFeature::IcebergNativeV4 => &ICEBERG_NATIVE_V4_INFO,
            TableFeature::IcebergNativeV4Dev => &ICEBERG_NATIVE_V4_DEV_INFO,
            TableFeature::ClusteredTable => &CLUSTERED_TABLE_INFO,
            TableFeature::MaterializePartitionColumns => &MATERIALIZE_PARTITION_COLUMNS_INFO,
            TableFeature::AllowColumnDefaults => &ALLOW_COLUMN_DEFAULTS_INFO,
            TableFeature::Collations => &COLLATIONS_INFO,
            TableFeature::CollationsPreview => &COLLATIONS_PREVIEW_INFO,

            // ReaderWriter features
            TableFeature::CatalogManaged => &CATALOG_MANAGED_INFO,
            TableFeature::CatalogOwnedPreview => &CATALOG_OWNED_PREVIEW_INFO,
            TableFeature::ColumnMapping => &COLUMN_MAPPING_INFO,
            TableFeature::DeletionVectors => &DELETION_VECTORS_INFO,
            TableFeature::TimestampWithoutTimezone => &TIMESTAMP_WITHOUT_TIMEZONE_INFO,
            TableFeature::TypeWidening => &TYPE_WIDENING_INFO,
            TableFeature::TypeWideningPreview => &TYPE_WIDENING_PREVIEW_INFO,
            TableFeature::V2Checkpoint => &V2_CHECKPOINT_INFO,
            TableFeature::VacuumProtocolCheck => &VACUUM_PROTOCOL_CHECK_INFO,
            TableFeature::VariantType => &VARIANT_TYPE_INFO,
            TableFeature::VariantTypePreview => &VARIANT_TYPE_PREVIEW_INFO,
            TableFeature::VariantShredding => &VARIANT_SHREDDING_INFO,
            TableFeature::VariantShreddingPreview => &VARIANT_SHREDDING_PREVIEW_INFO,
            TableFeature::FileType => &FILE_TYPE_INFO,
            TableFeature::FileTypePreview => &FILE_TYPE_PREVIEW_INFO,
            TableFeature::AdaptiveMetadataPreview => &ADAPTIVE_METADATA_PREVIEW_INFO,
            TableFeature::AdaptiveMetadata | TableFeature::AdaptiveMetadataDev => {
                &ADAPTIVE_METADATA_INFO
            }
            TableFeature::GeospatialType => &GEOSPATIAL_TYPE_INFO,

            // Unknown features: not supported by kernel, no legacy version inference.
            TableFeature::Unknown(_) => &UNKNOWN_FEATURE_INFO,
        }
    }
}

impl ToDataType for TableFeature {
    fn to_data_type() -> DataType {
        DataType::STRING
    }
}

impl TryFrom<Scalar> for TableFeature {
    type Error = KernelError;

    fn try_from(value: Scalar) -> KernelResult<Self> {
        Ok(String::try_from(value)?.into())
    }
}

impl From<TableFeature> for Scalar {
    fn from(feature: TableFeature) -> Self {
        Scalar::String(feature.to_string())
    }
}

#[cfg(test)] // currently only used in tests
impl TableFeature {
    pub(crate) fn unknown(s: impl ToString) -> Self {
        TableFeature::Unknown(s.to_string())
    }
}

impl From<String> for TableFeature {
    fn from(value: String) -> Self {
        value.as_str().into()
    }
}

impl From<&TableFeature> for TableFeature {
    fn from(value: &TableFeature) -> Self {
        value.clone()
    }
}

/// Formats a slice of table features using Delta's standard serialization (camelCase).
pub(crate) fn format_features(features: &[TableFeature]) -> String {
    let feature_strings: Vec<&str> = features.iter().map(|f| f.as_ref()).collect_vec();
    format!("[{}]", feature_strings.join(", "))
}

impl Protocol {
    /// Returns whether this protocol supports `feature`, by version or by name. Reader-writer
    /// features require reader and writer support. Does not infer missing dependencies or read
    /// table properties.
    pub(crate) fn supports_feature(&self, feature: &TableFeature) -> bool {
        let info = feature.info();
        let min_legacy_version = info.min_legacy_version.as_ref();
        let writer_supported = if self.min_writer_version() < TABLE_FEATURES_MIN_WRITER_VERSION {
            min_legacy_version.is_some_and(|v| self.min_writer_version() >= v.writer)
        } else {
            self.writer_features()
                .is_some_and(|features| features.contains(feature))
        };
        match info.feature_type {
            FeatureType::WriterOnly | FeatureType::Unknown => writer_supported,
            FeatureType::ReaderWriter => {
                let reader_supported =
                    if self.min_reader_version() < TABLE_FEATURES_MIN_READER_VERSION {
                        min_legacy_version.is_some_and(|v| self.min_reader_version() >= v.reader)
                    } else {
                        // A legacy ReaderWriter feature (only columnMapping) whose minimum reader
                        // version is met also counts. This stays compatible with tables a past
                        // delta-spark bug created with ReaderWriter features in writerFeatures
                        // only.
                        self.reader_features()
                            .is_some_and(|features| features.contains(feature))
                            || feature.is_valid_for_legacy_reader(self.min_reader_version())
                    };
                reader_supported && writer_supported
            }
        }
    }

    /// Returns every feature this protocol supports: the features for which
    /// [`Self::supports_feature`] is true. Delta has no reader-only features, so the writer side
    /// lists every candidate.
    pub(crate) fn supported_features(&self) -> HashSet<TableFeature> {
        self.supported_writer_features()
            .into_iter()
            .filter(|feature| self.supports_feature(feature))
            .collect()
    }

    /// Returns this protocol with support for `features` and their transitive support
    /// prerequisites added, keeping every feature it already supports. Returns an unchanged copy
    /// when nothing is missing. Metadata is not touched: a prerequisite that must also be enabled,
    /// such as `columnMapping` for an enabled IcebergCompatV2, still needs its metadata from the
    /// caller.
    ///
    /// Prerequisites come from [`expand_feature_dependencies`] with each requested feature at
    /// [`FeatureLevel::Supported`], so only the requested features are expanded, not every
    /// feature the protocol already lists.
    ///
    /// The result keeps the legacy reader version when that version still covers every reader
    /// feature, so a writer-only addition does not lock out legacy readers. Otherwise it uses
    /// table-features versions and lists every supported feature explicitly.
    pub(crate) fn with_added_features<'a>(
        &self,
        features: impl IntoIterator<Item = &'a TableFeature>,
    ) -> KernelResult<Protocol> {
        let requests = features
            .into_iter()
            .map(|feature| (feature.clone(), FeatureLevel::Supported));
        let (mut reader, mut writer) = self.supported_feature_lists();
        let mut changed = false;
        for (feature, _) in expand_feature_dependencies(requests) {
            if !self.supports_feature(&feature) {
                add_feature_to_lists(feature, &mut reader, &mut writer);
                changed = true;
            }
        }
        if !changed {
            return Ok(self.clone());
        }
        self.with_feature_lists(reader, writer)
    }

    /// Returns the reader features this protocol supports: the explicit `readerFeatures` list for
    /// `minReaderVersion == 3`, or the features implied by a legacy `1..=2` version.
    pub(crate) fn supported_reader_features(&self) -> Vec<TableFeature> {
        match self.min_reader_version() {
            TABLE_FEATURES_MIN_READER_VERSION => self
                .reader_features()
                .map(|f| f.to_vec())
                .unwrap_or_default(),
            v if (1..=2).contains(&v) => LEGACY_READER_FEATURES
                .iter()
                .filter(|f| f.is_valid_for_legacy_reader(v))
                .cloned()
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Returns the writer features this protocol supports: the explicit `writerFeatures` list for
    /// `minWriterVersion == 7`, or the features implied by a legacy `1..=6` version.
    pub(crate) fn supported_writer_features(&self) -> Vec<TableFeature> {
        match self.min_writer_version() {
            TABLE_FEATURES_MIN_WRITER_VERSION => self
                .writer_features()
                .map(|f| f.to_vec())
                .unwrap_or_default(),
            v if (1..=6).contains(&v) => LEGACY_WRITER_FEATURES
                .iter()
                .filter(|f| f.is_valid_for_legacy_writer(v))
                .cloned()
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Returns the reader and writer features this protocol supports, as two lists that agree on
    /// reader-writer features.
    ///
    /// A legacy version implies a reader-writer feature only when both versions imply it, matching
    /// Delta Spark's `implicitlySupportedFeatures`: `(1,5)` does not support `columnMapping`, and
    /// on `(2,7)` the explicit `writerFeatures` decide. Explicit table-features lists are kept
    /// as written.
    fn supported_feature_lists(&self) -> (Vec<TableFeature>, Vec<TableFeature>) {
        let mut reader = self.supported_reader_features();
        let mut writer = self.supported_writer_features();
        if self.min_reader_version() < TABLE_FEATURES_MIN_READER_VERSION {
            reader.retain(|feature| writer.contains(feature));
        }
        if self.min_writer_version() < TABLE_FEATURES_MIN_WRITER_VERSION {
            writer.retain(|feature| {
                feature.feature_type() != FeatureType::ReaderWriter || reader.contains(feature)
            });
        }
        (reader, writer)
    }

    /// Builds the protocol that replaces this one and supports the given feature lists, which
    /// must already hold every feature this protocol supports, including unknown ones.
    fn with_feature_lists(
        &self,
        reader: Vec<TableFeature>,
        writer: Vec<TableFeature>,
    ) -> KernelResult<Protocol> {
        // Writer-only enablement must not force a reader upgrade. When every reader feature is
        // already implied by the table's legacy reader version (for example `columnMapping` on
        // reader v2), keep that version and leave `readerFeatures` absent, so legacy reader
        // clients are not needlessly locked out (PROTOCOL.md: writer-only features do not raise
        // reader requirements). Promote to the table-features reader version only when a reader
        // feature is newly required.
        let current_reader_version = self.min_reader_version();
        if current_reader_version < TABLE_FEATURES_MIN_READER_VERSION
            && reader
                .iter()
                .all(|f| f.is_valid_for_legacy_reader(current_reader_version))
        {
            return Protocol::try_new(
                current_reader_version,
                TABLE_FEATURES_MIN_WRITER_VERSION,
                None::<Vec<TableFeature>>,
                Some(writer),
            );
        }
        Protocol::try_new_modern(reader, writer)
    }
}

/// Returns the features that a `delta.feature.<name>=supported` signal may add to the protocol
/// (see [`FeatureInfo::accepts_feature_signal`]).
pub(crate) fn features_accepting_signals() -> impl Iterator<Item = TableFeature> {
    TableFeature::iter().filter(|feature| feature.info().accepts_feature_signal)
}

/// Add `feature` to the appropriate feature list(s) for its type, skipping duplicates.
pub(crate) fn add_feature_to_lists(
    feature: TableFeature,
    reader_features: &mut Vec<TableFeature>,
    writer_features: &mut Vec<TableFeature>,
) {
    match feature.feature_type() {
        FeatureType::ReaderWriter => {
            if !reader_features.contains(&feature) {
                reader_features.push(feature.clone());
            }
            if !writer_features.contains(&feature) {
                writer_features.push(feature);
            }
        }
        FeatureType::WriterOnly | FeatureType::Unknown => {
            if !writer_features.contains(&feature) {
                writer_features.push(feature);
            }
        }
    }
}

/// Returns the requested features and all their prerequisites, each at the strongest level any
/// request or rule requires, in first-seen order.
///
/// Follows `Supported` and `Enabled` rules recursively and revisits a feature when a later rule
/// raises it to `Enabled`, because enabled features can carry more rules. Exclusions and custom
/// checks are left for validating the resulting table.
pub(crate) fn expand_feature_dependencies(
    requests: impl IntoIterator<Item = (TableFeature, FeatureLevel)>,
) -> Vec<(TableFeature, FeatureLevel)> {
    // Records `feature` at `level` unless it is already at least that level, and queues it so its
    // rules for the new level are followed.
    fn raise(
        features: &mut Vec<(TableFeature, FeatureLevel)>,
        pending: &mut Vec<usize>,
        feature: TableFeature,
        level: FeatureLevel,
    ) {
        match features
            .iter()
            .position(|(existing, _)| *existing == feature)
        {
            Some(index) if features[index].1 >= level => {}
            Some(index) => {
                features[index].1 = level;
                pending.push(index);
            }
            None => {
                features.push((feature, level));
                pending.push(features.len() - 1);
            }
        }
    }

    let mut features = Vec::new();
    let mut pending = Vec::new();
    for (feature, level) in requests {
        raise(&mut features, &mut pending, feature, level);
    }
    let mut next = 0;
    while let Some(&index) = pending.get(next) {
        next += 1;
        let (feature, level) = features[index].clone();
        for requirement in feature.info().direct_requirements(level) {
            let (dependency, level) = match requirement {
                FeatureRequirement::Supported(dependency) => (dependency, FeatureLevel::Supported),
                FeatureRequirement::Enabled(dependency) => (dependency, FeatureLevel::Enabled),
                FeatureRequirement::NotSupported(_)
                | FeatureRequirement::NotEnabled(_)
                | FeatureRequirement::Custom(_) => continue,
            };
            raise(&mut features, &mut pending, dependency.clone(), level);
        }
    }
    features
}

/// Enable each `allowed_table_features` entry whose [`EnablementCheck::EnabledIf`] check is
/// satisfied by `table_properties`, appending it to `reader_features`/`writer_features`
/// (deduplicated). Features with [`EnablementCheck::AlwaysIfSupported`] are skipped since they need
/// no property-driven enablement. Dependency resolution is separate from feature selection.
pub(crate) fn auto_enable_property_driven_features(
    allowed_table_features: impl IntoIterator<Item = TableFeature>,
    table_properties: &TableProperties,
    reader_features: &mut Vec<TableFeature>,
    writer_features: &mut Vec<TableFeature>,
) {
    for table_feature in allowed_table_features {
        if let EnablementCheck::EnabledIf(check) = table_feature.info().enablement_check
            && check(table_properties)
        {
            add_feature_to_lists(table_feature, reader_features, writer_features);
        }
    }
}

/// Enforce that `protocol.min_reader_version()` lies within
/// [`MIN_VALID_RW_VERSION`]..=[`MAX_VALID_READER_VERSION`]. Below the minimum yields
/// [`KernelError::InvalidProtocol`]; above the maximum yields [`KernelError::Unsupported`].
pub(crate) fn check_reader_version_range(protocol: &Protocol) -> KernelResult<()> {
    require!(
        protocol.min_reader_version() >= MIN_VALID_RW_VERSION,
        KernelError::InvalidProtocol(format!(
            "min_reader_version must be >= {MIN_VALID_RW_VERSION}, got {}",
            protocol.min_reader_version()
        ))
    );
    if protocol.min_reader_version() > MAX_VALID_READER_VERSION {
        return Err(KernelError::unsupported(format!(
            "Unsupported minimum reader version {}",
            protocol.min_reader_version()
        )));
    }
    Ok(())
}

/// Protocol-level check that the kernel can read tables governed by `protocol`.
///
/// Unlike `TableConfiguration::ensure_operation_supported`, this does not require a
/// `Metadata` action or any table properties.
pub(crate) fn ensure_table_can_be_read(protocol: &Protocol) -> KernelResult<()> {
    check_reader_version_range(protocol)?;

    for feature in protocol.supported_reader_features() {
        match feature.info().kernel_support {
            KernelSupport::Supported => {}
            KernelSupport::NotSupported => {
                return Err(KernelError::unsupported(format!(
                    "Feature '{feature}' is not supported by kernel",
                )));
            }
            KernelSupport::Custom(_) => {}
            KernelSupport::SnapshotLoadOnly => snapshot_load_only(&feature, Operation::Scan)?,
        }
    }

    Ok(())
}

fn check_iceberg_native_v4_allowed_writer_features(
    protocol: &Protocol,
    iceberg_native_v4: &TableFeature,
) -> KernelResult<()> {
    let writer_features = protocol.writer_features().unwrap_or_default();
    if let Some(feature) = writer_features
        .iter()
        .find(|f| !ICEBERG_NATIVE_V4_ALLOWED_WRITER_FEATURE_SET.contains(*f))
    {
        return Err(KernelError::invalid_protocol(format!(
            "Feature '{iceberg_native_v4}' requires '{feature}' to not be supported"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use rstest::rstest;

    use super::*;
    use crate::schema::{StructField, StructType};
    use crate::unit_test_utils::MockProtocolBuilder;

    fn schema_with(data_type: DataType) -> StructType {
        StructType::try_new([StructField::nullable("c", data_type)]).unwrap()
    }

    fn properties(entries: &[(&str, &str)]) -> TableProperties {
        TableProperties::from(entries.iter().copied())
    }

    #[rstest]
    #[case::append_only(TableFeature::AppendOnly, &[("delta.appendOnly", "true")], None)]
    #[case::change_data_feed(
        TableFeature::ChangeDataFeed,
        &[("delta.enableChangeDataFeed", "true")],
        None
    )]
    #[case::in_commit_timestamps(
        TableFeature::InCommitTimestamp,
        &[("delta.enableInCommitTimestamps", "true")],
        None
    )]
    #[case::row_tracking(TableFeature::RowTracking, &[("delta.enableRowTracking", "true")], None)]
    #[case::iceberg_compat_v1(
        TableFeature::IcebergCompatV1,
        &[("delta.enableIcebergCompatV1", "true")],
        None
    )]
    #[case::iceberg_compat_v2(
        TableFeature::IcebergCompatV2,
        &[("delta.enableIcebergCompatV2", "true")],
        None
    )]
    #[case::iceberg_compat_v3(
        TableFeature::IcebergCompatV3,
        &[("delta.enableIcebergCompatV3", "true")],
        None
    )]
    #[case::iceberg_native_v4(
        TableFeature::IcebergNativeV4Preview,
        &[("delta.enableIcebergNativeV4", "true")],
        None
    )]
    #[case::column_mapping_name(
        TableFeature::ColumnMapping,
        &[("delta.columnMapping.mode", "name")],
        None
    )]
    #[case::column_mapping_id(
        TableFeature::ColumnMapping,
        &[("delta.columnMapping.mode", "id")],
        None
    )]
    #[case::deletion_vectors(
        TableFeature::DeletionVectors,
        &[("delta.enableDeletionVectors", "true")],
        None
    )]
    #[case::v2_checkpoint(TableFeature::V2Checkpoint, &[("delta.checkpointPolicy", "v2")], None)]
    #[case::type_widening(TableFeature::TypeWidening, &[("delta.enableTypeWidening", "true")], None)]
    #[case::variant_shredding(
        TableFeature::VariantShredding,
        &[("delta.enableVariantShredding", "true")],
        None
    )]
    #[case::timestamp_ntz(
        TableFeature::TimestampWithoutTimezone,
        &[],
        Some(DataType::TIMESTAMP_NTZ)
    )]
    #[case::variant_type(TableFeature::VariantType, &[], Some(DataType::unshredded_variant()))]
    fn metadata_requires_feature_only_for_its_property_or_column_type(
        #[case] feature: TableFeature,
        #[case] entries: &[(&str, &str)],
        #[case] column_type: Option<DataType>,
    ) {
        let protocol = MockProtocolBuilder::new().build();
        let schema = schema_with(column_type.unwrap_or(DataType::INTEGER));
        let info = feature.info();
        assert!(info.metadata_requires_feature(&protocol, &properties(entries), &schema));
        let plain = schema_with(DataType::INTEGER);
        assert!(!info.metadata_requires_feature(&protocol, &properties(&[]), &plain));
    }

    #[rstest]
    #[case::type_widening(
        TableFeature::TypeWidening,
        TableFeature::TypeWideningPreview,
        &[("delta.enableTypeWidening", "true")],
        DataType::INTEGER
    )]
    #[case::variant_type(
        TableFeature::VariantType,
        TableFeature::VariantTypePreview,
        &[],
        DataType::unshredded_variant()
    )]
    #[case::variant_shredding(
        TableFeature::VariantShredding,
        TableFeature::VariantShreddingPreview,
        &[("delta.enableVariantShredding", "true")],
        DataType::INTEGER
    )]
    fn metadata_requires_preview_name_only_when_the_protocol_supports_it(
        #[case] stable: TableFeature,
        #[case] preview: TableFeature,
        #[case] entries: &[(&str, &str)],
        #[case] column_type: DataType,
    ) {
        let (properties, schema) = (properties(entries), schema_with(column_type));
        let requires = |feature: &TableFeature, protocol: &Protocol| {
            feature
                .info()
                .metadata_requires_feature(protocol, &properties, &schema)
        };
        let without_preview = MockProtocolBuilder::new().build();
        let with_preview = MockProtocolBuilder::new()
            .with_features([preview.clone()])
            .build();
        assert!(requires(&stable, &without_preview));
        assert!(!requires(&preview, &without_preview));
        assert!(requires(&preview, &with_preview));
        assert!(!requires(&stable, &with_preview));
    }
    #[rstest]
    #[case::column_mapping_legacy(
        2,
        &[TableFeature::ColumnMapping],
        &[TableFeature::ColumnMapping]
    )]
    #[case::writer_v5_without_reader_v2(1, &[], &[])]
    fn supported_feature_lists_keep_column_mapping_only_when_both_versions_imply_it(
        #[case] reader_version: i32,
        #[case] expected_reader: &[TableFeature],
        #[case] expected_writer_rw: &[TableFeature],
    ) {
        let protocol = Protocol::try_new(
            reader_version,
            5,
            None::<Vec<TableFeature>>,
            None::<Vec<TableFeature>>,
        )
        .unwrap();
        let (reader, writer) = protocol.supported_feature_lists();
        assert_eq!(reader, expected_reader);
        let writer_rw: Vec<_> = writer
            .into_iter()
            .filter(|f| f.feature_type() == FeatureType::ReaderWriter)
            .collect();
        assert_eq!(writer_rw, expected_writer_rw);
    }

    fn legacy(reader: i32, writer: i32) -> Protocol {
        Protocol::try_new(reader, writer, TableFeature::NO_LIST, TableFeature::NO_LIST).unwrap()
    }

    fn listed(
        reader: i32,
        readers: Option<Vec<TableFeature>>,
        writers: Vec<TableFeature>,
    ) -> Protocol {
        Protocol::try_new(
            reader,
            TABLE_FEATURES_MIN_WRITER_VERSION,
            readers,
            Some(writers),
        )
        .unwrap()
    }

    #[rstest]
    #[case::legacy_1_1(legacy(1, 1), &[])]
    #[case::legacy_1_2(legacy(1, 2), &[TableFeature::AppendOnly, TableFeature::Invariants])]
    #[case::legacy_1_3(
        legacy(1, 3),
        &[TableFeature::AppendOnly, TableFeature::Invariants, TableFeature::CheckConstraints]
    )]
    #[case::legacy_1_4(
        legacy(1, 4),
        &[
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
        ]
    )]
    // Column mapping needs reader version 2 as well as writer version 5.
    #[case::legacy_1_5(
        legacy(1, 5),
        &[
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
        ]
    )]
    #[case::legacy_2_5(
        legacy(2, 5),
        &[
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::ColumnMapping,
        ]
    )]
    #[case::legacy_2_6(
        legacy(2, 6),
        &[
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::ColumnMapping,
            TableFeature::IdentityColumns,
        ]
    )]
    // Writer 7 decides by name.
    #[case::reader_1_writer_7(
        listed(1, None, vec![TableFeature::AppendOnly, TableFeature::InCommitTimestamp]),
        &[TableFeature::AppendOnly, TableFeature::InCommitTimestamp]
    )]
    // Reader 2 covers column mapping, but only when writer 7 lists it.
    #[case::reader_2_writer_7_listing_mapping(
        listed(2, None, vec![TableFeature::ColumnMapping]),
        &[TableFeature::ColumnMapping]
    )]
    #[case::reader_2_writer_7_omitting_mapping(
        listed(2, None, vec![TableFeature::AppendOnly]),
        &[TableFeature::AppendOnly]
    )]
    #[case::reader_3_writer_7(
        listed(
            3,
            Some(vec![TableFeature::DeletionVectors]),
            vec![TableFeature::DeletionVectors, TableFeature::AppendOnly]
        ),
        &[TableFeature::DeletionVectors, TableFeature::AppendOnly]
    )]
    // A reader-writer feature listed only in writerFeatures still counts for column mapping, for
    // tables an earlier Delta Spark bug created.
    #[case::reader_3_writer_7_mapping_in_writer_list_only(
        listed(3, Some(vec![]), vec![TableFeature::ColumnMapping]),
        &[TableFeature::ColumnMapping]
    )]
    #[case::reader_3_writer_7_unknown_feature(
        listed(3, Some(vec![]), vec![TableFeature::Unknown("futureFeature".to_string())]),
        &[TableFeature::Unknown("futureFeature".to_string())]
    )]
    fn supports_feature_follows_versions_and_feature_lists(
        #[case] protocol: Protocol,
        #[case] expected: &[TableFeature],
    ) {
        let unknown = TableFeature::Unknown("futureFeature".to_string());
        for feature in TableFeature::iter().chain([unknown]) {
            assert_eq!(
                protocol.supports_feature(&feature),
                expected.contains(&feature),
                "{feature}"
            );
        }
        // The full set must match the same independent expectation, not just agree with the
        // single-feature query.
        let expected: HashSet<TableFeature> = expected.iter().cloned().collect();
        assert_eq!(protocol.supported_features(), expected);
    }

    #[rstest]
    #[case::legacy_writer_v2(1, 2, None, None, false)]
    #[case::legacy_column_mapping(2, 5, None, None, true)]
    #[case::writer_v5_without_reader_v2(1, 5, None, None, false)]
    #[case::reader_v1_writer_v7(1, 7, None, Some(vec![TableFeature::AppendOnly]), false)]
    #[case::reader_v2_writer_v7_listing_mapping(
        2,
        7,
        None,
        Some(vec![TableFeature::ColumnMapping]),
        true
    )]
    #[case::reader_v3_writer_v7_mapping_in_writer_list_only(
        3,
        7,
        Some(vec![]),
        Some(vec![TableFeature::ColumnMapping]),
        true
    )]
    #[case::reader_v3_writer_v7_with_unknown(
        3,
        7,
        Some(vec![TableFeature::DeletionVectors]),
        Some(vec![
            TableFeature::DeletionVectors,
            TableFeature::AppendOnly,
            TableFeature::Unknown("futureFeature".to_string()),
        ]),
        false
    )]
    fn supported_features_agrees_with_supports_feature(
        #[case] reader_version: i32,
        #[case] writer_version: i32,
        #[case] reader_features: Option<Vec<TableFeature>>,
        #[case] writer_features: Option<Vec<TableFeature>>,
        #[case] expect_column_mapping: bool,
    ) {
        let protocol = Protocol::try_new(
            reader_version,
            writer_version,
            reader_features,
            writer_features.clone(),
        )
        .unwrap();
        let supported = protocol.supported_features();
        let candidates = TableFeature::iter().chain(writer_features.into_iter().flatten());
        for feature in candidates {
            assert_eq!(
                supported.contains(&feature),
                protocol.supports_feature(&feature),
                "{feature} on ({reader_version},{writer_version})"
            );
        }
        assert_eq!(
            supported.contains(&TableFeature::ColumnMapping),
            expect_column_mapping
        );
    }

    fn protocol(
        reader_version: i32,
        writer_version: i32,
        reader_features: Option<Vec<TableFeature>>,
        writer_features: Option<Vec<TableFeature>>,
    ) -> Protocol {
        Protocol::try_new(
            reader_version,
            writer_version,
            reader_features,
            writer_features,
        )
        .unwrap()
    }

    fn feature_set(features: Option<&[TableFeature]>) -> HashSet<TableFeature> {
        features.unwrap_or_default().iter().cloned().collect()
    }

    const LEGACY_W2: [TableFeature; 2] = [TableFeature::AppendOnly, TableFeature::Invariants];
    const LEGACY_W5: [TableFeature; 5] = [
        TableFeature::AppendOnly,
        TableFeature::Invariants,
        TableFeature::CheckConstraints,
        TableFeature::ChangeDataFeed,
        TableFeature::GeneratedColumns,
    ];

    fn with(base: &[TableFeature], extra: &[TableFeature]) -> Option<Vec<TableFeature>> {
        Some(base.iter().chain(extra).cloned().collect())
    }

    #[rstest]
    // A writer-only addition keeps a legacy reader version.
    #[case::ict_from_1_1(
        protocol(1, 1, None, None),
        &[TableFeature::InCommitTimestamp],
        protocol(1, 7, None, with(&[], &[TableFeature::InCommitTimestamp]))
    )]
    #[case::ict_from_1_2(
        protocol(1, 2, None, None),
        &[TableFeature::InCommitTimestamp],
        protocol(1, 7, None, with(&LEGACY_W2, &[TableFeature::InCommitTimestamp]))
    )]
    #[case::ict_from_1_5(
        protocol(1, 5, None, None),
        &[TableFeature::InCommitTimestamp],
        protocol(1, 7, None, with(&LEGACY_W5, &[TableFeature::InCommitTimestamp]))
    )]
    #[case::ict_from_2_5(
        protocol(2, 5, None, None),
        &[TableFeature::InCommitTimestamp],
        protocol(
            2,
            7,
            None,
            with(&LEGACY_W5, &[TableFeature::ColumnMapping, TableFeature::InCommitTimestamp])
        )
    )]
    #[case::ict_from_2_6(
        protocol(2, 6, None, None),
        &[TableFeature::InCommitTimestamp],
        protocol(
            2,
            7,
            None,
            with(
                &LEGACY_W5,
                &[
                    TableFeature::ColumnMapping,
                    TableFeature::IdentityColumns,
                    TableFeature::InCommitTimestamp,
                ]
            )
        )
    )]
    #[case::ict_from_1_7(
        protocol(1, 7, None, with(&[TableFeature::AppendOnly], &[])),
        &[TableFeature::InCommitTimestamp],
        protocol(1, 7, None, with(&[TableFeature::AppendOnly, TableFeature::InCommitTimestamp], &[]))
    )]
    #[case::ict_from_2_7_with_mapping(
        protocol(2, 7, None, with(&[TableFeature::ColumnMapping], &[])),
        &[TableFeature::InCommitTimestamp],
        protocol(
            2,
            7,
            None,
            with(&[TableFeature::ColumnMapping, TableFeature::InCommitTimestamp], &[])
        )
    )]
    #[case::ict_from_2_7_without_mapping(
        protocol(2, 7, None, with(&[TableFeature::AppendOnly], &[])),
        &[TableFeature::InCommitTimestamp],
        protocol(2, 7, None, with(&[TableFeature::AppendOnly, TableFeature::InCommitTimestamp], &[]))
    )]
    #[case::ict_from_3_7(
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping], &[]),
            with(&[TableFeature::ColumnMapping, TableFeature::AppendOnly], &[])
        ),
        &[TableFeature::InCommitTimestamp],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping], &[]),
            with(
                &[
                    TableFeature::ColumnMapping,
                    TableFeature::AppendOnly,
                    TableFeature::InCommitTimestamp,
                ],
                &[]
            )
        )
    )]
    // A reader-writer addition moves to table-features versions and lists every supported
    // feature, including the ones the legacy versions implied.
    #[case::dv_from_1_1(
        protocol(1, 1, None, None),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(&[TableFeature::DeletionVectors], &[])
        )
    )]
    #[case::dv_from_1_2(
        protocol(1, 2, None, None),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(&LEGACY_W2, &[TableFeature::DeletionVectors])
        )
    )]
    #[case::dv_from_1_5(
        protocol(1, 5, None, None),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(&LEGACY_W5, &[TableFeature::DeletionVectors])
        )
    )]
    #[case::dv_from_2_5(
        protocol(2, 5, None, None),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping, TableFeature::DeletionVectors], &[]),
            with(&LEGACY_W5, &[TableFeature::ColumnMapping, TableFeature::DeletionVectors])
        )
    )]
    #[case::dv_from_2_6(
        protocol(2, 6, None, None),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping, TableFeature::DeletionVectors], &[]),
            with(
                &LEGACY_W5,
                &[
                    TableFeature::ColumnMapping,
                    TableFeature::IdentityColumns,
                    TableFeature::DeletionVectors,
                ]
            )
        )
    )]
    #[case::dv_from_1_7(
        protocol(1, 7, None, with(&[TableFeature::AppendOnly], &[])),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(&[TableFeature::AppendOnly, TableFeature::DeletionVectors], &[])
        )
    )]
    #[case::dv_from_2_7_with_mapping(
        protocol(2, 7, None, with(&[TableFeature::ColumnMapping], &[])),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping, TableFeature::DeletionVectors], &[]),
            with(&[TableFeature::ColumnMapping, TableFeature::DeletionVectors], &[])
        )
    )]
    #[case::dv_from_2_7_without_mapping(
        protocol(2, 7, None, with(&[TableFeature::AppendOnly], &[])),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(&[TableFeature::AppendOnly, TableFeature::DeletionVectors], &[])
        )
    )]
    #[case::dv_from_3_7(
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping], &[]),
            with(&[TableFeature::ColumnMapping, TableFeature::AppendOnly], &[])
        ),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping, TableFeature::DeletionVectors], &[]),
            with(
                &[
                    TableFeature::ColumnMapping,
                    TableFeature::AppendOnly,
                    TableFeature::DeletionVectors,
                ],
                &[]
            )
        )
    )]
    // Requested features bring their support prerequisites.
    #[case::row_tracking_adds_domain_metadata(
        protocol(1, 2, None, None),
        &[TableFeature::RowTracking],
        protocol(
            1,
            7,
            None,
            with(&LEGACY_W2, &[TableFeature::RowTracking, TableFeature::DomainMetadata])
        )
    )]
    #[case::iceberg_compat_v2_adds_column_mapping(
        protocol(1, 1, None, None),
        &[TableFeature::IcebergCompatV2],
        protocol(
            3,
            7,
            with(&[TableFeature::ColumnMapping], &[]),
            with(&[TableFeature::IcebergCompatV2, TableFeature::ColumnMapping], &[])
        )
    )]
    #[case::catalog_managed_adds_in_commit_timestamps(
        protocol(1, 1, None, None),
        &[TableFeature::CatalogManaged],
        protocol(
            3,
            7,
            with(&[TableFeature::CatalogManaged], &[]),
            with(&[TableFeature::CatalogManaged, TableFeature::InCommitTimestamp], &[])
        )
    )]
    // Unknown features in explicit lists stay, so clients that know them still refuse the table.
    #[case::dv_keeps_unknown_features_on_3_7(
        protocol(
            3,
            7,
            with(&[TableFeature::Unknown("futureRw".to_string())], &[]),
            with(
                &[
                    TableFeature::Unknown("futureRw".to_string()),
                    TableFeature::Unknown("futureW".to_string()),
                ],
                &[]
            )
        ),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(
                &[TableFeature::Unknown("futureRw".to_string()), TableFeature::DeletionVectors],
                &[]
            ),
            with(
                &[
                    TableFeature::Unknown("futureRw".to_string()),
                    TableFeature::Unknown("futureW".to_string()),
                    TableFeature::DeletionVectors,
                ],
                &[]
            )
        )
    )]
    #[case::ict_keeps_unknown_writer_feature_on_1_7(
        protocol(1, 7, None, with(&[TableFeature::Unknown("futureW".to_string())], &[])),
        &[TableFeature::InCommitTimestamp],
        protocol(
            1,
            7,
            None,
            with(
                &[TableFeature::Unknown("futureW".to_string()), TableFeature::InCommitTimestamp],
                &[]
            )
        )
    )]
    #[case::dv_keeps_unknown_writer_feature_from_1_7(
        protocol(1, 7, None, with(&[TableFeature::Unknown("futureW".to_string())], &[])),
        &[TableFeature::DeletionVectors],
        protocol(
            3,
            7,
            with(&[TableFeature::DeletionVectors], &[]),
            with(
                &[TableFeature::Unknown("futureW".to_string()), TableFeature::DeletionVectors],
                &[]
            )
        )
    )]
    #[case::already_implied_by_legacy_version(
        protocol(1, 2, None, None),
        &[TableFeature::AppendOnly],
        protocol(1, 2, None, None)
    )]
    fn with_added_features_adds_requested_features_and_their_prerequisites(
        #[case] current: Protocol,
        #[case] additions: &[TableFeature],
        #[case] expected: Protocol,
    ) {
        let actual = current.with_added_features(additions.iter()).unwrap();
        assert_eq!(
            (actual.min_reader_version(), actual.min_writer_version()),
            (expected.min_reader_version(), expected.min_writer_version())
        );
        assert_eq!(
            feature_set(actual.reader_features()),
            feature_set(expected.reader_features())
        );
        assert_eq!(
            feature_set(actual.writer_features()),
            feature_set(expected.writer_features())
        );
        // Support the protocol already had stays.
        for feature in TableFeature::iter() {
            if current.supports_feature(&feature) {
                assert!(actual.supports_feature(&feature), "{feature} was dropped");
            }
        }
    }

    #[rstest]
    #[case::no_dependencies(
        &[(TableFeature::DeletionVectors, FeatureLevel::Supported)],
        &[(TableFeature::DeletionVectors, FeatureLevel::Supported)]
    )]
    #[case::direct_dependency(
        &[(TableFeature::RowTracking, FeatureLevel::Supported)],
        &[
            (TableFeature::RowTracking, FeatureLevel::Supported),
            (TableFeature::DomainMetadata, FeatureLevel::Supported),
        ]
    )]
    #[case::supported_iceberg_compat_v2(
        &[(TableFeature::IcebergCompatV2, FeatureLevel::Supported)],
        &[
            (TableFeature::IcebergCompatV2, FeatureLevel::Supported),
            (TableFeature::ColumnMapping, FeatureLevel::Supported),
        ]
    )]
    #[case::enabled_iceberg_compat_v2(
        &[(TableFeature::IcebergCompatV2, FeatureLevel::Enabled)],
        &[
            (TableFeature::IcebergCompatV2, FeatureLevel::Enabled),
            (TableFeature::ColumnMapping, FeatureLevel::Enabled),
        ]
    )]
    #[case::transitive_iceberg_compat_v3(
        &[(TableFeature::IcebergCompatV3, FeatureLevel::Enabled)],
        &[
            (TableFeature::IcebergCompatV3, FeatureLevel::Enabled),
            (TableFeature::ColumnMapping, FeatureLevel::Enabled),
            (TableFeature::RowTracking, FeatureLevel::Enabled),
            (TableFeature::DomainMetadata, FeatureLevel::Supported),
        ]
    )]
    #[case::transitive_iceberg_native_v4_preview(
        &[(TableFeature::IcebergNativeV4Preview, FeatureLevel::Supported)],
        &[
            (TableFeature::IcebergNativeV4Preview, FeatureLevel::Supported),
            (TableFeature::AdaptiveMetadataPreview, FeatureLevel::Enabled),
            (TableFeature::ColumnMapping, FeatureLevel::Enabled),
            (TableFeature::RowTracking, FeatureLevel::Enabled),
            (TableFeature::DomainMetadata, FeatureLevel::Enabled),
            (TableFeature::DeletionVectors, FeatureLevel::Enabled),
            (TableFeature::InCommitTimestamp, FeatureLevel::Enabled),
        ]
    )]
    #[case::overlapping_roots(
        &[
            (TableFeature::RowTracking, FeatureLevel::Supported),
            (TableFeature::ClusteredTable, FeatureLevel::Supported),
        ],
        &[
            (TableFeature::RowTracking, FeatureLevel::Supported),
            (TableFeature::ClusteredTable, FeatureLevel::Supported),
            (TableFeature::DomainMetadata, FeatureLevel::Supported),
        ]
    )]
    #[case::duplicate_requests(
        &[
            (TableFeature::DeletionVectors, FeatureLevel::Supported),
            (TableFeature::DeletionVectors, FeatureLevel::Supported),
        ],
        &[(TableFeature::DeletionVectors, FeatureLevel::Supported)]
    )]
    #[case::same_feature_at_both_levels(
        &[
            (TableFeature::DeletionVectors, FeatureLevel::Supported),
            (TableFeature::DeletionVectors, FeatureLevel::Enabled),
        ],
        &[(TableFeature::DeletionVectors, FeatureLevel::Enabled)]
    )]
    #[case::strongest_level_wins(
        &[
            (TableFeature::ColumnMapping, FeatureLevel::Supported),
            (TableFeature::IcebergCompatV2, FeatureLevel::Enabled),
        ],
        &[
            (TableFeature::ColumnMapping, FeatureLevel::Enabled),
            (TableFeature::IcebergCompatV2, FeatureLevel::Enabled),
        ]
    )]
    fn expand_feature_dependencies_returns_each_prerequisite_at_its_strongest_level(
        #[case] requested: &[(TableFeature, FeatureLevel)],
        #[case] expected: &[(TableFeature, FeatureLevel)],
    ) {
        // WHEN: the requests expand, in the given and in the reversed order
        // THEN: each feature appears once, at the strongest level any request or rule requires
        let check = |requests: Vec<(TableFeature, FeatureLevel)>| {
            let actual = expand_feature_dependencies(requests);
            let actual_levels: HashMap<_, _> = actual.iter().cloned().collect();
            let expected_levels: HashMap<_, _> = expected.iter().cloned().collect();
            assert_eq!(
                actual.len(),
                actual_levels.len(),
                "duplicate entries: {actual:?}"
            );
            assert_eq!(actual_levels, expected_levels);
        };
        check(requested.to_vec());
        check(requested.iter().rev().cloned().collect());
    }

    #[test]
    fn expand_feature_dependencies_returns_features_in_first_seen_order() {
        let expanded = expand_feature_dependencies([
            (TableFeature::IcebergCompatV2, FeatureLevel::Supported),
            (TableFeature::RowTracking, FeatureLevel::Supported),
        ]);
        let order: Vec<_> = expanded.into_iter().map(|(feature, _)| feature).collect();
        assert_eq!(
            order,
            [
                TableFeature::IcebergCompatV2,
                TableFeature::RowTracking,
                TableFeature::ColumnMapping,
                TableFeature::DomainMetadata,
            ]
        );
    }

    #[test]
    fn direct_requirements_add_enabled_rules_for_enabled_features_and_always_if_supported() {
        let v2 = TableFeature::IcebergCompatV2.info();
        assert_eq!(v2.direct_requirements(FeatureLevel::Supported).count(), 1);
        assert_eq!(v2.direct_requirements(FeatureLevel::Enabled).count(), 5);
        // A feature enabled by support alone applies both groups at either level.
        let always_enabled = FeatureInfo {
            min_legacy_version: None,
            kernel_support: KernelSupport::Supported,
            enablement_check: EnablementCheck::AlwaysIfSupported,
            ..ICEBERG_COMPAT_V2_INFO
        };
        for level in [FeatureLevel::Supported, FeatureLevel::Enabled] {
            assert_eq!(always_enabled.direct_requirements(level).count(), 5);
        }
    }

    #[rstest]
    #[case::reader_version_above_table_features(4, 2)]
    #[case::writer_version_above_table_features(1, 8)]
    fn supported_feature_lists_are_empty_for_unknown_versions(
        #[case] reader_version: i32,
        #[case] writer_version: i32,
    ) {
        let protocol = Protocol::try_new(
            reader_version,
            writer_version,
            None::<Vec<TableFeature>>,
            None::<Vec<TableFeature>>,
        )
        .unwrap();
        let (reader, writer) = (
            protocol.supported_reader_features(),
            protocol.supported_writer_features(),
        );
        if reader_version > TABLE_FEATURES_MIN_READER_VERSION {
            assert!(reader.is_empty());
        }
        if writer_version > TABLE_FEATURES_MIN_WRITER_VERSION {
            assert!(writer.is_empty());
        }
    }

    #[test]
    fn test_unknown_features() {
        let mixed_reader = &[
            TableFeature::DeletionVectors,
            TableFeature::unknown("cool_feature"),
            TableFeature::ColumnMapping,
        ];
        let mixed_writer = &[
            TableFeature::DeletionVectors,
            TableFeature::unknown("cool_feature"),
            TableFeature::AppendOnly,
        ];

        let reader_string = serde_json::to_string(mixed_reader).unwrap();
        let writer_string = serde_json::to_string(mixed_writer).unwrap();

        assert_eq!(
            &reader_string,
            "[\"deletionVectors\",\"cool_feature\",\"columnMapping\"]"
        );
        assert_eq!(
            &writer_string,
            "[\"deletionVectors\",\"cool_feature\",\"appendOnly\"]"
        );

        let typed_reader: Vec<TableFeature> = serde_json::from_str(&reader_string).unwrap();
        let typed_writer: Vec<TableFeature> = serde_json::from_str(&writer_string).unwrap();

        assert_eq!(typed_reader.len(), 3);
        assert_eq!(&typed_reader, mixed_reader);
        assert_eq!(typed_writer.len(), 3);
        assert_eq!(&typed_writer, mixed_writer);
    }

    /// Expected outcome of `ensure_table_can_be_read` for a given protocol: either readable,
    /// or an error of a specific variant.
    enum ExpectRead {
        Ok,
        InvalidProtocol,
        Unsupported,
    }

    #[rstest]
    #[case::reader_version_below_minimum(
        Protocol::new_unchecked(0, 1, None, None),
        ExpectRead::InvalidProtocol
    )]
    #[case::reader_version_above_maximum(
        Protocol::new_unchecked(99, 1, None, None),
        ExpectRead::Unsupported
    )]
    #[case::legacy_reader_v1(Protocol::try_new_legacy(1, 1).unwrap(), ExpectRead::Ok)]
    #[case::legacy_reader_v2(Protocol::try_new_legacy(2, 5).unwrap(), ExpectRead::Ok)]
    #[case::v3_empty_reader_features(
        Protocol::new_unchecked(3, 7, Some(vec![]), Some(vec![])),
        ExpectRead::Ok
    )]
    #[case::supported_explicit_feature(
        Protocol::try_new_modern(
            [TableFeature::DeletionVectors],
            [TableFeature::DeletionVectors],
        )
        .unwrap(),
        ExpectRead::Ok
    )]
    #[case::unknown_reader_feature(
        Protocol::try_new_modern(
            [TableFeature::unknown("notARealFeature")],
            [TableFeature::unknown("notARealFeature")],
        )
        .unwrap(),
        ExpectRead::Unsupported
    )]
    #[case::custom_support_feature(
        Protocol::try_new_modern(
            [TableFeature::CatalogManaged],
            [TableFeature::CatalogManaged],
        )
        .unwrap(),
        ExpectRead::Ok
    )]
    // adaptiveMetadata-preview is gated by the `adaptive-metadata-in-dev` cargo feature: readable
    // only when the flag is on, otherwise rejected as unsupported.
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::adaptive_metadata_supported(
            Protocol::try_new_modern(
                [TableFeature::AdaptiveMetadataPreview],
                [TableFeature::AdaptiveMetadataPreview],
            )
            .unwrap(),
            ExpectRead::Ok
        )
    )]
    #[cfg_attr(
        not(feature = "adaptive-metadata-in-dev"),
        case::adaptive_metadata_gated_off(
            Protocol::try_new_modern(
                [TableFeature::AdaptiveMetadataPreview],
                [TableFeature::AdaptiveMetadataPreview],
            )
            .unwrap(),
            ExpectRead::Unsupported
        )
    )]
    #[case::adaptive_metadata_released_load_only(
        Protocol::try_new_modern(
            [TableFeature::AdaptiveMetadata],
            [TableFeature::AdaptiveMetadata],
        )
        .unwrap(),
        ExpectRead::Unsupported
    )]
    #[case::adaptive_metadata_dev_load_only(
        Protocol::try_new_modern(
            [TableFeature::AdaptiveMetadataDev],
            [TableFeature::AdaptiveMetadataDev],
        )
        .unwrap(),
        ExpectRead::Unsupported
    )]
    fn validate_protocol_for_read(#[case] protocol: Protocol, #[case] expected: ExpectRead) {
        let result = ensure_table_can_be_read(&protocol);
        match expected {
            ExpectRead::Ok => result.expect("protocol must be readable"),
            ExpectRead::InvalidProtocol => assert!(
                matches!(result, Err(KernelError::InvalidProtocol(_))),
                "expected InvalidProtocol, got: {result:?}"
            ),
            ExpectRead::Unsupported => assert!(
                matches!(result, Err(KernelError::Unsupported(_))),
                "expected Unsupported, got: {result:?}"
            ),
        }
    }

    #[test]
    fn test_timestamp_ntz_legacy_alias() {
        assert_eq!(
            TableFeature::from("timestampNtz"),
            TableFeature::TimestampWithoutTimezone
        );
        assert_eq!(
            TableFeature::from("timestampWithoutTimezone"),
            TableFeature::TimestampWithoutTimezone
        );

        assert_eq!(
            serde_json::from_str::<TableFeature>("\"timestampNtz\"").unwrap(),
            TableFeature::TimestampWithoutTimezone
        );
        assert_eq!(
            serde_json::from_str::<TableFeature>("\"timestampWithoutTimezone\"").unwrap(),
            TableFeature::TimestampWithoutTimezone
        );

        assert_eq!(
            TableFeature::TimestampWithoutTimezone.to_string(),
            "timestampNtz"
        );
        assert_eq!(
            TableFeature::TimestampWithoutTimezone.as_ref(),
            "timestampNtz"
        );
        assert_eq!(
            serde_json::to_string(&TableFeature::TimestampWithoutTimezone).unwrap(),
            "\"timestampNtz\""
        );
    }

    #[test]
    fn test_roundtrip_table_features() {
        for feature in TableFeature::iter() {
            let expected = match feature {
                TableFeature::AppendOnly => "appendOnly",
                TableFeature::Invariants => "invariants",
                TableFeature::CheckConstraints => "checkConstraints",
                TableFeature::CheckpointProtection => "checkpointProtection",
                TableFeature::ChangeDataFeed => "changeDataFeed",
                TableFeature::GeneratedColumns => "generatedColumns",
                TableFeature::IdentityColumns => "identityColumns",
                TableFeature::InCommitTimestamp => "inCommitTimestamp",
                TableFeature::RowTracking => "rowTracking",
                TableFeature::DomainMetadata => "domainMetadata",
                TableFeature::IcebergCompatV1 => "icebergCompatV1",
                TableFeature::IcebergCompatV2 => "icebergCompatV2",
                TableFeature::IcebergCompatV3 => "icebergCompatV3",
                TableFeature::IcebergNativeV4Preview => "icebergNativeV4-preview",
                TableFeature::IcebergNativeV4 => "icebergNativeV4",
                TableFeature::IcebergNativeV4Dev => "icebergNativeV4-dev",
                TableFeature::ClusteredTable => "clustering",
                TableFeature::MaterializePartitionColumns => "materializePartitionColumns",
                TableFeature::CatalogManaged => "catalogManaged",
                TableFeature::CatalogOwnedPreview => "catalogOwned-preview",
                TableFeature::ColumnMapping => "columnMapping",
                TableFeature::DeletionVectors => "deletionVectors",
                TableFeature::TimestampWithoutTimezone => "timestampNtz",
                TableFeature::TypeWidening => "typeWidening",
                TableFeature::TypeWideningPreview => "typeWidening-preview",
                TableFeature::V2Checkpoint => "v2Checkpoint",
                TableFeature::VacuumProtocolCheck => "vacuumProtocolCheck",
                TableFeature::VariantType => "variantType",
                TableFeature::VariantTypePreview => "variantType-preview",
                TableFeature::VariantShredding => "variantShredding",
                TableFeature::VariantShreddingPreview => "variantShredding-preview",
                TableFeature::FileType => "fileType",
                TableFeature::FileTypePreview => "fileType-preview",
                TableFeature::AdaptiveMetadataPreview => "adaptiveMetadata-preview",
                TableFeature::AdaptiveMetadata => "adaptiveMetadata",
                TableFeature::AdaptiveMetadataDev => "adaptiveMetadata-dev",
                TableFeature::AllowColumnDefaults => "allowColumnDefaults",
                TableFeature::Collations => "collations",
                TableFeature::CollationsPreview => "collations-preview",
                TableFeature::GeospatialType => "geospatial",
                TableFeature::Unknown(_) => continue, // tested in test_unknown_features
            };

            // strum
            assert_eq!(feature.to_string(), expected);
            assert_eq!(feature, TableFeature::from(expected));

            // json
            let serialized = serde_json::to_string(&feature).unwrap();
            assert_eq!(serialized, format!("\"{expected}\""));

            let deserialized: TableFeature = serde_json::from_str(&serialized).unwrap();
            assert_eq!(deserialized, feature);
        }
    }

    #[rstest]
    #[case::adaptive_metadata_preview(
        TableFeature::AdaptiveMetadataPreview,
        !cfg!(feature = "adaptive-metadata-in-dev")
    )]
    #[case::iceberg_native_v4_preview(
        TableFeature::IcebergNativeV4Preview,
        !cfg!(feature = "adaptive-metadata-in-dev")
    )]
    #[case::adaptive_metadata(TableFeature::AdaptiveMetadata, true)]
    #[case::adaptive_metadata_dev(TableFeature::AdaptiveMetadataDev, true)]
    #[case::iceberg_native_v4(TableFeature::IcebergNativeV4, true)]
    #[case::iceberg_native_v4_dev(TableFeature::IcebergNativeV4Dev, true)]
    #[case::supported_feature(TableFeature::DeletionVectors, false)]
    fn is_load_only_follows_adaptive_metadata_cargo_feature(
        #[case] feature: TableFeature,
        #[case] expected: bool,
    ) {
        assert_eq!(feature.is_load_only(), expected, "{feature}");
    }
}
