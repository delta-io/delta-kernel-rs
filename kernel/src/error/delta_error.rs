//! Catalog-backed Delta failures and their diagnostic parameters.

use std::backtrace::Backtrace;
use std::error::Error as StdError;
use std::fmt;

use super::{BoxedError, DeltaErrorCondition, KernelError};
use crate::expressions::ColumnName;
use crate::schema::{DataType, StructType};
use crate::table_properties::{COLUMN_MAPPING_MAX_COLUMN_ID, LOG_RETENTION_DURATION};
use crate::{KernelResult, Version};

/// A catalog-defined Delta failure that terminates the current operation.
///
/// Match on [`Self::condition`] and [`Self::sql_state`], not on diagnostic messages or parameter
/// values. A failure does not invalidate the snapshot or require engine shutdown.
///
/// Use [`Self::name`] and [`Self::sql_state`] to read the condition's classification directly.
/// Catalog template details are available on [`DeltaErrorCondition`].
///
/// [`fmt::Display`] renders only the catalog message. The original cause is available through
/// [`StdError::source`], and [`fmt::Debug`] includes every field and the rendered message.
/// Diagnostic values are not redacted. Connectors are responsible for redacting telemetry.
///
/// Constructors may accept an optional diagnostic source. Passing `None` leaves
/// the source chain empty; it does not affect the catalog condition or message parameters.
pub struct DeltaError {
    condition: DeltaErrorCondition,
    parameters: Box<[DeltaErrorParameter]>,
    source: Option<BoxedError>,
    backtrace: Backtrace,
}

/// A named, stringified diagnostic value for a [`DeltaError`] message template.
///
/// The name is a stable catalog identifier. The value is diagnostic text, not a classification key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeltaErrorParameter {
    name: &'static str,
    value: String,
}

impl DeltaError {
    /// Constructs an error for `condition` in tests.
    ///
    /// `values` supplies one string per catalog parameter in template order. `source` is an
    /// optional underlying cause. Returns the catalog error, or a Kernel error if the number of
    /// values does not match the number of parameters.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test(
        condition: DeltaErrorCondition,
        values: &[&str],
        source: Option<BoxedError>,
    ) -> KernelResult<Self> {
        let names = condition.parameter_names();
        if names.len() != values.len() {
            return Err(KernelError::generic(format!(
                "{} requires {} parameters, got {}",
                condition.name(),
                names.len(),
                values.len()
            )));
        }
        let parameters = names
            .iter()
            .zip(values)
            .map(|(name, value)| DeltaErrorParameter::new(name, value))
            .collect();
        Ok(Self::new(condition, parameters, source))
    }

    /// Returns the typed Delta condition.
    pub fn condition(&self) -> DeltaErrorCondition {
        self.condition
    }

    /// Returns the condition's stable catalog name.
    pub fn name(&self) -> &'static str {
        self.condition.name()
    }

    /// Returns the condition's five-character SQLSTATE, if the catalog defines one.
    pub fn sql_state(&self) -> Option<&'static str> {
        self.condition.sql_state()
    }

    /// Returns the named diagnostic parameters in catalog template order.
    pub fn parameters(&self) -> &[DeltaErrorParameter] {
        &self.parameters
    }

    /// Returns the rendered catalog message, equivalent to `self.to_string()`.
    ///
    /// See the [`fmt::Display`] implementation for the rendering contract.
    pub fn message(&self) -> String {
        self.to_string()
    }

    /// Returns the backtrace captured when this error was constructed.
    ///
    /// Every construction calls [`Backtrace::capture`]. Set `RUST_LIB_BACKTRACE` (or
    /// `RUST_BACKTRACE` when it is unset) before the first backtrace capture; Rust caches the
    /// environment setting. Capture also requires platform support.
    pub fn backtrace(&self) -> &Backtrace {
        &self.backtrace
    }

    /// Reports an existing table at the requested create-table location.
    ///
    /// Kernel create-table has no catalog identifier, so `table_name` is the table location.
    pub fn table_already_exists(table_name: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaTableAlreadyExists,
            vec![DeltaErrorParameter::new("tableName", table_name)],
            source,
        )
    }

    /// Reports a nested field rejected by an operation requiring top-level columns.
    pub fn unsupported_nested_field_in_operation(
        operation: &str,
        field_name: &str,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaUnsupportedNestedFieldInOperation,
            vec![
                DeltaErrorParameter::new("operation", operation),
                DeltaErrorParameter::new("fieldName", field_name),
            ],
            source,
        )
    }

    /// Reports a schema type unsupported for a partition column.
    pub fn invalid_partition_column_type(
        name: &str,
        data_type: &DataType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaInvalidPartitionColumnType,
            vec![
                DeltaErrorParameter::new("name", name),
                DeltaErrorParameter::new("dataType", data_type),
            ],
            source,
        )
    }

    /// Reports a table-feature property whose status is not supported.
    pub fn unsupported_feature_status(
        feature: &str,
        status: &str,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaUnsupportedFeatureStatus,
            vec![
                DeltaErrorParameter::new("feature", feature),
                DeltaErrorParameter::new("status", status),
            ],
            source,
        )
    }

    /// Reports a null-equivalent value supplied for a NOT NULL column.
    ///
    /// For partition values, a null scalar, an empty string, and empty binary are all
    /// null-equivalent because they serialize to null.
    pub fn not_null_constraint_violated(column_name: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaNotNullConstraintViolated,
            vec![DeltaErrorParameter::new("columnName", column_name)],
            source,
        )
    }

    /// Reports a data write attempted against an existing table with no columns.
    pub fn cannot_write_table_without_columns(source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaCannotWriteEmptySchemaTableNoColumns,
            vec![],
            source,
        )
    }

    /// Reports domain metadata additions or removals on a table without domainMetadata support.
    pub fn domain_metadata_not_supported(
        domain_names: impl IntoIterator<Item = impl AsRef<str>>,
        source: Option<BoxedError>,
    ) -> Self {
        let domain_names = domain_names
            .into_iter()
            .map(|name| name.as_ref().to_owned())
            .collect::<Vec<_>>()
            .join(", ");
        Self::new(
            DeltaErrorCondition::DeltaDomainMetadataNotSupported,
            vec![DeltaErrorParameter::new("domainNames", domain_names)],
            source,
        )
    }

    /// Reports two domain metadata actions with the same domain in one transaction.
    pub fn duplicate_domain_metadata(domain: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDuplicateDomainMetadataInternalError,
            vec![DeltaErrorParameter::new("domainName", domain)],
            source,
        )
    }

    /// Reports a repeated logical column path in a clustering definition.
    pub fn duplicate_clustering_column(column: &ColumnName, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDuplicateColumnsFoundClusterBy,
            vec![DeltaErrorParameter::new("duplicateCols", column)],
            source,
        )
    }

    /// Reports the first clustering column whose type does not support data skipping.
    pub fn clustering_column_data_type_not_supported(
        column: &ColumnName,
        data_type: &DataType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaClusteringColumnsDatatypeNotSupported,
            vec![DeltaErrorParameter::new(
                "columnsWithDataTypes",
                format!("{column} : {data_type}"),
            )],
            source,
        )
    }

    /// Reports the first datatype rejected by an Iceberg compatibility version.
    pub fn iceberg_compat_unsupported_data_type(
        version: u8,
        data_type: &DataType,
        schema: &StructType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaIcebergCompatViolationUnsupportedDataType,
            vec![
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("dataType", data_type),
                DeltaErrorParameter::new("schema", schema),
            ],
            source,
        )
    }

    /// Reports a parsed historical type change incompatible with Iceberg writes.
    pub fn iceberg_compat_unsupported_type_widening(
        version: u8,
        field_path: &str,
        previous_type: &DataType,
        new_type: &DataType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaIcebergCompatViolationUnsupportedTypeWidening,
            vec![
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("fieldPath", field_path),
                DeltaErrorParameter::new("prevType", previous_type),
                DeltaErrorParameter::new("newType", new_type),
            ],
            source,
        )
    }

    /// Reports an Iceberg compatibility version enabled alongside another version.
    pub fn iceberg_compat_versions_mutually_exclusive(
        version: u8,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaIcebergCompatViolationVersionMutualExclusive,
            vec![DeltaErrorParameter::new("version", version)],
            source,
        )
    }

    /// Reports deletion vectors enabled with an Iceberg compatibility version that forbids them.
    pub fn iceberg_compat_deletion_vectors_should_be_disabled(
        version: u8,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaIcebergCompatViolationDeletionVectorsShouldBeDisabled,
            vec![DeltaErrorParameter::new("version", version)],
            source,
        )
    }

    /// Reports an explicit table property incompatible with an Iceberg compatibility version.
    pub fn iceberg_compat_wrong_required_table_property(
        version: u8,
        key: &str,
        required_value: &str,
        actual_value: &str,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaIcebergCompatViolationWrongRequiredTableProperty,
            vec![
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("key", key),
                DeltaErrorParameter::new("requiredValue", required_value),
                DeltaErrorParameter::new("actualValue", actual_value),
            ],
            source,
        )
    }

    /// Reports an added column whose logical name duplicates an existing sibling.
    pub fn duplicate_added_column(column: &ColumnName, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDuplicateColumnsFoundAddingColumns,
            vec![DeltaErrorParameter::new("duplicateCols", column)],
            source,
        )
    }

    /// Reports an attempt to add a NOT NULL column to an existing table schema.
    pub fn cannot_add_non_nullable_column(column: &ColumnName, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaCannotChangeDataTypeAddNonNullableColumn,
            vec![DeltaErrorParameter::new("columnName", column)],
            source,
        )
    }

    /// Reports missing max-column-ID metadata required for column-mapped schema evolution.
    pub fn column_mapping_max_column_id_not_set(source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaColumnMappingMaxColumnIdNotSet,
            vec![DeltaErrorParameter::new(
                "prop",
                COLUMN_MAPPING_MAX_COLUMN_ID,
            )],
            source,
        )
    }

    /// Reports a scan of a table whose schema has no columns.
    pub fn read_table_without_columns(
        table_name: impl ToString,
        source: Option<BoxedError>,
    ) -> Self {
        // TODO(https://github.com/delta-io/delta/issues/8177): Update the message in delta-io/delta
        // to "Add at least one column to the table before reading it."
        Self::new(
            DeltaErrorCondition::DeltaReadTableWithoutColumns,
            vec![DeltaErrorParameter::new("tableName", table_name)],
            source,
        )
    }

    /// Reports an active file's partition value that cannot be read as the expected type.
    pub fn failed_cast_partition_value(
        value: &str,
        data_type: &DataType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaFailedCastPartitionValue,
            vec![
                DeltaErrorParameter::new("value", value),
                DeltaErrorParameter::new("dataType", data_type),
            ],
            source,
        )
    }

    /// Reports a replay commit that disables row tracking after a known enabled state.
    pub fn row_tracking_disabled_in_range(version: Version, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaChangelogRowTrackingDisabledInRange,
            vec![DeltaErrorParameter::new("version", version)],
            source,
        )
    }

    /// Reports the replay commit incompatible with the change feed's end-version read schema.
    pub fn change_data_feed_incompatible_schema_change(
        start: Version,
        end: Version,
        read_schema: &StructType,
        read_version: Version,
        incompatible_version: Version,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaChangeDataFeedIncompatibleSchemaChange,
            vec![
                DeltaErrorParameter::new("start", start),
                DeltaErrorParameter::new("end", end),
                DeltaErrorParameter::new("readSchema", read_schema),
                DeltaErrorParameter::new("readVersion", read_version),
                DeltaErrorParameter::new("incompatibleVersion", incompatible_version),
            ],
            source,
        )
    }

    /// Reports a deletion vector whose stored CRC differs from its computed checksum.
    pub fn deletion_vector_checksum_mismatch(source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDeletionVectorChecksumMismatch,
            vec![],
            source,
        )
    }

    /// Reports a stored deletion-vector size that differs from its descriptor.
    pub fn deletion_vector_size_mismatch(source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDeletionVectorSizeMismatch,
            vec![],
            source,
        )
    }

    /// Reports a requested logical column absent from the table schema.
    pub fn column_not_found_in_schema(
        column: &str,
        schema: &StructType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaColumnNotFoundInSchema,
            vec![
                DeltaErrorParameter::new("columnName", column),
                DeltaErrorParameter::new("tableSchema", schema),
            ],
            source,
        )
    }

    /// Reports the non-struct prefix that prevents resolving a nested logical column.
    pub fn column_path_not_nested(
        prefix: &str,
        data_type: &DataType,
        column: &str,
        schema: &StructType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaColumnPathNotNested,
            vec![
                DeltaErrorParameter::new("columnPath", prefix),
                DeltaErrorParameter::new("other", data_type),
                DeltaErrorParameter::new("column", column),
                DeltaErrorParameter::new("schema", schema),
            ],
            source,
        )
    }

    /// Extracts the first underlying [`KernelError`] through Delta errors and diagnostic contexts.
    ///
    /// Success preserves the Kernel error's payload and backtrace, discarding the outer Delta
    /// errors and diagnostic contexts. If the chain ends or reaches any other error type, returns
    /// this Delta error unchanged, even if that type exposes a Kernel error through
    /// [`StdError::source`]. Such sources can only be borrowed, so they cannot be extracted.
    ///
    /// ```
    /// use delta_kernel::{DeltaError, KernelError};
    ///
    /// let error = DeltaError::path_does_not_exist("table", Some(Box::new(KernelError::EmptyLog)));
    /// assert!(matches!(error.try_into_kernel_error(), Ok(KernelError::EmptyLog)));
    ///
    /// let error = DeltaError::path_does_not_exist("table", None);
    /// let original = error.try_into_kernel_error().unwrap_err();
    /// assert_eq!(original.parameters()[0].value(), "table");
    /// ```
    pub fn try_into_kernel_error(mut self) -> KernelResult<KernelError, Self> {
        match take_kernel_error(&mut self.source) {
            Some(error) => Ok(error),
            None => Err(self),
        }
    }

    /// Reports explicitly reversed bounds for a change-data-feed request.
    pub fn invalid_cdc_range(start: Version, end: Version, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaInvalidCdcRange,
            vec![
                DeltaErrorParameter::new("start", start),
                DeltaErrorParameter::new("end", end),
            ],
            source,
        )
    }

    /// Creates a `DELTA_PATH_DOES_NOT_EXIST` error for a table root that does not exist or has no
    /// Delta log.
    ///
    /// `path` is the table root as the caller supplied it. An optional `source` preserves the error
    /// that detected the missing table for downcasting through [`StdError::source`].
    ///
    /// ```
    /// use delta_kernel::{DeltaError, DeltaErrorCondition};
    /// use std::error::Error as _;
    /// use std::io;
    ///
    /// let source = io::Error::from(io::ErrorKind::NotFound);
    /// let error = DeltaError::path_does_not_exist("/path/to/table", Some(Box::new(source)));
    /// assert_eq!(error.condition(), DeltaErrorCondition::DeltaPathDoesNotExist);
    /// assert_eq!(error.parameters()[0].value(), "/path/to/table");
    /// let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
    /// assert_eq!(source.kind(), io::ErrorKind::NotFound);
    /// ```
    pub fn path_does_not_exist(path: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaPathDoesNotExist,
            vec![DeltaErrorParameter::new("path", path)],
            source,
        )
    }

    /// Reports the observed `versions` and required bounds while loading `version_to_load`.
    /// Bounds describe the commit interval being validated, not the table's retained history.
    pub fn versions_not_contiguous(
        versions: impl IntoIterator<Item = Version>,
        start_version: Version,
        end_version: Version,
        version_to_load: Version,
        source: Option<BoxedError>,
    ) -> Self {
        let versions = versions
            .into_iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join(",");
        Self::new(
            DeltaErrorCondition::DeltaVersionsNotContiguous,
            vec![
                DeltaErrorParameter::new("versionList", versions),
                DeltaErrorParameter::new("startVersion", start_version),
                DeltaErrorParameter::new("endVersion", end_version),
                DeltaErrorParameter::new("versionToLoad", version_to_load),
            ],
            source,
        )
    }

    /// Reports a missing file encountered while replaying `version` after `checkpoint_version`.
    /// `log_path` identifies the log directory. The original read failure remains as the source.
    pub fn log_file_not_found(
        version: Version,
        checkpoint_version: Version,
        log_path: impl ToString,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaLogFileNotFound,
            vec![
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("checkpointVersion", checkpoint_version),
                DeltaErrorParameter::new("logPath", log_path),
            ],
            source,
        )
    }

    /// Reports missing history at `path` needed to reconstruct the last observed commit `version`.
    ///
    /// `path` identifies the first missing commit. Retention values describe the table's configured
    /// policies when known. Pass `None` when metadata is unavailable to report `unknown`.
    pub fn truncated_transaction_log(
        path: impl ToString,
        version: Version,
        log_retention: Option<&str>,
        checkpoint_retention: Option<&str>,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaTruncatedTransactionLog,
            vec![
                DeltaErrorParameter::new("path", path),
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("logRetentionKey", LOG_RETENTION_DURATION),
                DeltaErrorParameter::new("logRetention", log_retention.unwrap_or("unknown")),
                DeltaErrorParameter::new(
                    "checkpointRetentionKey",
                    "delta.checkpointRetentionDuration",
                ),
                DeltaErrorParameter::new(
                    "checkpointRetention",
                    checkpoint_retention.unwrap_or("unknown"),
                ),
            ],
            source,
        )
    }

    /// Reports an invalid signed version from a catalog response, retaining its validation cause.
    pub fn invalid_version(version: i64, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaVersionInvalid,
            vec![DeltaErrorParameter::new("version", version)],
            source,
        )
    }

    /// Reports a duplicate name in partition declarations or supplied partition keys.
    pub fn duplicate_partition_column(name: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDuplicateColumnsFoundPartitionColumns,
            vec![DeltaErrorParameter::new("duplicateCols", name)],
            source,
        )
    }

    /// Reports a declared partition `column` absent from the logical `schema`.
    pub fn partition_column_not_found(
        column: &str,
        schema: &StructType,
        source: Option<BoxedError>,
    ) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaPartitionColumnNotFound,
            vec![
                DeltaErrorParameter::new("columnName", column),
                DeltaErrorParameter::new("schemaMap", schema),
            ],
            source,
        )
    }

    /// Reports the explicitly stored column-mapping `mode` incompatible with adaptive metadata.
    /// Accepts a [`crate::table_features::ColumnMappingMode`] or an unrecognized stored value.
    /// `source` retains the protocol validation failure for diagnostics.
    pub fn adaptive_metadata_mapping_mode(mode: impl ToString, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaAdaptiveMetadataRequiresColumnMappingIdMode,
            vec![
                DeltaErrorParameter::new("feature", "adaptiveMetadata-preview"),
                DeltaErrorParameter::new("prop", "delta.columnMapping.mode"),
                DeltaErrorParameter::new("mode", mode),
            ],
            source,
        )
    }

    /// Reports a duplicate logical field `name` in the persisted table schema.
    /// `source` retains the schema decoder's original failure and location.
    pub fn duplicate_schema_field(name: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaDuplicateColumnsFoundExistingSchema,
            vec![DeltaErrorParameter::new("duplicateCols", name)],
            source,
        )
    }

    /// Reports an unsupported persisted type token `name`, retaining the legacy schema `source`.
    pub fn unsupported_schema_type(name: &str, source: Option<BoxedError>) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaParsingUnsupportedDataType,
            vec![DeltaErrorParameter::new("dataType", name)],
            source,
        )
    }

    /// Reports reconstructed transaction-log state that fails integrity checks.
    ///
    /// `mismatch` supplies preformatted diagnostic details, inserted verbatim into the message.
    /// Pass an empty string when details are unavailable.
    pub fn log_failed_integrity(version: Version, mismatch: &str) -> Self {
        Self::new(
            DeltaErrorCondition::DeltaTxnLogFailedIntegrity,
            vec![
                DeltaErrorParameter::new("version", version),
                DeltaErrorParameter::new("mismatchStringOpt", mismatch),
            ],
            None,
        )
    }

    /// Adds diagnostic context ahead of the original source without changing catalog metadata.
    pub(crate) fn with_context(mut self, context: String) -> Self {
        self.source = Some(Box::new(DeltaErrorContext {
            context,
            source: self.source.take(),
        }));
        self
    }

    /// Creates an error with an optional diagnostic cause and captures its backtrace.
    ///
    /// `parameters` must contain exactly [`DeltaErrorCondition::parameter_names`], in that order.
    /// Condition-specific factories must maintain this invariant.
    fn new(
        condition: DeltaErrorCondition,
        parameters: Vec<DeltaErrorParameter>,
        source: Option<BoxedError>,
    ) -> Self {
        debug_assert!(
            parameters
                .iter()
                .map(DeltaErrorParameter::name)
                .eq(condition.parameter_names().iter().copied()),
            "{} requires parameters {:?}, got {:?}",
            condition.name(),
            condition.parameter_names(),
            parameters
                .iter()
                .map(DeltaErrorParameter::name)
                .collect::<Vec<_>>(),
        );
        Self {
            condition,
            parameters: parameters.into_boxed_slice(),
            source,
            backtrace: Backtrace::capture(),
        }
    }
}

/// Operation context retained in the diagnostic source chain, outside the catalog message.
#[derive(Debug, thiserror::Error)]
#[error("{context}")]
struct DeltaErrorContext {
    context: String,
    source: Option<BoxedError>,
}

/// Renders the catalog message, inserting parameter values verbatim.
///
/// Inserted values are not interpreted as further placeholders. The message excludes the cause
/// and backtrace and is diagnostic text, not a stable classification key.
impl fmt::Display for DeltaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        render_template(
            self.condition.message_template(),
            &self.parameters,
            formatter,
        )
    }
}

impl fmt::Debug for DeltaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeltaError")
            .field("message", &self.to_string())
            .field("condition", &self.condition)
            .field("parameters", &self.parameters)
            .field("source", &self.source)
            .field("backtrace", &self.backtrace)
            .finish()
    }
}

impl StdError for DeltaError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|source| source as _)
    }
}

impl DeltaErrorParameter {
    /// Returns the parameter's stable catalog name.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Returns the parameter's diagnostic string value without redaction.
    pub fn value(&self) -> &str {
        &self.value
    }

    fn new(name: &'static str, value: impl ToString) -> Self {
        Self {
            name,
            value: value.to_string(),
        }
    }
}

/// Walks Delta errors and Delta error contexts, removing the first owned Kernel error.
///
/// Traversal borrows each frame's source so the chain stays intact until extraction succeeds.
/// An empty source or an unsupported wrapper ends the search without changing the chain, allowing
/// the caller to return the original Delta error on failure.
fn take_kernel_error(mut source: &mut Option<BoxedError>) -> Option<KernelError> {
    loop {
        if let Some(error) = source.take_if(|error| error.is::<KernelError>()) {
            return error.downcast::<KernelError>().ok().map(|error| *error);
        }
        let error = source.as_mut()?;
        source = if error.is::<DeltaError>() {
            error
                .downcast_mut::<DeltaError>()
                .map(|error| &mut error.source)
        } else {
            error
                .downcast_mut::<DeltaErrorContext>()
                .map(|context| &mut context.source)
        }?;
    }
}

fn render_template(
    template: &str,
    parameters: &[DeltaErrorParameter],
    output: &mut impl fmt::Write,
) -> fmt::Result {
    let mut remaining = template;
    while let Some(start) = remaining.find('<') {
        output.write_str(&remaining[..start])?;
        remaining = &remaining[start + 1..];
        if let Some(end) = remaining.find('>') {
            let name = &remaining[..end];
            if let Some(parameter) = parameters.iter().find(|parameter| parameter.name == name) {
                output.write_str(&parameter.value)?;
                remaining = &remaining[end + 1..];
                continue;
            }
        }
        output.write_char('<')?;
    }
    output.write_str(remaining)
}

#[cfg(test)]
mod tests {
    use std::backtrace::{Backtrace, BacktraceStatus};
    use std::error::Error as StdError;
    use std::{fmt, io};

    use rstest::rstest;

    use super::{DeltaError, DeltaErrorParameter, render_template};
    use crate::expressions::column_name;
    use crate::schema::{DataType, StructType};
    use crate::table_features::ColumnMappingMode;
    use crate::{BoxedError, DeltaErrorCondition, Error, KernelError, Result};

    #[derive(Debug, thiserror::Error)]
    #[error("opaque context")]
    struct OpaqueContext(#[source] BoxedError);

    #[rstest]
    fn extracts_kernel_error_through_delta_errors_and_contexts(
        #[values(0, 1, 8)] depth: usize,
        #[values(false, true)] backtraced: bool,
    ) {
        // GIVEN: a Kernel error with a known payload allocation and optional backtrace, wrapped
        // in a Delta error and additional layers of nested Delta errors and diagnostic contexts.
        let payload = String::from("retained payload");
        let original_payload = payload.as_ptr();
        let kernel = KernelError::Generic(payload);
        let backtrace = Box::new(Backtrace::force_capture());
        let original_backtrace = std::ptr::from_ref(backtrace.as_ref());
        let kernel = if backtraced {
            KernelError::Backtraced {
                source: Box::new(kernel),
                backtrace,
            }
        } else {
            kernel
        };
        let mut delta = DeltaError::path_does_not_exist("table", Some(Box::new(kernel)));
        for _ in 0..depth {
            delta = DeltaError::invalid_version(-1, Some(Box::new(delta)))
                .with_context("operation".into());
        }

        // WHEN: the outer Delta error is consumed to recover its retained Kernel error.
        let kernel = delta.try_into_kernel_error().unwrap();

        // THEN: the payload and optional backtrace retain their original allocations, and an
        // error without a backtrace does not acquire a backtrace wrapper during extraction.
        let KernelError::Generic(payload) = kernel.without_backtrace() else {
            panic!("expected retained payload");
        };
        assert_eq!(payload, "retained payload");
        assert_eq!(payload.as_ptr(), original_payload);
        if backtraced {
            let KernelError::Backtraced { backtrace, .. } = kernel else {
                panic!("expected retained backtrace");
            };
            assert!(std::ptr::eq(backtrace.as_ref(), original_backtrace));
        } else {
            assert!(matches!(kernel, KernelError::Generic(_)));
        }
    }

    #[rstest]
    #[case::no_source(None)]
    #[case::foreign_source(Some(Box::new(io::Error::other("foreign cause")) as BoxedError))]
    #[case::opaque_kernel(
        Some(Box::new(OpaqueContext(Box::new(KernelError::EmptyLog))) as BoxedError),
    )]
    #[case::empty_nested_delta(Some(Box::new(DeltaError::invalid_version(-1, None)) as BoxedError))]
    fn failed_extraction_preserves_original_error(
        #[case] source: Option<BoxedError>,
        #[values(0, 1, 8)] depth: usize,
    ) {
        // GIVEN: a Delta error whose source chain ends or reaches an unsupported wrapper,
        // optionally behind diagnostic contexts. An opaque wrapper may hide a Kernel error.
        let mut delta = DeltaError::path_does_not_exist("table", source);
        for _ in 0..depth {
            delta = delta.with_context("operation".into());
        }
        let debug = format!("{delta:?}");
        let source_address = delta.source().map(std::ptr::from_ref);

        // WHEN: extraction cannot reach an owned Kernel error through supported frames.
        let original = delta.try_into_kernel_error().unwrap_err();

        // THEN: the returned Delta error retains its diagnostic fields and source allocation.
        assert_eq!(format!("{original:?}"), debug);
        match (source_address, original.source()) {
            (Some(address), Some(source)) => assert!(std::ptr::eq(source, address)),
            (None, None) => {}
            _ => panic!("source changed"),
        }
    }

    struct LimitedWriter {
        remaining_bytes: usize,
    }

    impl fmt::Write for LimitedWriter {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.remaining_bytes = self
                .remaining_bytes
                .checked_sub(text.len())
                .ok_or(fmt::Error)?;
            Ok(())
        }
    }

    #[rstest]
    #[case::range(|s| DeltaError::invalid_cdc_range(2, 1, s))]
    #[case::size(DeltaError::deletion_vector_size_mismatch)]
    #[case::checksum(DeltaError::deletion_vector_checksum_mismatch)]
    #[case::cdf_schema(|s| DeltaError::change_data_feed_incompatible_schema_change(
        1, 3, &StructType::try_new([]).unwrap(), 3, 2, s))]
    #[case::row_tracking(|s| DeltaError::row_tracking_disabled_in_range(2, s))]
    #[case::partition(|s| DeltaError::failed_cast_partition_value("bad", &DataType::LONG, s))]
    #[case::missing_column(
        |s| DeltaError::column_not_found_in_schema(
            "missing",
            &StructType::try_new([]).unwrap(),
            s,
        ),
    )]
    #[case::non_struct(
        |s| DeltaError::column_path_not_nested(
            "a",
            &DataType::LONG,
            "a.b",
            &StructType::try_new([]).unwrap(),
            s,
        ),
    )]
    fn scan_constructors_preserve_optional_sources(
        #[case] make_error: fn(Option<BoxedError>) -> DeltaError,
        #[values(0, 1, 2)] source_kind: u8,
    ) {
        // GIVEN: a scan condition and an absent, backtraced Kernel, or foreign error source.
        let expected = make_error(None);
        let source: Option<BoxedError> = match source_kind {
            0 => None,
            1 => Some(Box::new(KernelError::Backtraced {
                source: Box::new(KernelError::generic("original scan cause")),
                backtrace: Box::new(std::backtrace::Backtrace::capture()),
            })),
            _ => Some(Box::new(std::io::Error::other("original foreign cause"))),
        };
        // WHEN: the condition constructor receives the selected source.
        let error = make_error(source);
        // THEN: public metadata stays identical and the source retains its concrete type and
        // wrappers.
        assert_eq!(error.condition(), expected.condition());
        assert_eq!(error.parameters(), expected.parameters());
        assert_eq!(error.message(), expected.message());
        if source_kind == 1 {
            let source = error
                .source()
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap();
            assert!(matches!(source, KernelError::Backtraced { .. }));
            assert_eq!(
                source.without_backtrace().to_string(),
                "Generic delta kernel error: original scan cause"
            );
        } else if source_kind == 2 {
            let source = error
                .source()
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .unwrap();
            assert_eq!(source.to_string(), "original foreign cause");
        } else {
            assert!(error.source().is_none());
        }
    }

    #[rstest]
    #[case::duplicate_domain(
        |source| DeltaError::duplicate_domain_metadata("app.config", source),
        "DELTA_DUPLICATE_DOMAIN_METADATA_INTERNAL_ERROR",
        "42601",
        &[("domainName", "app.config")],
        concat!(
            "Internal error: two DomainMetadata actions within the same ",
            "transaction have the same domain app.config",
        ),
    )]
    #[case::duplicate_clustering(
        |source| DeltaError::duplicate_clustering_column(&column_name!("user.id"), source),
        "DELTA_DUPLICATE_COLUMNS_FOUND.CLUSTER_BY",
        "42711",
        &[("duplicateCols", "user.id")],
        "Found duplicate column(s): user.id. The duplicate was found in CLUSTER BY.",
    )]
    #[case::clustering_type(
        |source| DeltaError::clustering_column_data_type_not_supported(
            &column_name!("user.active"),
            &DataType::BOOLEAN,
            source,
        ),
        "DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED",
        "0A000",
        &[("columnsWithDataTypes", "user.active : boolean")],
        concat!(
            "CLUSTER BY is not supported because the following column(s): ",
            "user.active : boolean don't support data skipping.",
        ),
    )]
    #[case::iceberg_type(
        |source| DeltaError::iceberg_compat_unsupported_data_type(
            2,
            &DataType::BOOLEAN,
            &StructType::try_new([]).unwrap(),
            source,
        ),
        "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE",
        "KD00E",
        &[("version", "2"), ("dataType", "boolean"), ("schema", "struct:\n")],
        concat!(
            "The validation of IcebergCompatV2 has failed. IcebergCompatV2 does ",
            "not support the data type boolean in your schema. Your schema:\n",
            "struct:\n",
        ),
    )]
    #[case::iceberg_widening(
        |source| DeltaError::iceberg_compat_unsupported_type_widening(
            3,
            "user.id",
            &DataType::LONG,
            &DataType::DOUBLE,
            source,
        ),
        "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_TYPE_WIDENING",
        "KD00E",
        &[("version", "3"), ("fieldPath", "user.id"), ("prevType", "long"), ("newType", "double")],
        concat!(
            "The validation of IcebergCompatV3 has failed. IcebergCompatV3 is ",
            "incompatible with a type change applied to this table:\nField user.id",
            " was changed from long to double.",
        ),
    )]
    #[case::iceberg_versions(
        |source| DeltaError::iceberg_compat_versions_mutually_exclusive(2, source),
        "DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE",
        "KD00E",
        &[("version", "2")],
        concat!(
            "The validation of IcebergCompatV2 has failed. Only one IcebergCompat",
            " version can be enabled, please explicitly disable all other ",
            "IcebergCompat versions that are not needed.",
        ),
    )]
    #[case::iceberg_deletion_vectors(
        |source| DeltaError::iceberg_compat_deletion_vectors_should_be_disabled(2, source),
        "DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_SHOULD_BE_DISABLED",
        "KD00E",
        &[("version", "2")],
        concat!(
            "The validation of IcebergCompatV2 has failed. IcebergCompatV2 requires Deletion ",
            "Vectors to be disabled on the table first. Then run REORG PURGE command to purge ",
            "the Deletion Vectors on the table.",
        ),
    )]
    #[case::iceberg_property(
        |source| DeltaError::iceberg_compat_wrong_required_table_property(
            3,
            "delta.enableRowTracking",
            "true",
            "false",
            source,
        ),
        "DELTA_ICEBERG_COMPAT_VIOLATION.WRONG_REQUIRED_TABLE_PROPERTY",
        "KD00E",
        &[
            ("version", "3"),
            ("key", "delta.enableRowTracking"),
            ("requiredValue", "true"),
            ("actualValue", "false"),
        ],
        concat!(
            "The validation of IcebergCompatV3 has failed. IcebergCompatV3 ",
            "requires table property 'delta.enableRowTracking' to be set to ",
            "'true'. Current value: 'false'.",
        ),
    )]
    #[case::duplicate_added(
        |source| DeltaError::duplicate_added_column(&column_name!("address.city"), source),
        "DELTA_DUPLICATE_COLUMNS_FOUND.ADDING_COLUMNS",
        "42711",
        &[("duplicateCols", "address.city")],
        "Found duplicate column(s): address.city. The duplicate was found while adding columns.",
    )]
    #[case::non_nullable_added(
        |source| DeltaError::cannot_add_non_nullable_column(&column_name!("address.city"), source),
        "DELTA_CANNOT_CHANGE_DATA_TYPE.ADD_NON_NULLABLE_COLUMN",
        "429BQ",
        &[("columnName", "address.city")],
        concat!(
            "Cannot change the table schema. Adding non-nullable column ",
            "address.city is not supported.",
        ),
    )]
    #[case::missing_max_column_id(
        |source| DeltaError::column_mapping_max_column_id_not_set(source),
        "DELTA_COLUMN_MAPPING_MAX_COLUMN_ID_NOT_SET",
        "42703",
        &[("prop", "delta.columnMapping.maxColumnId")],
        concat!(
            "The max column id property (delta.columnMapping.maxColumnId) is not ",
            "set on a column mapping enabled table.",
        ),
    )]
    fn transaction_constructors_report_catalog_metadata(
        #[case] make_error: fn(Option<BoxedError>) -> DeltaError,
        #[case] name: &str,
        #[case] sql_state: &str,
        #[case] parameters: &[(&str, &str)],
        #[case] message: &str,
    ) {
        let error = make_error(None);
        assert_eq!(error.name(), name);
        assert_eq!(error.sql_state(), Some(sql_state));
        assert_eq!(
            error
                .parameters()
                .iter()
                .map(|p| (p.name(), p.value()))
                .collect::<Vec<_>>(),
            parameters
        );
        assert_eq!(error.message(), message);
    }

    #[rstest]
    #[case::missing_path(|source| DeltaError::path_does_not_exist("table", source))]
    #[case::version_gap(|source| DeltaError::versions_not_contiguous([0, 2], 0, 2, 2, source))]
    #[case::missing_log(|source| DeltaError::log_file_not_found(2, 0, "table/_delta_log", source))]
    #[case::truncated_log(|source| DeltaError::truncated_transaction_log(
        "table/_delta_log/00000000000000000001.json", 2, None, None, source
    ))]
    #[case::invalid_version(|source| DeltaError::invalid_version(-1, source))]
    #[case::duplicate_partition(|source| DeltaError::duplicate_partition_column("p", source))]
    #[case::domains(|source| DeltaError::domain_metadata_not_supported(
        ["app.first", "app.second"].map(String::from), source
    ))]
    #[case::missing_partition(|source| DeltaError::partition_column_not_found(
        "p", &StructType::try_new([]).unwrap(), source
    ))]
    #[case::adaptive_metadata(|source| DeltaError::adaptive_metadata_mapping_mode(
        ColumnMappingMode::Name, source
    ))]
    #[case::duplicate_schema_field(|source| DeltaError::duplicate_schema_field("a", source))]
    #[case::unsupported_type(|source| DeltaError::unsupported_schema_type("unknown", source))]
    #[case::duplicate_domain(|source| DeltaError::duplicate_domain_metadata("app.config", source))]
    #[case::duplicate_clustering(
        |source| DeltaError::duplicate_clustering_column(&column_name!("user.id"), source),
    )]
    #[case::clustering_type(
        |source| DeltaError::clustering_column_data_type_not_supported(
            &column_name!("user.active"),
            &DataType::BOOLEAN,
            source,
        ),
    )]
    #[case::iceberg_type(
        |source| DeltaError::iceberg_compat_unsupported_data_type(
            2,
            &DataType::BOOLEAN,
            &StructType::try_new([]).unwrap(),
            source,
        ),
    )]
    #[case::iceberg_widening(
        |source| DeltaError::iceberg_compat_unsupported_type_widening(
            3,
            "user.id",
            &DataType::LONG,
            &DataType::DOUBLE,
            source,
        ),
    )]
    #[case::iceberg_versions(
        |source| DeltaError::iceberg_compat_versions_mutually_exclusive(2, source),
    )]
    #[case::iceberg_deletion_vectors(
        |source| DeltaError::iceberg_compat_deletion_vectors_should_be_disabled(2, source),
    )]
    #[case::iceberg_property(
        |source| DeltaError::iceberg_compat_wrong_required_table_property(
            3,
            "delta.enableRowTracking",
            "true",
            "false",
            source,
        ),
    )]
    #[case::duplicate_added(
        |source| DeltaError::duplicate_added_column(&column_name!("address.city"), source),
    )]
    #[case::non_nullable_added(
        |source| DeltaError::cannot_add_non_nullable_column(&column_name!("address.city"), source),
    )]
    #[case::missing_max_column_id(
        |source| DeltaError::column_mapping_max_column_id_not_set(source),
    )]
    fn constructors_preserve_metadata_with_optional_sources(
        #[case] make_error: fn(Option<BoxedError>) -> DeltaError,
        #[values("none", "kernel", "io")] source_kind: &str,
    ) {
        let without_source = make_error(None);
        let source: Option<BoxedError> = match source_kind {
            "none" => None,
            "kernel" => Some(Box::new(KernelError::generic("original cause"))),
            "io" => Some(Box::new(io::Error::from(io::ErrorKind::NotFound))),
            _ => unreachable!(),
        };
        let error = make_error(source);
        assert_eq!(error.condition(), without_source.condition());
        assert_eq!(error.parameters(), without_source.parameters());
        assert_eq!(error.message(), without_source.message());
        match source_kind {
            "kernel" => assert!(matches!(
                error.source().unwrap().downcast_ref::<KernelError>(),
                Some(KernelError::Generic(message)) if message == "original cause"
            )),
            "io" => assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .kind(),
                io::ErrorKind::NotFound
            ),
            "none" => assert!(error.source().is_none()),
            _ => unreachable!(),
        }
    }

    #[rstest]
    fn integrity_error_reports_catalog_metadata(
        #[values(0, 42)] version: crate::Version,
        #[values("", "Number of files - Expected: 2 Computed: 1")] mismatch: &str,
    ) {
        let error = DeltaError::log_failed_integrity(version, mismatch);
        let expected_version = version.to_string();
        assert_eq!(error.name(), "DELTA_TXN_LOG_FAILED_INTEGRITY");
        assert_eq!(error.sql_state(), Some("XXKDS"));
        assert_eq!(
            error
                .parameters()
                .iter()
                .map(|parameter| (parameter.name(), parameter.value()))
                .collect::<Vec<_>>(),
            [
                ("version", expected_version.as_str()),
                ("mismatchStringOpt", mismatch)
            ],
        );
        assert_eq!(
            error.message(),
            format!(
                "The transaction log has failed integrity checks. Failed verification at version \
                 {version} of:\n{mismatch}"
            ),
        );
        assert!(error.source().is_none());
    }

    #[rstest]
    fn truncated_log_reports_known_or_unknown_retention(
        #[values(None, Some("interval 30 days"))] log_retention: Option<&str>,
        #[values(None, Some("interval 2 days"))] checkpoint_retention: Option<&str>,
    ) {
        let error = DeltaError::truncated_transaction_log(
            "table/_delta_log/00000000000000000005.json",
            7,
            log_retention,
            checkpoint_retention,
            None,
        );
        let log_retention = log_retention.unwrap_or("unknown");
        let checkpoint_retention = checkpoint_retention.unwrap_or("unknown");
        assert_eq!(
            error.message(),
            format!(
                "table/_delta_log/00000000000000000005.json: Unable to reconstruct state at \
                 version 7 as the transaction log has been truncated due to manual deletion or \
                 the log retention policy (delta.logRetentionDuration={log_retention}) and \
                 checkpoint retention policy \
                 (delta.checkpointRetentionDuration={checkpoint_retention})"
            )
        );
    }

    #[rstest]
    #[case::zero(0, "0")]
    #[case::positive(42, "42")]
    #[case::negative(-42, "-42")]
    fn parameter_stringifies_diagnostic_value(#[case] value: i64, #[case] expected: &str) {
        let parameter = DeltaErrorParameter::new("version", value);
        assert_eq!(parameter.name(), "version");
        assert_eq!(parameter.value(), expected);
    }

    #[test]
    fn display_and_accessors_expose_condition_metadata_and_substituted_message() {
        let delta = version_gap_error("0, 2", None);
        assert_eq!(
            delta.condition(),
            DeltaErrorCondition::DeltaVersionsNotContiguous
        );
        assert_eq!(delta.name(), "DELTA_VERSIONS_NOT_CONTIGUOUS");
        assert_eq!(delta.sql_state(), Some("KD00C"));
        let parameters: Vec<_> = delta
            .parameters()
            .iter()
            .map(|parameter| (parameter.name(), parameter.value()))
            .collect();
        assert_eq!(
            parameters,
            [
                ("versionList", "0, 2"),
                ("startVersion", "0"),
                ("endVersion", "2"),
                ("versionToLoad", "2"),
            ]
        );
        assert_eq!(
            delta.to_string(),
            "Versions (0, 2) are not contiguous. \n\
            A gap in the delta log between versions 0 and 2 was detected while trying to load \
            version 2."
        );
        assert_eq!(delta.message(), delta.to_string());
        assert!(delta.source().is_none());
    }

    #[rstest]
    #[case::compact(false)]
    #[case::pretty(true)]
    fn debug_quotes_and_escapes_message_in_delta_and_envelope(#[case] pretty: bool) {
        let delta = version_gap_error("\"0\",\n2", None);
        let expected = format!("message: {:?}", delta.message());
        let debug = if pretty {
            format!("{delta:#?}")
        } else {
            format!("{delta:?}")
        };
        assert!(debug.contains(&expected), "{debug}");
        let error = Error::from(delta);
        let debug = if pretty {
            format!("{error:#?}")
        } else {
            format!("{error:?}")
        };
        assert!(debug.contains(&expected), "{debug}");
    }

    #[test]
    fn envelope_preserves_original_cause_without_exposing_it_in_display() {
        let source = Box::new(io::Error::other("private cause"));
        let original_source = std::ptr::from_ref(source.as_ref());
        let delta = version_gap_error("0, 2", Some(source));
        let error = Error::from(delta);
        let Error::Delta(delta) = &error else {
            panic!("expected a Delta error");
        };
        assert_eq!(error.to_string(), delta.message());
        assert!(!error.to_string().contains("private cause"));
        assert!(format!("{error:?}").contains("private cause"));
        assert!(std::ptr::eq(
            error.source().unwrap(),
            delta.source().unwrap()
        ));
        assert!(std::ptr::eq(
            error.source().unwrap().downcast_ref::<io::Error>().unwrap(),
            original_source,
        ));
    }

    #[test]
    fn delta_error_propagates_through_result() {
        let propagate = |delta: DeltaError| -> Result<()> {
            Err(delta)?;
            Ok(())
        };
        let error = propagate(version_gap_error("0, 2", None)).unwrap_err();
        let Error::Delta(delta) = error else {
            panic!("expected a Delta error");
        };
        assert_eq!(
            delta.condition(),
            DeltaErrorCondition::DeltaVersionsNotContiguous
        );
        assert_eq!(delta.parameters()[0].value(), "0, 2");
    }

    #[test]
    fn constructor_captures_backtrace_and_envelope_preserves_it() {
        let ambient = Backtrace::capture().status();
        if ambient != BacktraceStatus::Captured {
            eprintln!("skipping: backtrace capture is {ambient:?}; set RUST_BACKTRACE=1 to run");
            return;
        }

        let delta = version_gap_error("0, 2", None);
        assert_eq!(delta.backtrace().status(), BacktraceStatus::Captured);
        let backtrace = delta.backtrace().to_string();

        let error: Error = delta.into();
        let Error::Delta(delta) = error else {
            panic!("expected a Delta error");
        };
        assert_eq!(delta.backtrace().to_string(), backtrace);
        assert!(format!("{delta:?}").contains(&format!("{:?}", delta.backtrace())));
    }

    #[rstest]
    #[case::empty_value("<first>", "", "")]
    #[case::adjacent_parameters("<first><second>", "value", "valuesecond")]
    #[case::placeholder_in_value(
        "<first> <second> <first>",
        "<second>",
        "<second> second <second>"
    )]
    #[case::unicode("π<first>東京", "Δé\n文字", "πΔé\n文字東京")]
    #[case::literal_angle_brackets(
        "a<> < first > <unknown> <<first>> <first",
        "value",
        "a<> < first > <unknown> <value> <first"
    )]
    #[case::literal_comparison("a < b > c <first>", "value", "a < b > c value")]
    fn rendering_preserves_literal_text(
        #[case] template: &str,
        #[case] first_value: &str,
        #[case] expected: &str,
    ) {
        let parameters = [
            DeltaErrorParameter::new("first", first_value),
            DeltaErrorParameter::new("second", "second"),
        ];
        let mut message = String::new();
        render_template(template, &parameters, &mut message).unwrap();
        assert_eq!(message, expected);
    }

    #[rstest]
    #[case::literal_prefix("prefix<first>", 5)]
    #[case::parameter_value("<first>", 0)]
    #[case::literal_delimiter("<", 0)]
    #[case::literal_suffix("<first>suffix", 5)]
    fn rendering_propagates_output_errors(#[case] template: &str, #[case] remaining_bytes: usize) {
        let parameters = [DeltaErrorParameter::new("first", "value")];
        let mut output = LimitedWriter { remaining_bytes };
        assert_eq!(
            render_template(template, &parameters, &mut output),
            Err(fmt::Error)
        );
    }

    fn version_gap_error(version_list: &str, source: Option<BoxedError>) -> DeltaError {
        DeltaError::new(
            DeltaErrorCondition::DeltaVersionsNotContiguous,
            vec![
                DeltaErrorParameter::new("versionList", version_list),
                DeltaErrorParameter::new("startVersion", 0),
                DeltaErrorParameter::new("endVersion", 2),
                DeltaErrorParameter::new("versionToLoad", 2),
            ],
            source,
        )
    }
}
