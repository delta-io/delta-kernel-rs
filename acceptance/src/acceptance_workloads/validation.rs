//! Result validation for acceptance workload test cases.
//!
//! Compares actual kernel results against expected outcomes from the spec. For read workloads,
//! expected data is loaded from Parquet files in `expected_data/` and compared order-independently.
//! For snapshot workloads, protocol and metadata are compared directly.

use std::error::Error as StdError;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use delta_kernel::arrow::array::{
    Array, ArrayRef, ListArray, MapArray, RecordBatch, StructArray, TimestampNanosecondArray,
    new_null_array,
};
use delta_kernel::arrow::compute::{cast, concat_batches};
use delta_kernel::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::{DeltaError, DeltaErrorCondition, KernelError, KernelResult};
use delta_kernel_workloads::models::{ExpectedError, ReadExpected, SnapshotExpected, TimeTravel};
use itertools::Itertools;
use serde_json::Value;
use tracing::debug;

use super::workload::{ReadResult, SnapshotResult};
use crate::data::assert_data_matches;

/// Compare rows after losslessly aligning the expected Parquet data to the result schema.
pub(crate) fn assert_aligned_data_matches(
    result: Vec<RecordBatch>,
    result_schema: &SchemaRef,
    expected: RecordBatch,
) -> KernelResult<()> {
    let expected = align_batch_to_schema(expected, result_schema.clone())?;
    assert_data_matches(result, result_schema, expected)
}

/// Makes the expected Parquet data match Kernel's schema before comparing rows.
///
/// For example, the expected file may omit a `VOID` column because it contains only nulls. This
/// function adds that column back as `[null, null, ...]`. The expected file may also store a Spark
/// timestamp as timezone-free nanoseconds, while Kernel returns microseconds in UTC. This function
/// converts that timestamp when no precision would be lost. It makes the same adjustments inside
/// structs, lists, and maps, but rejects all other schema differences.
fn align_batch_to_schema(batch: RecordBatch, schema: SchemaRef) -> KernelResult<RecordBatch> {
    let source_schema = batch.schema();
    require_matching_field_order(source_schema.fields(), schema.fields())?;
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            source_schema
                .index_of(field.name())
                .ok()
                .map(|index| align_array(batch.column(index), field.data_type()))
                .unwrap_or_else(|| missing_void_array(field, batch.num_rows()))
        })
        .try_collect()?;
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn align_array(array: &ArrayRef, data_type: &DataType) -> KernelResult<ArrayRef> {
    if array.data_type() == data_type {
        return Ok(array.clone());
    }
    if let (Some(source), DataType::Struct(fields)) =
        (array.as_any().downcast_ref::<StructArray>(), data_type)
    {
        require_matching_field_order(source.fields(), fields)?;
        let columns = fields
            .iter()
            .map(|field| {
                source
                    .column_by_name(field.name())
                    .map(|column| align_array(column, field.data_type()))
                    .unwrap_or_else(|| missing_void_array(field, source.len()))
            })
            .try_collect()?;
        return Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            columns,
            source.nulls().cloned(),
        )?));
    }
    if let (Some(source), DataType::List(field)) =
        (array.as_any().downcast_ref::<ListArray>(), data_type)
    {
        let DataType::List(source_field) = source.data_type() else {
            return Err(KernelError::internal_error(
                "ListArray has a non-list data type",
            ));
        };
        require_same_nullability("list element", source_field, field)?;
        let values = align_array(source.values(), field.data_type())?;
        return Ok(Arc::new(ListArray::try_new(
            field.clone(),
            source.offsets().clone(),
            values,
            source.nulls().cloned(),
        )?));
    }
    if let (Some(source), DataType::Map(field, ordered)) =
        (array.as_any().downcast_ref::<MapArray>(), data_type)
    {
        let DataType::Map(source_field, source_ordered) = source.data_type() else {
            return Err(KernelError::internal_error(
                "MapArray has a non-map data type",
            ));
        };
        require_map_compatibility(*source_ordered, *ordered, source_field, field)?;
        let entries = align_array(
            &(Arc::new(source.entries().clone()) as ArrayRef),
            field.data_type(),
        )?;
        let entries = entries
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| KernelError::generic("Aligned map entries are not a struct"))?
            .clone();
        return Ok(Arc::new(MapArray::try_new(
            field.clone(),
            source.offsets().clone(),
            entries,
            source.nulls().cloned(),
            *ordered,
        )?));
    }
    if let (
        DataType::Timestamp(delta_kernel::arrow::datatypes::TimeUnit::Nanosecond, None),
        DataType::Timestamp(delta_kernel::arrow::datatypes::TimeUnit::Microsecond, Some(timezone)),
    ) = (array.data_type(), data_type)
        && timezone.as_ref() == "UTC"
    {
        // The workload generator uses Spark TimestampType, whose precision is microseconds.
        // Arrow infers its expected Parquet output as nanoseconds without a timezone.
        let source = array
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| KernelError::internal_error("Timestamp array has an unexpected type"))?;
        if source.iter().flatten().any(|value| value % 1_000 != 0) {
            return Err(KernelError::generic(
                "Expected Spark timestamp has sub-microsecond precision",
            ));
        }
        return Ok(cast(array, data_type)?);
    }
    Err(KernelError::generic(format!(
        "Expected data type {:?} does not match result type {data_type:?}",
        array.data_type()
    )))
}

fn require_matching_field_order(source: &Fields, target: &Fields) -> KernelResult<()> {
    let source_names = source
        .iter()
        .map(|field| field.name().clone())
        .collect_vec();
    let target_names = target
        .iter()
        .filter(|field| field.data_type() != &DataType::Null || source.find(field.name()).is_some())
        .map(|field| field.name().clone())
        .collect_vec();
    if source_names != target_names {
        return Err(KernelError::generic(format!(
            "Expected field order {:?} does not match result field order {:?}",
            source_names, target_names
        )));
    }
    for target_field in target {
        if let Some((_, source_field)) = source.find(target_field.name())
            && source_field.is_nullable() != target_field.is_nullable()
        {
            return Err(KernelError::generic(format!(
                "Expected nullability for field '{}' does not match the result",
                target_field.name()
            )));
        }
    }
    Ok(())
}

fn missing_void_array(field: &Field, len: usize) -> KernelResult<ArrayRef> {
    if field.data_type() == &DataType::Null {
        Ok(new_null_array(field.data_type(), len))
    } else {
        Err(KernelError::generic(format!(
            "Expected data is missing non-void field '{}'",
            field.name()
        )))
    }
}

fn require_same_nullability(context: &str, source: &Field, target: &Field) -> KernelResult<()> {
    if source.is_nullable() != target.is_nullable() {
        return Err(KernelError::generic(format!(
            "Expected {context} nullability does not match the result"
        )));
    }
    Ok(())
}

fn require_map_compatibility(
    source_ordered: bool,
    target_ordered: bool,
    source_field: &Field,
    target_field: &Field,
) -> KernelResult<()> {
    if source_ordered != target_ordered {
        return Err(KernelError::generic(
            "Expected map ordering does not match the result",
        ));
    }
    require_same_nullability("map entry", source_field, target_field)
}

fn protocols_equal(
    actual: &delta_kernel::actions::Protocol,
    expected: &delta_kernel::actions::Protocol,
) -> KernelResult<bool, String> {
    fn normalized(protocol: &delta_kernel::actions::Protocol) -> KernelResult<Value, String> {
        let mut value = serde_json::to_value(protocol).map_err(|error| error.to_string())?;
        for name in ["readerFeatures", "writerFeatures"] {
            if let Some(features) = value.get_mut(name).and_then(Value::as_array_mut) {
                features.sort_by_key(Value::to_string);
            }
        }
        Ok(value)
    }

    Ok(normalized(actual)? == normalized(expected)?)
}

fn source_is_not_found(error: &(dyn StdError + 'static)) -> bool {
    if error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return true;
    }
    if error
        .downcast_ref::<delta_kernel::object_store::Error>()
        .is_some_and(|error| matches!(error, delta_kernel::object_store::Error::NotFound { .. }))
    {
        return true;
    }
    error.source().is_some_and(source_is_not_found)
}

fn is_file_not_found_error(error: &KernelError) -> bool {
    match error {
        KernelError::FileNotFound(_) => true,
        KernelError::ObjectStore(error) => source_is_not_found(error),
        KernelError::Arrow(delta_kernel::arrow::error::ArrowError::ExternalError(source)) => {
            source_is_not_found(source.as_ref())
        }
        KernelError::Parquet(delta_kernel::parquet::errors::ParquetError::External(source)) => {
            source_is_not_found(source.as_ref())
        }
        _ => false,
    }
}

fn expected_error_matches(expected: &ExpectedError, actual: &KernelError) -> bool {
    let actual = actual.without_backtrace();
    match (expected.error_code.as_str(), actual) {
        (
            "DELTA_STATE_RECOVER_ERROR",
            KernelError::MissingMetadata
            | KernelError::MissingProtocol
            | KernelError::MissingMetadataAndProtocol,
        ) => true,
        ("DELTA_STATE_RECOVER_ERROR", KernelError::InvalidCheckpoint(message)) => {
            message == "Had a _last_checkpoint hint but didn't find any checkpoints"
        }
        (
            "DELTA_TABLE_NOT_FOUND" | "DELTA_MISSING_TRANSACTION_LOG",
            KernelError::MissingVersion(_) | KernelError::FileNotFound(_),
        ) => true,
        (
            "DELTA_TRUNCATED_TRANSACTION_LOG",
            KernelError::EmptyLog | KernelError::MissingVersion(_) | KernelError::FileNotFound(_),
        ) => true,
        ("DELTA_LOG_FILE_NOT_FOUND", KernelError::FileNotFound(_)) => true,
        (
            "DELTA_LOG_FILE_NOT_FOUND" | "DELTA_TABLE_RESTORE_VERSION_INVALID",
            KernelError::Generic(message),
        ) => message == "Only non-negative snapshot versions are supported",
        (
            "DELTA_VERSIONS_NOT_CONTIGUOUS" | "DELTA_VERSIONS_NOT_CONTIGUOUS.GENERIC",
            KernelError::LogTailVersionsNotContiguous { .. }
            | KernelError::CommitVersionGap { .. }
            | KernelError::MissingVersion(_),
        ) => true,
        ("ColumnMappingUnsupportedException", KernelError::InvalidColumnMappingMode(_)) => true,
        ("COLUMN_ALREADY_EXISTS", KernelError::Schema(message)) => {
            message.starts_with("Duplicate field name (case-insensitive):")
        }
        ("COLUMN_ALREADY_EXISTS", KernelError::MalformedJson(error)) => error
            .to_string()
            .starts_with("Schema error: Duplicate field name (case-insensitive):"),
        ("UNRESOLVED_COLUMN", KernelError::Generic(message)) => {
            message.starts_with("Cannot determine types for: Identifier(")
        }
        ("FIELD_NOT_FOUND", KernelError::Generic(message)) => {
            message.starts_with("Cannot determine types for: CompoundIdentifier(")
        }
        ("DELTA_VERSION_NOT_FOUND", KernelError::MissingVersion(_) | KernelError::EmptyLog) => true,
        ("DELTA_INVALID_PROTOCOL_VERSION", KernelError::Unsupported(message)) => {
            message.starts_with("Unsupported minimum reader version ")
        }
        ("DELTA_INVALID_PROTOCOL_VERSION", KernelError::InvalidProtocol(message)) => {
            message.contains("min_reader_version")
        }
        ("DELTA_UNSUPPORTED_READER_VERSION", KernelError::InvalidProtocol(message)) => {
            message == "Writer features must be present when minimum writer version = 7"
        }
        ("DELTA_UNSUPPORTED_FEATURES_FOR_READ", KernelError::Unsupported(message)) => {
            message.contains(" is not supported")
        }
        (
            "DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH",
            KernelError::InvalidProtocol(message),
        ) => message.starts_with(
            "Reader features must contain only ReaderWriter features that are also listed in writer features",
        ),
        ("DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH", KernelError::Unsupported(message)) => {
            message.contains(" requires ")
        }
        (
            "DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION"
            | "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
            KernelError::LogHistory(_),
        ) => true,
        ("FAILED_READ_FILE.DBR_FILE_NOT_EXIST", error) => is_file_not_found_error(error),
        ("FAILED_READ_FILE.NO_HINT", error) if is_file_not_found_error(error) => true,
        ("FAILED_READ_FILE.NO_HINT", KernelError::DeletionVector(_)) => true,
        ("FAILED_READ_FILE.NO_HINT", KernelError::InternalError(message)) => {
            message.starts_with("Unsupported deletion vector format option:")
        }
        _ => false,
    }
}

/// Returns whether a Delta error satisfies a workload's expected error code.
///
/// Workloads record the code that Delta Spark reported. A Delta error matches its own condition
/// name, or a Delta Spark code listed here for the same failure.
fn delta_error_matches(expected_code: &str, actual: &DeltaError) -> bool {
    match (expected_code, actual.condition()) {
        // Delta Spark reports a table root without a Delta log under either code, depending on
        // the API that opened the table.
        (
            "DELTA_TABLE_NOT_FOUND" | "DELTA_MISSING_TRANSACTION_LOG",
            DeltaErrorCondition::DeltaPathDoesNotExist,
        ) => true,
        // TODO(#3421): Reconcile the workload's .GENERIC suffix with the unsuffixed catalog
        // condition so this compatibility alias can be removed.
        (
            "DELTA_VERSIONS_NOT_CONTIGUOUS.GENERIC",
            DeltaErrorCondition::DeltaVersionsNotContiguous,
        ) => true,
        // TODO(#3421): Reconcile Spark's duplicate-column condition with Kernel's persisted-schema
        // condition so this compatibility alias can be removed.
        (
            "COLUMN_ALREADY_EXISTS",
            DeltaErrorCondition::DeltaDuplicateColumnsFoundExistingSchema,
        ) => true,
        (code, _) => code == actual.name(),
    }
}

fn validate_expected_error(
    actual: &delta_kernel::Error,
    expected: &ExpectedError,
) -> KernelResult<(), String> {
    let matches = match actual {
        delta_kernel::Error::Delta(delta) => delta_error_matches(&expected.error_code, delta),
        delta_kernel::Error::Kernel(kernel) => expected_error_matches(expected, kernel),
        _ => false,
    };
    if matches {
        debug!(
            "Got expected error '{}' with message: {:?}\nKernel error: {}",
            expected.error_code, expected.error_message, actual
        );
        Ok(())
    } else {
        Err(format!(
            "Expected error category '{}', got: {actual}",
            expected.error_code
        ))
    }
}

/// Read expected data from parquet files in expected_dir/expected_data/.
fn read_expected_data(
    expected_dir: &Path,
    open: impl Fn(File) -> delta_kernel::parquet::errors::Result<ParquetRecordBatchReaderBuilder<File>>,
) -> KernelResult<RecordBatch, String> {
    let expected_data_dir = expected_dir.join("expected_data");
    if !expected_data_dir.exists() {
        return Err(format!(
            "Expected data directory not found: {}",
            expected_data_dir.display()
        ));
    }

    let parquet_paths = fs::read_dir(&expected_data_dir)
        .map_err(|e| format!("Failed to read expected_data dir: {e}"))?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let filename = path.file_name()?.to_str()?;

            if filename.starts_with('.') || filename.starts_with('_') {
                return None;
            }

            if path.extension()?.to_str()? == "parquet" {
                Some(path)
            } else {
                None
            }
        })
        .collect_vec();

    let mut batches = vec![];
    let mut inferred_schema = None;

    for path in parquet_paths {
        let file = File::open(&path)
            .map_err(|e| format!("Failed to open parquet file {}: {e}", path.display()))?;
        let builder = open(file).map_err(|e| format!("Failed to create parquet reader: {e}"))?;

        if inferred_schema.is_none() {
            inferred_schema = Some(builder.schema().clone());
        }

        let reader = builder
            .build()
            .map_err(|e| format!("Failed to build parquet reader: {e}"))?;

        for batch in reader {
            let batch = batch.map_err(|e| format!("Failed to read batch: {e}"))?;
            batches.push(batch);
        }
    }

    let schema = inferred_schema
        .ok_or_else(|| format!("No parquet files found in {}", expected_data_dir.display()))?;
    let all_data =
        concat_batches(&schema, &batches).map_err(|e| format!("Failed to concat batches: {e}"))?;
    Ok(all_data)
}

/// Validate read results against expected outcome.
pub fn validate_read_result(
    result: delta_kernel::Result<ReadResult>,
    expected_dir: &Path,
    expected: &ReadExpected,
) -> KernelResult<(), String> {
    validate_read_result_with(
        result,
        expected_dir,
        expected,
        ParquetRecordBatchReaderBuilder::try_new,
    )
}

/// Validates read results with the caller's decoder for the expected Parquet files.
pub fn validate_read_result_with(
    result: delta_kernel::Result<ReadResult>,
    expected_dir: &Path,
    expected: &ReadExpected,
    open: impl Fn(File) -> delta_kernel::parquet::errors::Result<ParquetRecordBatchReaderBuilder<File>>,
) -> KernelResult<(), String> {
    match (result, expected) {
        (Ok(read_result), ReadExpected::Success { expected: exp }) => {
            // TODO: Check file_count and files_skipped against scan metrics once available.
            // Note: These would be informational only, not authoritative, since different
            // data skipping implementations may produce different results.
            let _ = (exp.file_count, exp.files_skipped);

            // Validate data content
            let schema = ArrowSchema::try_from_kernel(read_result.schema.as_ref())
                .map_err(|e| e.to_string())?;
            let schema = std::sync::Arc::new(schema);
            let expected_data = read_expected_data(expected_dir, open)?;
            assert_aligned_data_matches(read_result.batches, &schema, expected_data)
                .map_err(|e| e.to_string())?;

            // Validate row count against spec's expected row counts
            if read_result.row_count != exp.row_count {
                return Err(format!(
                    "Row count mismatch: expected {}, got {}",
                    exp.row_count, read_result.row_count
                ));
            }

            Ok(())
        }
        (Err(kernel_err), ReadExpected::Error { error }) => {
            validate_expected_error(&kernel_err, error)
        }
        (Ok(_), ReadExpected::Error { error }) => Err(format!(
            "Expected error '{}' but succeeded",
            error.error_code
        )),
        (Err(e), ReadExpected::Success { .. }) => {
            Err(format!("Expected success but got error: {}", e))
        }
    }
}

/// Validate snapshot result against expected outcome.
pub fn validate_snapshot(
    result: delta_kernel::Result<SnapshotResult>,
    time_travel: Option<&TimeTravel>,
    expected: &SnapshotExpected,
) -> KernelResult<(), String> {
    match (result, expected) {
        (Ok(snapshot_result), SnapshotExpected::Success { expected }) => {
            if let Some(TimeTravel::Version { version }) = time_travel {
                let expected_version = u64::try_from(*version)
                    .map_err(|_| "Only non-negative snapshot versions are supported")?;
                if snapshot_result.version != expected_version {
                    return Err(format!(
                        "Snapshot version mismatch: expected {expected_version}, got {}",
                        snapshot_result.version
                    ));
                }
            }
            if !protocols_equal(&snapshot_result.protocol, &expected.protocol)? {
                return Err(format!(
                    "Expected protocol to match:\n{:?}\n{:?}",
                    snapshot_result.protocol, expected.protocol
                ));
            }
            if snapshot_result.metadata != *expected.metadata {
                return Err(format!(
                    "Expected metadata to match:\n{:?}\n{:?}",
                    snapshot_result.metadata, expected.metadata
                ));
            }
            Ok(())
        }
        (Err(kernel_err), SnapshotExpected::Error { error }) => {
            validate_expected_error(&kernel_err, error)
        }
        (Ok(_), SnapshotExpected::Error { error }) => Err(format!(
            "Expected error '{}' but succeeded",
            error.error_code
        )),
        (Err(e), SnapshotExpected::Success { .. }) => {
            Err(format!("Expected success but got error: {}", e))
        }
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::arrow::array::{ArrayRef, Int32Array, TimestampNanosecondArray};
    use delta_kernel::arrow::datatypes::{Field, Schema, TimeUnit};
    use delta_kernel_workloads::models::{ExpectedError, SnapshotExpected};

    use super::*;

    fn expected_error(code: &str) -> ExpectedError {
        ExpectedError {
            error_code: code.to_string(),
            error_message: None,
        }
    }

    fn snapshot_expected() -> SnapshotExpected {
        serde_json::from_value(serde_json::json!({
            "expected": {
                "protocol": { "minReaderVersion": 1, "minWriterVersion": 2 },
                "metadata": {
                    "id": "id",
                    "format": { "provider": "parquet", "options": {} },
                    "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": 1
                }
            }
        }))
        .unwrap()
    }

    #[test]
    fn expected_error_rejects_unrelated_kernel_error() {
        let expected = expected_error("DELTA_STATE_RECOVER_ERROR");
        assert!(validate_expected_error(&KernelError::MissingMetadata.into(), &expected).is_ok());
        assert!(
            validate_expected_error(
                &KernelError::InvalidCheckpoint(
                    "Had a _last_checkpoint hint but didn't find any checkpoints".to_string()
                )
                .into(),
                &expected
            )
            .is_ok()
        );

        let error =
            validate_expected_error(&KernelError::FileNotFound("x".into()).into(), &expected)
                .expect_err("wrong error category must fail");
        assert!(error.contains("Expected error category 'DELTA_STATE_RECOVER_ERROR'"));
    }

    #[test]
    fn protocol_error_categories_do_not_overlap() {
        let invalid_version = KernelError::unsupported(
            "Unsupported minimum reader version 4 (table minimum writer version 2)",
        );
        assert!(expected_error_matches(
            &expected_error("DELTA_INVALID_PROTOCOL_VERSION"),
            &invalid_version
        ));
        assert!(!expected_error_matches(
            &expected_error("DELTA_UNSUPPORTED_FEATURES_FOR_READ"),
            &invalid_version
        ));

        let unsupported_feature = KernelError::unsupported("Feature 'future' is not supported");
        assert!(expected_error_matches(
            &expected_error("DELTA_UNSUPPORTED_FEATURES_FOR_READ"),
            &unsupported_feature
        ));
        assert!(!expected_error_matches(
            &expected_error("DELTA_INVALID_PROTOCOL_VERSION"),
            &unsupported_feature
        ));

        let feature_mismatch = KernelError::invalid_protocol(
            "Reader features must contain only ReaderWriter features that are also listed in writer features",
        );
        assert!(expected_error_matches(
            &expected_error("DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH"),
            &feature_mismatch
        ));
        assert!(!expected_error_matches(
            &expected_error("DELTA_INVALID_PROTOCOL_VERSION"),
            &feature_mismatch
        ));

        let missing_writer_features = KernelError::invalid_protocol(
            "Writer features must be present when minimum writer version = 7",
        );
        assert!(expected_error_matches(
            &expected_error("DELTA_UNSUPPORTED_READER_VERSION"),
            &missing_writer_features
        ));
        assert!(!expected_error_matches(
            &expected_error("DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH"),
            &missing_writer_features
        ));
    }

    #[test]
    fn versions_not_contiguous_accepts_commit_coverage_errors() {
        let expected = expected_error("DELTA_VERSIONS_NOT_CONTIGUOUS");
        assert!(expected_error_matches(
            &expected,
            &KernelError::MissingVersion(2)
        ));
        assert!(expected_error_matches(
            &expected,
            &KernelError::CommitVersionGap {
                expected: 2,
                observed: 4
            }
        ));
    }

    #[test]
    fn column_already_exists_accepts_duplicate_schema_field() {
        let malformed_json = <serde_json::Error as serde::de::Error>::custom(
            "Schema error: Duplicate field name (case-insensitive): 'id'",
        );
        assert!(expected_error_matches(
            &expected_error("COLUMN_ALREADY_EXISTS"),
            &KernelError::MalformedJson(malformed_json)
        ));
    }

    #[test]
    fn unresolved_column_accepts_unknown_predicate_identifier() {
        assert!(expected_error_matches(
            &expected_error("UNRESOLVED_COLUMN"),
            &KernelError::generic(
                "Cannot determine types for: Identifier(nonExistentCol) and Value(1)"
            )
        ));
    }

    #[test]
    fn truncated_log_requires_its_own_condition() {
        let error = DeltaError::for_test(
            DeltaErrorCondition::DeltaTruncatedTransactionLog,
            &[
                "memory:///_delta_log/00000000000000000005.json",
                "7",
                "delta.logRetentionDuration",
                "unknown",
                "delta.checkpointRetentionDuration",
                "unknown",
            ],
            None,
        )
        .unwrap();
        assert!(delta_error_matches(
            "DELTA_TRUNCATED_TRANSACTION_LOG",
            &error
        ));
        assert!(!delta_error_matches("DELTA_LOG_FILE_NOT_FOUND", &error));
        assert!(!delta_error_matches("DELTA_PATH_DOES_NOT_EXIST", &error));

        let missing_file = DeltaError::log_file_not_found(7, 4, "memory:///_delta_log/", None);
        assert!(!delta_error_matches(
            "DELTA_TRUNCATED_TRANSACTION_LOG",
            &missing_file
        ));
    }

    #[test]
    fn missing_table_codes_require_the_delta_path_condition() {
        let missing_path: delta_kernel::Error =
            DeltaError::for_test(DeltaErrorCondition::DeltaPathDoesNotExist, &["/t"], None)
                .unwrap()
                .into();
        for code in [
            "DELTA_PATH_DOES_NOT_EXIST",
            "DELTA_TABLE_NOT_FOUND",
            "DELTA_MISSING_TRANSACTION_LOG",
        ] {
            assert!(validate_expected_error(&missing_path, &expected_error(code)).is_ok());
        }
        for code in ["DELTA_TRUNCATED_TRANSACTION_LOG", "DELTA_VERSION_NOT_FOUND"] {
            assert!(validate_expected_error(&missing_path, &expected_error(code)).is_err());
        }

        // A missing table at the latest version must surface as the Delta condition.
        let empty_log = KernelError::EmptyLog.into();
        assert!(
            validate_expected_error(&empty_log, &expected_error("DELTA_TABLE_NOT_FOUND")).is_err()
        );
        assert!(
            validate_expected_error(
                &empty_log,
                &expected_error("DELTA_TRUNCATED_TRANSACTION_LOG")
            )
            .is_ok()
        );
    }

    #[test]
    fn version_errors_match_kernel_version_failures() {
        assert!(expected_error_matches(
            &expected_error("DELTA_VERSION_NOT_FOUND"),
            &KernelError::MissingVersion(2)
        ));
        assert!(expected_error_matches(
            &expected_error("DELTA_VERSION_NOT_FOUND"),
            &KernelError::EmptyLog
        ));
        assert!(expected_error_matches(
            &expected_error("DELTA_TABLE_RESTORE_VERSION_INVALID"),
            &KernelError::generic("Only non-negative snapshot versions are supported")
        ));
    }

    #[test]
    fn expected_file_not_found_rejects_unrelated_storage_errors() {
        let expected = expected_error("FAILED_READ_FILE.DBR_FILE_NOT_EXIST");
        assert!(expected_error_matches(
            &expected,
            &KernelError::FileNotFound("missing.parquet".to_string())
        ));
        assert!(!expected_error_matches(
            &expected,
            &KernelError::ObjectStore(delta_kernel::object_store::Error::Generic {
                store: "test",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "permission denied"
                )),
            })
        ));
    }

    #[test]
    fn expected_categories_reject_harness_limitations() {
        assert!(!expected_error_matches(
            &expected_error("DELTA_TIMESTAMP_GREATER_THAN_COMMIT"),
            &KernelError::generic("Timestamp-based time travel is not yet supported")
        ));
        assert!(!expected_error_matches(
            &expected_error("DELTA_INVALID_PROTOCOL_VERSION"),
            &KernelError::Arrow(delta_kernel::arrow::error::ArrowError::JsonError(
                "metadata decode failed".to_string()
            ))
        ));
    }

    #[test]
    fn snapshot_validation_checks_requested_version() {
        let expected = snapshot_expected();
        let SnapshotExpected::Success { expected: state } = &expected else {
            unreachable!()
        };
        let result = SnapshotResult {
            version: 4,
            protocol: state.protocol.as_ref().clone(),
            metadata: state.metadata.as_ref().clone(),
        };
        let time_travel = TimeTravel::Version { version: 3 };

        let error = validate_snapshot(Ok(result), Some(&time_travel), &expected)
            .expect_err("wrong snapshot version must fail");
        assert_eq!(error, "Snapshot version mismatch: expected 3, got 4");
    }

    #[test]
    fn protocol_feature_order_is_semantically_irrelevant() {
        let first = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["columnMapping", "deletionVectors"],
            "writerFeatures": ["columnMapping", "deletionVectors"]
        }))
        .unwrap();
        let second = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors", "columnMapping"],
            "writerFeatures": ["deletionVectors", "columnMapping"]
        }))
        .unwrap();

        assert!(protocols_equal(&first, &second).unwrap());
    }

    #[test]
    fn timestamp_normalization_accepts_microsecond_precision() {
        let array: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1_234_000)]));
        let target = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

        let aligned = align_array(&array, &target).unwrap();
        assert_eq!(aligned.data_type(), &target);
    }

    #[test]
    fn timestamp_normalization_rejects_sub_microsecond_precision() {
        let array: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1_234_567)]));
        let target = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

        let error = align_array(&array, &target).unwrap_err();
        assert!(error.to_string().contains("sub-microsecond precision"));
    }

    #[test]
    fn normalization_rejects_arbitrary_type_coercion() {
        let array: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let error = align_array(&array, &DataType::Int64).unwrap_err();
        assert!(error.to_string().contains("does not match result type"));
    }

    #[test]
    fn ordinary_struct_fields_cannot_be_reordered() {
        let ordinary_source = Fields::from(vec![
            Field::new("b", DataType::Binary, true),
            Field::new("a", DataType::Binary, true),
        ]);
        let ordinary_target = Fields::from(vec![
            Field::new("a", DataType::Binary, true),
            Field::new("b", DataType::Binary, true),
        ]);
        assert!(require_matching_field_order(&ordinary_source, &ordinary_target).is_err());
    }

    #[test]
    fn field_nullability_mismatch_is_rejected() {
        let source = Fields::from(vec![Field::new("a", DataType::Int32, true)]);
        let target = Fields::from(vec![Field::new("a", DataType::Int32, false)]);

        let error = require_matching_field_order(&source, &target).unwrap_err();
        assert!(error.to_string().contains("nullability for field 'a'"));
    }

    #[test]
    fn list_element_nullability_mismatch_is_rejected() {
        let source = Field::new("element", DataType::Int32, true);
        let target = Field::new("element", DataType::Int32, false);

        let error = require_same_nullability("list element", &source, &target).unwrap_err();
        assert!(error.to_string().contains("list element nullability"));
    }

    #[test]
    fn map_ordering_and_entry_nullability_mismatches_are_rejected() {
        let nullable = Field::new("entries", DataType::Int32, true);
        let required = Field::new("entries", DataType::Int32, false);

        let ordering_error =
            require_map_compatibility(false, true, &nullable, &nullable).unwrap_err();
        assert!(ordering_error.to_string().contains("map ordering"));

        let nullability_error =
            require_map_compatibility(false, false, &nullable, &required).unwrap_err();
        assert!(
            nullability_error
                .to_string()
                .contains("map entry nullability")
        );
    }

    #[test]
    fn missing_void_field_is_synthesized_but_non_void_is_rejected() {
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let void_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Null, true)]));
        assert_eq!(
            align_batch_to_schema(batch.clone(), void_schema)
                .unwrap()
                .num_columns(),
            1
        );

        let value_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)]));
        assert!(align_batch_to_schema(batch, value_schema).is_err());
    }

    #[test]
    fn unexpected_void_field_is_rejected_at_top_level_and_in_struct() {
        let void_field = Arc::new(Field::new("v", DataType::Null, true));
        let void_array = new_null_array(&DataType::Null, 1);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![void_field.as_ref().clone()])),
            vec![void_array.clone()],
        )
        .unwrap();
        assert!(align_batch_to_schema(batch, Arc::new(Schema::empty())).is_err());

        let source_struct = Arc::new(
            StructArray::try_new(Fields::from(vec![void_field]), vec![void_array], None).unwrap(),
        ) as ArrayRef;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                source_struct.data_type().clone(),
                true,
            )])),
            vec![source_struct],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::empty()),
            true,
        )]));
        assert!(align_batch_to_schema(batch, target).is_err());
    }

    #[test]
    fn existing_void_field_cannot_be_reordered_at_top_level_or_in_struct() {
        let void_field = Arc::new(Field::new("v", DataType::Null, true));
        let value_field = Arc::new(Field::new("a", DataType::Int32, true));
        let void_array = new_null_array(&DataType::Null, 1);
        let value_array = Arc::new(Int32Array::from(vec![1])) as ArrayRef;

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                void_field.as_ref().clone(),
                value_field.as_ref().clone(),
            ])),
            vec![void_array.clone(), value_array.clone()],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![
            value_field.as_ref().clone(),
            void_field.as_ref().clone(),
        ]));
        assert!(align_batch_to_schema(batch, target).is_err());

        let source_struct = Arc::new(
            StructArray::try_new(
                Fields::from(vec![void_field.clone(), value_field.clone()]),
                vec![void_array, value_array],
                None,
            )
            .unwrap(),
        ) as ArrayRef;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                source_struct.data_type().clone(),
                true,
            )])),
            vec![source_struct],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![value_field, void_field])),
            true,
        )]));
        assert!(align_batch_to_schema(batch, target).is_err());
    }
}
