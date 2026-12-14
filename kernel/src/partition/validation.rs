//! Partition key and type validation.
//!
//! Validates that the connector provided the correct partition column names and value types
//! before serialization.
//!
//! ```text
//! Step 1 (THIS MODULE):  {"YEAR": Integer(2024)} --> {"Year": Integer(2024)}
//!                         (case-normalize keys, check types against schema)
//! Step 2 (serialization): Integer(2024) --> "2024"
//! Step 3 (path encoding): "Year=2024/"
//! ```
//!
//! See the encoding tables in the [`super`] module for the full set of partition-eligible
//! types and their expected serializations.
//!
//! The entry points are [`validate_partition_values`] for logical keys and
//! [`validate_physical_partition_values`] for physical keys. Both combine:
//!
//! - [`validate_keys`]: checks key completeness using the selected matching rule and re-keys values
//!   to logical schema names.
//! - [`validate_types`]: checks that each `Scalar`'s type matches the partition column's schema
//!   type, and that non-null partition columns are never assigned a value that would serialize to a
//!   null partition value.
use std::collections::HashMap;

use crate::expressions::Scalar;
use crate::partition::serialization::would_serialize_to_null;
use crate::schema::{DataType, StructType};
use crate::table_features::ColumnMappingMode;
use crate::{DeltaError, KernelError, Result};

/// Validates and normalizes partition keys and value types against the table schema.
/// Returns the map re-keyed to schema case.
///
/// This is the primary entry point for partition validation. It combines [`validate_keys`]
/// (key completeness and case normalization) with [`validate_types`] (scalar type checking).
///
/// # Parameters
/// - `logical_partition_columns`: logical partition column names from kernel's table metadata.
/// - `logical_schema`: the table's logical schema.
/// - `logical_partition_values`: connector-provided map from logical column names (any case) to
///   typed values.
pub(crate) fn validate_partition_values(
    logical_partition_columns: &[String],
    logical_schema: &StructType,
    logical_partition_values: HashMap<String, Scalar>,
) -> Result<HashMap<String, Scalar>> {
    let expected_keys: Vec<_> = logical_partition_columns
        .iter()
        .map(|name| ExpectedPartitionKey {
            input_name: name,
            logical_name: name,
        })
        .collect();
    validate_and_rekey_partition_values(
        &expected_keys,
        logical_schema,
        logical_partition_values,
        PartitionKeyMatching::LogicalCaseInsensitive,
    )
}

/// Validates physical partition keys exactly and returns values keyed by logical schema names.
/// Physical names are opaque and may differ only by case, so they must not be case-normalized.
pub(crate) fn validate_physical_partition_values(
    logical_partition_columns: &[String],
    logical_schema: &StructType,
    column_mapping_mode: ColumnMappingMode,
    physical_partition_values: HashMap<String, Scalar>,
) -> Result<HashMap<String, Scalar>> {
    let mut expected_keys = Vec::with_capacity(logical_partition_columns.len());
    for logical_name in logical_partition_columns {
        let field = logical_schema.field(logical_name).ok_or_else(|| {
            let source = KernelError::invalid_partition_values(format!(
                "partition column '{logical_name}' not found in table schema"
            ));
            DeltaError::partition_column_not_found(
                logical_name,
                logical_schema,
                Some(Box::new(source)),
            )
        })?;
        let physical_name = field.physical_name(column_mapping_mode);
        expected_keys.push(ExpectedPartitionKey {
            input_name: physical_name,
            logical_name,
        });
    }
    validate_and_rekey_partition_values(
        &expected_keys,
        logical_schema,
        physical_partition_values,
        PartitionKeyMatching::PhysicalExact,
    )
}

#[derive(Clone, Copy)]
enum PartitionKeyMatching {
    LogicalCaseInsensitive,
    PhysicalExact,
}

impl PartitionKeyMatching {
    fn lookup_key(self, name: &str) -> String {
        match self {
            Self::LogicalCaseInsensitive => name.to_lowercase(),
            Self::PhysicalExact => name.to_string(),
        }
    }

    fn namespace(self) -> &'static str {
        match self {
            Self::LogicalCaseInsensitive => "logical",
            Self::PhysicalExact => "physical",
        }
    }
}

struct ExpectedPartitionKey<'a> {
    input_name: &'a str,
    logical_name: &'a str,
}

fn validate_and_rekey_partition_values(
    expected_keys: &[ExpectedPartitionKey<'_>],
    logical_schema: &StructType,
    partition_values: HashMap<String, Scalar>,
    matching: PartitionKeyMatching,
) -> Result<HashMap<String, Scalar>> {
    let normalized = validate_keys(expected_keys, partition_values, matching)?;
    validate_types(logical_schema, &normalized)?;
    Ok(normalized)
}

/// Validates that a connector-provided partition value map contains exactly the expected
/// partition columns and returns the map re-keyed to logical schema names.
///
/// # Parameters
/// - `expected_keys`: accepted input names and their corresponding logical schema names.
/// - `partition_values`: connector-provided map from partition column names to typed values.
/// - `matching`: matching rule for connector-provided names.
///
/// # Errors
/// - A partition column is missing from the map
/// - An extra key is present that is not a partition column
/// - Two provided keys resolve to the same logical partition column
/// - Two expected input names collide under the selected matching rule
fn validate_keys(
    expected_keys: &[ExpectedPartitionKey<'_>],
    partition_values: HashMap<String, Scalar>,
    matching: PartitionKeyMatching,
) -> Result<HashMap<String, Scalar>> {
    let mut schema_lookup = HashMap::with_capacity(expected_keys.len());
    for expected in expected_keys {
        if schema_lookup
            .insert(matching.lookup_key(expected.input_name), expected)
            .is_some()
        {
            let source = KernelError::invalid_partition_values(format!(
                "duplicate {} partition column '{}' in table schema",
                matching.namespace(),
                expected.input_name
            ));
            return Err(DeltaError::duplicate_partition_column(
                expected.logical_name,
                Some(Box::new(source)),
            )
            .into());
        }
    }
    let expected_names = expected_keys
        .iter()
        .map(|expected| expected.input_name)
        .collect::<Vec<_>>()
        .join(", ");
    let mut entries = partition_values.into_iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|(left_name, _), (right_name, _)| left_name.cmp(right_name));
    let provided_names = entries
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();

    let mut normalized = HashMap::with_capacity(entries.len());
    for (key, value) in entries {
        let lookup_key = matching.lookup_key(&key);
        let expected = schema_lookup.get(&lookup_key).ok_or_else(|| {
            KernelError::invalid_partition_values(format!(
                "unknown partition column '{key}'. Expected one of: [{}]",
                expected_names
            ))
        })?;
        if normalized.contains_key(expected.logical_name) {
            let source = KernelError::invalid_partition_values(format!(
                "duplicate partition column '{key}' (normalized to same key as a previously provided entry)"
            ));
            return Err(
                DeltaError::duplicate_partition_column(&key, Some(Box::new(source))).into(),
            );
        }
        normalized.insert(expected.logical_name.to_string(), value);
    }

    for expected in expected_keys {
        if !normalized.contains_key(expected.logical_name) {
            return Err(KernelError::invalid_partition_values(format!(
                "missing partition column '{}'. Provided: [{}]",
                expected.input_name,
                provided_names.join(", ")
            ))
            .into());
        }
    }

    Ok(normalized)
}

/// Validates that each [`Scalar`] value's type is compatible with the corresponding
/// partition column's type in the table schema. Values that would serialize to a null
/// partition value skip the value type check, but a
/// null partition value is only legal when the schema field is nullable.
///
/// Nullability is enforced before any non-null type check, so the rejection treats null
/// scalars and their serialization-equivalent forms (empty strings, empty binary)
/// uniformly -- otherwise an empty `Scalar::String` for a `nullable: false` column would
/// pass validation, then collapse to JSON null at serialization, landing a null value in
/// a NOT NULL column.
///
/// # Parameters
/// - `logical_schema`: the table's logical schema.
/// - `logical_partition_values`: map from logical column names (schema case) to typed values. Keys
///   must use the exact logical names from the schema, as returned by [`validate_keys`]. This
///   function uses case-sensitive schema lookup.
///
/// # Errors
/// - A partition column is not found in the table schema
/// - A partition column's schema type is not a primitive (struct, array, map are rejected)
/// - A null-equivalent value (null scalar, empty string, or empty binary) is provided for a
///   non-nullable partition column
/// - A non-null value's type does not match the partition column's schema type
fn validate_types(
    logical_schema: &StructType,
    logical_partition_values: &HashMap<String, Scalar>,
) -> Result<()> {
    let mut entries = logical_partition_values.iter().collect::<Vec<_>>();
    entries.sort_unstable_by_key(|(name, _)| *name);
    for (col_name, value) in entries {
        let field = logical_schema.field(col_name).ok_or_else(|| {
            let source = KernelError::invalid_partition_values(format!(
                "partition column '{col_name}' not found in table schema"
            ));
            DeltaError::partition_column_not_found(col_name, logical_schema, Some(Box::new(source)))
        })?;
        let expected_type = field.data_type();
        if matches!(
            expected_type,
            DataType::Struct(_) | DataType::Array(_) | DataType::Map(_)
        ) {
            let source = KernelError::invalid_partition_values(format!(
                "partition column '{col_name}' has non-primitive type {expected_type:?}. \
                 Partition columns must be primitive types."
            ));
            return Err(DeltaError::invalid_partition_column_type(
                col_name,
                expected_type,
                Some(Box::new(source)),
            )
            .into());
        }
        if would_serialize_to_null(value) {
            if !field.nullable {
                let source = KernelError::invalid_partition_values(format!(
                    "partition column '{col_name}' is not nullable but received a value that \
                     serializes to null (null scalar, empty string, or empty binary)"
                ));
                return Err(DeltaError::not_null_constraint_violated(
                    col_name,
                    Some(Box::new(source)),
                )
                .into());
            }
            continue;
        }
        let actual_type = value.data_type();
        if *expected_type != actual_type {
            return Err(KernelError::invalid_partition_values(format!(
                "partition column '{col_name}' has type {expected_type:?} but got \
                 value of type {actual_type:?}"
            ))
            .into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::expressions::Scalar;
    use crate::schema::{
        ArrayType, DataType, IntervalDayToSecondType, IntervalYearToMonthType, MapType, schema,
    };

    fn assert_type_ok(data_type: DataType, value: Scalar) {
        let schema = schema! { not_null "p": (data_type) };
        let values = HashMap::from([("p".to_string(), value)]);
        validate_types(&schema, &values).unwrap();
    }

    fn assert_type_err(data_type: DataType, value: Scalar) -> String {
        let schema = schema! { not_null "p": (data_type) };
        let values = HashMap::from([("p".to_string(), value)]);
        validate_types(&schema, &values).unwrap_err().to_string()
    }

    /// Like [`assert_type_ok`] but uses a `nullable` schema field. Used by null-value cases,
    /// since null scalars are only valid for nullable partition columns.
    fn assert_type_ok_nullable(data_type: DataType, value: Scalar) {
        let schema = schema! { nullable "p": (data_type) };
        let values = HashMap::from([("p".to_string(), value)]);
        validate_types(&schema, &values).unwrap();
    }

    // ============================================================================
    // validate_keys
    // ============================================================================

    fn validate_logical_keys(
        logical_partition_columns: &[String],
        logical_partition_values: HashMap<String, Scalar>,
    ) -> Result<HashMap<String, Scalar>> {
        let expected_keys = logical_partition_columns
            .iter()
            .map(|name| ExpectedPartitionKey {
                input_name: name,
                logical_name: name,
            })
            .collect::<Vec<_>>();
        validate_keys(
            &expected_keys,
            logical_partition_values,
            PartitionKeyMatching::LogicalCaseInsensitive,
        )
    }

    #[test]
    fn test_validate_partition_keys_matching_keys_returns_ok() {
        let cols = vec!["year".to_string(), "region".to_string()];
        let values = HashMap::from([
            ("year".to_string(), Scalar::Integer(2024)),
            ("region".to_string(), Scalar::String("US".into())),
        ]);
        let result = validate_logical_keys(&cols, values).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.get("year"), Some(&Scalar::Integer(2024)));
        assert_eq!(result.get("region"), Some(&Scalar::String("US".into())));
    }

    #[test]
    fn test_validate_partition_keys_empty_columns_and_values_returns_ok() {
        let cols: Vec<String> = vec![];
        let values = HashMap::new();
        let result = validate_logical_keys(&cols, values).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_validate_partition_keys_missing_key_returns_error() {
        let cols = vec!["year".to_string(), "region".to_string()];
        let values = HashMap::from([("year".to_string(), Scalar::Integer(2024))]);
        let result = validate_logical_keys(&cols, values);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("missing partition column 'region'"), "{err}");
    }

    #[test]
    fn test_validate_partition_keys_extra_key_returns_error() {
        let cols = vec!["year".to_string()];
        let values = HashMap::from([
            ("year".to_string(), Scalar::Integer(2024)),
            ("region".to_string(), Scalar::String("US".into())),
        ]);
        let result = validate_logical_keys(&cols, values);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("unknown partition column 'region'"), "{err}");
    }

    #[test]
    fn test_validate_partition_keys_case_normalizes_to_schema_case() {
        let cols = vec!["Year".to_string()];
        let values = HashMap::from([("YEAR".to_string(), Scalar::Integer(2024))]);
        let result = validate_logical_keys(&cols, values).unwrap();
        assert!(result.contains_key("Year"));
        assert!(!result.contains_key("YEAR"));
    }

    #[rstest]
    #[case::logical(PartitionKeyMatching::LogicalCaseInsensitive, "P")]
    #[case::physical(PartitionKeyMatching::PhysicalExact, "p")]
    fn duplicate_expected_partition_keys_return_delta_error(
        #[case] matching: PartitionKeyMatching,
        #[case] second_name: &str,
    ) {
        // GIVEN: expected input names that collide under the selected matching rule.
        let expected = [
            ExpectedPartitionKey {
                input_name: "p",
                logical_name: "p",
            },
            ExpectedPartitionKey {
                input_name: second_name,
                logical_name: "other",
            },
        ];
        // WHEN: key validation checks the partition declaration.
        let error = validate_keys(&expected, HashMap::new(), matching).unwrap_err();
        // THEN: the duplicate condition preserves the rejected name and Kernel cause.
        let crate::Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_DUPLICATE_COLUMNS_FOUND.PARTITION_COLUMNS"
        );
        assert_eq!(error.parameters()[0].value(), "other");
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .to_string()
                .contains(&format!("partition column '{second_name}' in table schema"))
        );
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    #[test]
    fn test_validate_partition_keys_duplicate_after_normalization_returns_error() {
        let cols = vec!["col".to_string()];
        let values = HashMap::from([
            ("COL".to_string(), Scalar::Integer(1)),
            ("col".to_string(), Scalar::Integer(2)),
        ]);
        let error = validate_logical_keys(&cols, values).unwrap_err();
        let crate::Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_DUPLICATE_COLUMNS_FOUND.PARTITION_COLUMNS"
        );
        assert_eq!(error.sql_state(), Some("42711"));
        assert_eq!(error.parameters()[0].name(), "duplicateCols");
        assert_eq!(error.parameters()[0].value(), "col");
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    #[rstest]
    #[case::duplicate_first("z")]
    #[case::unknown_first("a")]
    fn test_validate_keys_reports_first_violation_in_sorted_order(#[case] unknown_column: &str) {
        let duplicate_first = unknown_column > "b";
        let columns = vec!["b".to_string()];
        // Each HashMap::from draws a fresh RandomState, so the loop covers many iteration orders.
        for _ in 0..32 {
            // GIVEN: duplicate and unknown keys in an independently seeded map.
            let values = HashMap::from([
                ("B".to_string(), Scalar::Integer(1)),
                ("b".to_string(), Scalar::Integer(2)),
                (unknown_column.to_string(), Scalar::Integer(3)),
            ]);
            // WHEN: key validation encounters competing violations.
            let error = validate_logical_keys(&columns, values).unwrap_err();
            // THEN: key order determines the error class and rejected column.
            if duplicate_first {
                let crate::Error::Delta(error) = error else {
                    panic!("expected Delta error")
                };
                assert_eq!(
                    error.name(),
                    "DELTA_DUPLICATE_COLUMNS_FOUND.PARTITION_COLUMNS"
                );
                assert_eq!(error.parameters()[0].value(), "b");
            } else {
                let crate::Error::Kernel(error) = error else {
                    panic!("expected Kernel error")
                };
                assert!(matches!(
                    error.without_backtrace(),
                    KernelError::InvalidPartitionValues(_)
                ));
                assert!(error.to_string().contains("unknown partition column 'a'"));
            }
        }
    }

    #[rstest]
    #[case::not_null_first(true)]
    #[case::type_mismatch_first(false)]
    fn test_validate_types_reports_first_violation_in_sorted_order(#[case] not_null_first: bool) {
        let schema = schema! { not_null "a": INTEGER, not_null "b": INTEGER };
        for _ in 0..32 {
            // GIVEN: nullability and type violations in an independently seeded map.
            let null_value = Scalar::Null(DataType::INTEGER);
            let wrong_type = Scalar::String("wrong".into());
            let (first_value, second_value) = if not_null_first {
                (null_value, wrong_type)
            } else {
                (wrong_type, null_value)
            };
            let values = HashMap::from([
                ("a".to_string(), first_value),
                ("b".to_string(), second_value),
            ]);
            // WHEN: type validation encounters competing violations.
            let error = validate_types(&schema, &values).unwrap_err();
            // THEN: the alphabetically first column determines the error class.
            if not_null_first {
                let crate::Error::Delta(error) = error else {
                    panic!("expected Delta error")
                };
                assert_eq!(error.name(), "DELTA_NOT_NULL_CONSTRAINT_VIOLATED");
                assert_eq!(error.parameters()[0].value(), "a");
            } else {
                let crate::Error::Kernel(error) = error else {
                    panic!("expected Kernel error")
                };
                assert!(matches!(
                    error.without_backtrace(),
                    KernelError::InvalidPartitionValues(_)
                ));
                assert!(error.to_string().contains("partition column 'a' has type"));
            }
        }
    }

    // ============================================================================
    // validate_types
    // ============================================================================
    //
    // Covers every partition-eligible type from the encoding tables in `partition/mod.rs`.
    // Each row tests that the correct Scalar variant passes type validation against the
    // corresponding schema DataType.

    /// Every non-null row from the "Encoding by type" table in `partition/mod.rs`.
    /// Row numbers reference that table. Validation only checks types (not values), but
    /// covering every row mirrors the reference table 1:1 for completeness.
    #[rstest]
    // INT (rows 1-4)
    #[case(DataType::INTEGER, Scalar::Integer(0))] // row 1
    #[case(DataType::INTEGER, Scalar::Integer(-1))] // row 2
    #[case(DataType::INTEGER, Scalar::Integer(i32::MAX))] // row 3
    #[case(DataType::INTEGER, Scalar::Integer(i32::MIN))] // row 4
    // BIGINT (rows 6-7)
    #[case(DataType::LONG, Scalar::Long(i64::MAX))] // row 6
    #[case(DataType::LONG, Scalar::Long(i64::MIN))] // row 7
    // TINYINT (rows 9-10)
    #[case(DataType::BYTE, Scalar::Byte(127))] // row 9
    #[case(DataType::BYTE, Scalar::Byte(-128))] // row 10
    // SMALLINT (rows 12-13)
    #[case(DataType::SHORT, Scalar::Short(32767))] // row 12
    #[case(DataType::SHORT, Scalar::Short(-32768))] // row 13
    // DOUBLE (rows 15-21)
    #[case(DataType::DOUBLE, Scalar::Double(0.0))] // row 15
    #[case(DataType::DOUBLE, Scalar::Double(-0.0))] // row 16
    #[case(DataType::DOUBLE, Scalar::Double(f64::MAX))] // row 17
    #[case(DataType::DOUBLE, Scalar::Double(f64::MIN_POSITIVE))] // row 18
    #[case(DataType::DOUBLE, Scalar::Double(f64::NAN))] // row 19
    #[case(DataType::DOUBLE, Scalar::Double(f64::INFINITY))] // row 20
    #[case(DataType::DOUBLE, Scalar::Double(f64::NEG_INFINITY))] // row 21
    // FLOAT (rows 23-26)
    #[case(DataType::FLOAT, Scalar::Float(0.0))] // row 23
    #[case(DataType::FLOAT, Scalar::Float(f32::NAN))] // row 24
    #[case(DataType::FLOAT, Scalar::Float(f32::INFINITY))] // row 25
    #[case(DataType::FLOAT, Scalar::Float(f32::NEG_INFINITY))] // row 26
    // BOOLEAN (rows 28-29)
    #[case(DataType::BOOLEAN, Scalar::Boolean(true))] // row 28
    #[case(DataType::BOOLEAN, Scalar::Boolean(false))] // row 29
    // DECIMAL(38,18) (rows 31-33)
    #[case(DataType::decimal(38, 18).unwrap(), Scalar::decimal(0, 38, 18).unwrap())] // row 31
    #[case(DataType::decimal(38, 18).unwrap(), Scalar::decimal(1_230_000_000_000_000_000i128, 38, 18).unwrap())] // row 32
    #[case(DataType::decimal(38, 18).unwrap(), Scalar::decimal(-1_230_000_000_000_000_000i128, 38, 18).unwrap())] // row 33
    // DATE (rows 35-38)
    #[case(DataType::DATE, Scalar::Date(19723))] // row 35: 2024-01-01
    #[case(DataType::DATE, Scalar::Date(0))] // row 36: 1970-01-01 (epoch)
    #[case(DataType::DATE, Scalar::Date(-719_162))] // row 37: 0001-01-01
    #[case(DataType::DATE, Scalar::Date(2_932_896))] // row 38: 9999-12-31
    // TIMESTAMP (rows 40-42)
    #[case(DataType::TIMESTAMP, Scalar::Timestamp(1_718_451_045_000_000))] // row 40
    #[case(DataType::TIMESTAMP, Scalar::Timestamp(0))] // row 41
    #[case(DataType::TIMESTAMP, Scalar::Timestamp(1_718_499_599_999_999))] // row 42
    // TIMESTAMP_NTZ (rows 44-45)
    #[case(DataType::TIMESTAMP_NTZ, Scalar::TimestampNtz(1_718_451_045_000_000))] // row 44
    #[case(DataType::TIMESTAMP_NTZ, Scalar::TimestampNtz(0))] // row 45
    fn test_validate_types_encoding_table_rows_return_ok(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        assert_type_ok(data_type, value);
    }

    #[cfg(feature = "nanosecond-timestamps")]
    /// Nanosecond timestamps encoding validation.
    #[rstest]
    #[case(
        DataType::TIMESTAMP_NANOS,
        Scalar::TimestampNanos(1_718_451_045_000_000_000)
    )]
    #[case(DataType::TIMESTAMP_NANOS, Scalar::TimestampNanos(0))]
    #[case(
        DataType::TIMESTAMP_NANOS,
        Scalar::TimestampNanos(1_718_499_599_999_999_999)
    )]
    #[case(
        DataType::TIMESTAMP_NANOS_NTZ,
        Scalar::TimestampNanosNtz(1_718_451_045_000_000_000)
    )]
    #[case(DataType::TIMESTAMP_NANOS_NTZ, Scalar::TimestampNanosNtz(0))]
    #[case(
        DataType::TIMESTAMP_NANOS_NTZ,
        Scalar::TimestampNanosNtz(1_718_499_599_999_999_999)
    )]
    fn test_validate_nanos_encoding_table_rows_return_ok(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        assert_type_ok(data_type, value);
    }

    /// Every non-null row from the "String and binary encoding" table in
    /// `partition/mod.rs`. Row numbers reference that table.
    #[rstest]
    // STRING rows. Rows 49 (empty binary) and 65 (empty string) are null-equivalent under
    // the protocol and are covered by the null-into-nullable / null-into-non-nullable tests
    // further down -- they are intentionally absent from this "type-match passes" group.
    #[case(DataType::STRING, Scalar::String("\x00".into()))] // row 47
    #[case(DataType::STRING, Scalar::String("before\x00after".into()))] // row 48
    #[case(DataType::STRING, Scalar::String("a{b".into()))] // row 54
    #[case(DataType::STRING, Scalar::String("a}b".into()))] // row 55
    #[case(DataType::STRING, Scalar::String("hello world".into()))] // row 56
    #[case(DataType::STRING, Scalar::String("M\u{00FC}nchen".into()))] // row 57
    #[case(DataType::STRING, Scalar::String("\u{65E5}\u{672C}\u{8A9E}".into()))] // row 58
    #[case(DataType::STRING, Scalar::String("\u{1F3B5}\u{1F3B6}".into()))] // row 59
    #[case(DataType::STRING, Scalar::String("a<b>c|d".into()))] // row 60
    #[case(DataType::STRING, Scalar::String("a@b!c(d)".into()))] // row 61
    #[case(DataType::STRING, Scalar::String("a&b+c$d;e,f".into()))] // row 62
    #[case(DataType::STRING, Scalar::String("Serbia/srb%".into()))] // row 63
    #[case(DataType::STRING, Scalar::String("100%25".into()))] // row 64
    #[case(DataType::STRING, Scalar::String(" ".into()))] // row 67
    #[case(DataType::STRING, Scalar::String("  ".into()))] // row 68
    // BINARY rows
    #[case(DataType::BINARY, Scalar::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF]))] // row 50
    #[case(DataType::BINARY, Scalar::Binary(vec![0x48, 0x45, 0x4C, 0x4C, 0x4F]))] // row 51
    #[case(DataType::BINARY, Scalar::Binary(vec![0x00, 0xFF]))] // row 52
    #[case(DataType::BINARY, Scalar::Binary(vec![0x2F, 0x3D, 0x25]))] // row 53
    fn test_validate_types_string_binary_table_rows_return_ok(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        assert_type_ok(data_type, value);
    }

    /// Null-equivalent rows from the encoding table. Under the Delta protocol, three Scalar
    /// shapes serialize to JSON null in `partitionValues`: `Scalar::Null`, empty `Scalar::String`,
    /// and empty `Scalar::Binary`. All three are valid for every partition column type when the
    /// schema field is nullable, regardless of the `Scalar::Null` inner type.
    #[rstest]
    #[case(DataType::INTEGER, Scalar::Null(DataType::INTEGER))] // row 5
    #[case(DataType::LONG, Scalar::Null(DataType::LONG))] // row 8
    #[case(DataType::BYTE, Scalar::Null(DataType::BYTE))] // row 11
    #[case(DataType::SHORT, Scalar::Null(DataType::SHORT))] // row 14
    #[case(DataType::DOUBLE, Scalar::Null(DataType::DOUBLE))] // row 22
    #[case(DataType::FLOAT, Scalar::Null(DataType::FLOAT))] // row 27
    #[case(DataType::BOOLEAN, Scalar::Null(DataType::BOOLEAN))] // row 30
    #[case(DataType::decimal(38, 18).unwrap(), Scalar::Null(DataType::decimal(38, 18).unwrap()))] // row 34
    #[case(DataType::DATE, Scalar::Null(DataType::DATE))] // row 39
    #[case(DataType::TIMESTAMP, Scalar::Null(DataType::TIMESTAMP))] // row 43
    #[case(DataType::TIMESTAMP_NTZ, Scalar::Null(DataType::TIMESTAMP_NTZ))] // row 46
    #[case(DataType::STRING, Scalar::Null(DataType::STRING))] // row 66
    #[case(DataType::BINARY, Scalar::Null(DataType::BINARY))] // (binary NULL)
    #[case(DataType::STRING, Scalar::String(String::new()))] // row 65: empty string
    #[case(DataType::BINARY, Scalar::Binary(Vec::new()))] // row 49: empty binary
    fn test_validate_types_null_into_nullable_returns_ok(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        assert_type_ok_nullable(data_type, value);
    }

    /// Null skips the value type check even when the `Scalar::Null` inner type does not match
    /// the schema column type. This is intentional: null carries no concrete type to compare
    /// against.
    #[test]
    fn test_validate_types_null_with_mismatched_inner_type_returns_ok() {
        assert_type_ok_nullable(DataType::INTEGER, Scalar::Null(DataType::STRING));
    }

    /// A null-equivalent partition value (null scalar, empty string, or empty binary) for
    /// a non-nullable partition column is rejected
    #[rstest]
    #[case(DataType::INTEGER, Scalar::Null(DataType::INTEGER))]
    #[case(DataType::LONG, Scalar::Null(DataType::LONG))]
    #[case(DataType::STRING, Scalar::Null(DataType::STRING))]
    #[case(DataType::BINARY, Scalar::Null(DataType::BINARY))]
    #[case(DataType::BOOLEAN, Scalar::Null(DataType::BOOLEAN))]
    #[case(DataType::DATE, Scalar::Null(DataType::DATE))]
    #[case(DataType::TIMESTAMP, Scalar::Null(DataType::TIMESTAMP))]
    #[case(DataType::TIMESTAMP_NTZ, Scalar::Null(DataType::TIMESTAMP_NTZ))]
    #[case(DataType::decimal(10, 2).unwrap(), Scalar::Null(DataType::decimal(10, 2).unwrap()))]
    // Null with mismatched inner type is also rejected the schema's nullability is the
    // only thing checked for null scalars.
    #[case(DataType::INTEGER, Scalar::Null(DataType::STRING))]
    // Empty string and empty binary serialize to JSON null per the Delta protocol; they
    // must be rejected for NOT NULL partition columns alongside `Scalar::Null` so a
    // serialization-equivalent value cannot bypass the nullability check.
    #[case(DataType::STRING, Scalar::String(String::new()))]
    #[case(DataType::BINARY, Scalar::Binary(Vec::new()))]
    fn test_validate_types_null_into_non_nullable_returns_error(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        let schema = schema! { not_null "p": (data_type) };
        let values = HashMap::from([("p".to_string(), value)]);
        let error = validate_types(&schema, &values).unwrap_err();
        let crate::Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_NOT_NULL_CONSTRAINT_VIOLATED");
        assert_eq!(error.sql_state(), Some("23502"));
        assert_eq!(error.parameters()[0].name(), "columnName");
        assert_eq!(error.parameters()[0].value(), "p");
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    /// Type mismatch: every non-null Scalar variant against the wrong schema type.
    #[rstest]
    #[case(DataType::STRING, Scalar::Integer(1))]
    #[case(DataType::INTEGER, Scalar::String("x".into()))]
    #[case(DataType::INTEGER, Scalar::Long(1))]
    #[case(DataType::LONG, Scalar::Integer(1))]
    #[case(DataType::DOUBLE, Scalar::Float(1.0))]
    #[case(DataType::FLOAT, Scalar::Double(1.0))]
    #[case(DataType::DATE, Scalar::Timestamp(0))]
    #[case(DataType::TIMESTAMP, Scalar::TimestampNtz(0))]
    #[case(DataType::STRING, Scalar::Binary(vec![0x41]))]
    #[case(DataType::BINARY, Scalar::String("A".into()))]
    #[case(DataType::BOOLEAN, Scalar::Integer(1))]
    fn test_validate_types_mismatch_returns_error(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        let err = assert_type_err(data_type, value);
        assert!(err.contains("p"), "{err}");
    }

    fn assert_interval_qualifier_matches_schema(
        schema_type: DataType,
        value: Scalar,
        qualifiers_match: bool,
    ) {
        let schema = schema! { not_null "p": (schema_type) };
        let values = HashMap::from([("p".to_string(), value)]);
        let result = validate_types(&schema, &values);
        if qualifiers_match {
            result.unwrap();
        } else {
            assert!(matches!(
                result,
                Err(crate::Error::Kernel(source))
                    if matches!(source.without_backtrace(), KernelError::InvalidPartitionValues(_))
            ));
        }
    }

    #[rstest]
    fn test_validate_types_year_month_qualifier_matches_schema(
        #[values(
            IntervalYearToMonthType::IntervalYear,
            IntervalYearToMonthType::IntervalMonth,
            IntervalYearToMonthType::IntervalYearToMonth
        )]
        schema_qualifier: IntervalYearToMonthType,
        #[values(
            IntervalYearToMonthType::IntervalYear,
            IntervalYearToMonthType::IntervalMonth,
            IntervalYearToMonthType::IntervalYearToMonth
        )]
        value_qualifier: IntervalYearToMonthType,
    ) {
        assert_interval_qualifier_matches_schema(
            DataType::interval_year_month(schema_qualifier),
            Scalar::interval_year_month(24, value_qualifier).unwrap(),
            schema_qualifier == value_qualifier,
        );
    }

    #[rstest]
    fn test_validate_types_day_time_qualifier_matches_schema(
        #[values(
            IntervalDayToSecondType::IntervalDay,
            IntervalDayToSecondType::IntervalHour,
            IntervalDayToSecondType::IntervalMinute,
            IntervalDayToSecondType::IntervalSecond,
            IntervalDayToSecondType::IntervalDayToHour,
            IntervalDayToSecondType::IntervalDayToMinute,
            IntervalDayToSecondType::IntervalDayToSecond,
            IntervalDayToSecondType::IntervalHourToMinute,
            IntervalDayToSecondType::IntervalHourToSecond,
            IntervalDayToSecondType::IntervalMinuteToSecond
        )]
        schema_qualifier: IntervalDayToSecondType,
        #[values(
            IntervalDayToSecondType::IntervalDay,
            IntervalDayToSecondType::IntervalHour,
            IntervalDayToSecondType::IntervalMinute,
            IntervalDayToSecondType::IntervalSecond,
            IntervalDayToSecondType::IntervalDayToHour,
            IntervalDayToSecondType::IntervalDayToMinute,
            IntervalDayToSecondType::IntervalDayToSecond,
            IntervalDayToSecondType::IntervalHourToMinute,
            IntervalDayToSecondType::IntervalHourToSecond,
            IntervalDayToSecondType::IntervalMinuteToSecond
        )]
        value_qualifier: IntervalDayToSecondType,
    ) {
        assert_interval_qualifier_matches_schema(
            DataType::interval_day_time(schema_qualifier),
            Scalar::interval_day_time(86_400_000_000, value_qualifier).unwrap(),
            schema_qualifier == value_qualifier,
        );
    }

    /// Complex types (struct, array, map) are rejected as partition column types.
    #[rstest]
    #[case(
        DataType::from(schema! { not_null "x": INTEGER }),
        Scalar::Null(DataType::STRING)
    )]
    #[case(
        DataType::from(ArrayType::new(DataType::INTEGER, false)),
        Scalar::Null(DataType::STRING)
    )]
    #[case(
        DataType::from(MapType::new(DataType::STRING, DataType::INTEGER, false)),
        Scalar::Null(DataType::STRING)
    )]
    fn test_validate_types_complex_type_returns_error(
        #[case] data_type: DataType,
        #[case] value: Scalar,
    ) {
        let schema = schema! { not_null "p": (data_type.clone()) };
        let values = HashMap::from([("p".to_string(), value)]);
        let error = validate_types(&schema, &values).unwrap_err();
        let crate::Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_INVALID_PARTITION_COLUMN_TYPE");
        assert_eq!(error.sql_state(), Some("42996"));
        assert_eq!(error.parameters()[0].value(), "p");
        assert_eq!(error.parameters()[1].value(), data_type.to_string());
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    #[test]
    fn test_validate_types_column_not_in_schema_returns_error() {
        let schema = schema! { not_null "year": INTEGER };
        let values = HashMap::from([("nonexistent".to_string(), Scalar::Integer(42))]);
        let result = validate_types(&schema, &values);
        assert!(result.is_err());
        let crate::Error::Delta(error) = result.unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_PARTITION_COLUMN_NOT_FOUND");
        assert_eq!(error.sql_state(), Some("42703"));
        assert_eq!(error.parameters()[0].value(), "nonexistent");
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    #[rstest]
    fn partition_binding_missing_schema_column_returns_delta_error(
        #[values(false, true)] physical_keys: bool,
    ) {
        // GIVEN: a declared partition column absent from the logical schema.
        let schema = schema! { not_null "id": INTEGER };
        let columns = ["missing".to_string()];
        let values = HashMap::from([("missing".to_string(), Scalar::Integer(42))]);
        // WHEN: either logical or physical keys are bound.
        let result = if physical_keys {
            validate_physical_partition_values(&columns, &schema, ColumnMappingMode::None, values)
        } else {
            validate_partition_values(&columns, &schema, values)
        };
        // THEN: both entry points expose the missing logical name, schema, and original cause.
        let crate::Error::Delta(error) = result.unwrap_err() else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_PARTITION_COLUMN_NOT_FOUND");
        assert_eq!(
            error
                .parameters()
                .iter()
                .map(|p| (p.name(), p.value()))
                .collect::<Vec<_>>(),
            [
                ("columnName", "missing"),
                ("schemaMap", schema.to_string().as_str())
            ]
        );
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::InvalidPartitionValues(_)
        ));
    }

    /// validate_partition_values normalizes keys to schema case and type-checks in one call.
    #[test]
    fn test_validate_partition_values_with_case_mismatch_succeeds() {
        let partition_cols = vec!["Year".to_string(), "Region".to_string()];
        let schema = schema! {
            not_null "id": INTEGER,
            not_null "Year": INTEGER,
            nullable "Region": STRING,
        };
        let values = HashMap::from([
            ("YEAR".to_string(), Scalar::Integer(2024)),
            ("region".to_string(), Scalar::String("US".into())),
        ]);
        let result = validate_partition_values(&partition_cols, &schema, values).unwrap();
        assert_eq!(result.get("Year"), Some(&Scalar::Integer(2024)));
        assert_eq!(result.get("Region"), Some(&Scalar::String("US".into())));
    }
}
