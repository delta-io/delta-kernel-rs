//! Provides utilities to perform comparisons between a [`Schema`]s. The api used to check schema
//! compatibility is [`can_read_as`] that is exposed through the [`SchemaComparison`] trait.
//!
//! # Examples
//!  ```rust, ignore
//!  # use delta_kernel::schema::StructType;
//!  # use delta_kernel::schema::StructField;
//!  # use delta_kernel::schema::DataType;
//!  let schema = StructType::try_new([
//!     StructField::not_null("id", DataType::LONG),
//!     StructField::nullable("value", DataType::STRING),
//!  ])?;
//!  let read_schema = StructType::try_new([
//!     StructField::nullable("id", DataType::LONG),
//!     StructField::nullable("value", DataType::STRING),
//!     StructField::nullable("year", DataType::INTEGER),
//!  ])?;
//!  // Schemas are compatible since the `read_schema` adds a nullable column `year`
//!  assert!(schema.can_read_as(&read_schema).is_ok());
//!  ````
//!
//! [`Schema`]: crate::schema::Schema
use std::collections::{HashMap, HashSet};

use super::{DataType, StructField, StructType};
use crate::utils::require;

/// Whether two schemas are equal including field metadata, with fields in the same order at every
/// nesting level. [`StructType`] equality compares fields by name, so it ignores their order.
pub(crate) fn schemas_identical(left: &StructType, right: &StructType) -> bool {
    std::ptr::eq(left, right) || (left == right && structs_equal_ignoring_metadata(left, right))
}

impl StructType {
    /// Compares ordered schema fields recursively, ignoring field metadata.
    pub(crate) fn equals_ignoring_metadata(&self, other: &StructType) -> bool {
        structs_equal_ignoring_metadata(self, other)
    }
}

/// Compares field names, nullability, and ordered types, ignoring field metadata recursively.
pub(crate) fn fields_equal_ignoring_metadata(left: &StructField, right: &StructField) -> bool {
    left.name() == right.name()
        && left.is_nullable() == right.is_nullable()
        && data_types_equal_ignoring_metadata(left.data_type(), right.data_type())
}

/// Compares types recursively, ignoring struct-field metadata.
///
/// Field order, names, nullability, and type identity must match, including the distinction between
/// structs, FILE, and Variant. UDT annotations must match; metadata within their SQL types is
/// ignored.
pub(crate) fn data_types_equal_ignoring_metadata(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Struct(left), DataType::Struct(right))
        | (DataType::Variant(left), DataType::Variant(right))
        | (DataType::File(left), DataType::File(right)) => left.equals_ignoring_metadata(right),
        (DataType::Array(left), DataType::Array(right)) => {
            left.contains_null() == right.contains_null()
                && data_types_equal_ignoring_metadata(left.element_type(), right.element_type())
        }
        (DataType::Map(left), DataType::Map(right)) => {
            left.value_contains_null() == right.value_contains_null()
                && data_types_equal_ignoring_metadata(left.key_type(), right.key_type())
                && data_types_equal_ignoring_metadata(left.value_type(), right.value_type())
        }
        #[cfg(feature = "udt-in-dev")]
        (DataType::UserDefined(left), DataType::UserDefined(right)) => {
            left.annotation() == right.annotation()
                && data_types_equal_ignoring_metadata(left.sql_type(), right.sql_type())
        }
        _ => left == right,
    }
}

/// The nullability flag of a schema's field. This can be compared with a read schema field's
/// nullability flag using [`Nullable::can_read_as`].
#[derive(Clone, Copy)]
pub(crate) struct Nullable(bool);

/// Represents the ways a schema comparison can fail.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("The nullability was tightened for a field")]
    NullabilityTightening,
    #[error("Field names do not match")]
    FieldNameMismatch,
    #[error("Schema is invalid")]
    InvalidSchema,
    #[error("The read schema is missing a column present in the schema")]
    MissingColumn,
    #[error("Read schema has a non-nullable column that is not present in the schema")]
    NewNonNullableColumn,
    #[error("Types for two schema fields did not match")]
    TypeMismatch,
}

/// A [`std::result::Result`] that has the schema comparison [`Error`] as the error variant.
pub(crate) type SchemaComparisonResult = Result<(), Error>;

/// Checks whether data described by a source schema can be read using a target schema.
///
/// Use this directional check when nullable additions or relaxed nullability are acceptable.
/// Use ordinary equality when the complete logical schemas, including UDT annotations, must match.
/// These methods validate compatibility; they do not convert data or modify either schema.
pub(crate) trait SchemaComparison {
    /// Returns `Ok(())` when `self` can be read as `read_type`, allowing supported type widening.
    /// Returns a comparison error for incompatible fields or types. UDTs require exact equality
    /// of both the complete physical type and annotations.
    fn can_read_as(&self, read_type: &Self) -> SchemaComparisonResult {
        self.can_read_as_internal(read_type, true)
    }

    /// Returns `Ok(())` when `self` can be read as `read_type` without type widening.
    /// Nullable additions and relaxed nullability are allowed. UDTs require exact equality,
    /// including annotations; incompatible schemas return an error.
    fn can_read_as_without_type_widening(&self, read_type: &Self) -> SchemaComparisonResult {
        self.can_read_as_internal(read_type, false)
    }

    /// Implements recursive compatibility with the caller's `allow_type_widening` policy.
    /// Callers use the wrapper methods to select that policy; implementations propagate it to
    /// nested comparisons and return an error when `self` cannot be read as `read_type`.
    fn can_read_as_internal(
        &self,
        read_type: &Self,
        allow_type_widening: bool,
    ) -> SchemaComparisonResult;
}

impl SchemaComparison for Nullable {
    /// Represents a nullability comparison between two schemas' fields. Returns true if the
    /// read nullability is the same or wider than the nullability of self.
    fn can_read_as_internal(
        &self,
        read_nullable: &Nullable,
        _allow_type_widening: bool,
    ) -> SchemaComparisonResult {
        // The case to avoid is when the column is nullable, but the read schema specifies the
        // column as non-nullable. So we avoid the case where !read_nullable && nullable
        // Hence we check that !(!read_nullable && existing_nullable)
        // == read_nullable || !existing_nullable
        require!(read_nullable.0 || !self.0, Error::NullabilityTightening);
        Ok(())
    }
}

impl SchemaComparison for StructField {
    /// Returns `Ok` if this [`StructField`] can be read as `read_field`. Three requirements must
    /// be satisfied:
    ///     1. The read schema field mustn't be non-nullable if this [`StructField`] is nullable.
    ///     2. The both this field and `read_field` must have the same name.
    ///     3. You can read this data type as the `read_field`'s data type.
    fn can_read_as_internal(
        &self,
        read_field: &Self,
        allow_type_widening: bool,
    ) -> SchemaComparisonResult {
        Nullable(self.nullable)
            .can_read_as_internal(&Nullable(read_field.nullable), allow_type_widening)?;
        require!(self.name() == read_field.name(), Error::FieldNameMismatch);
        self.data_type()
            .can_read_as_internal(read_field.data_type(), allow_type_widening)?;
        Ok(())
    }
}
impl SchemaComparison for StructType {
    /// Returns `Ok` if this [`StructType`] can be read as `read_type`. This is the case when:
    ///     1. The set of fields in this struct type are a subset of the `read_type`.
    ///     2. For each field in this struct, you can read it as the `read_type`'s field. See
    ///        [`StructField::can_read_as`].
    ///     3. If a field in `read_type` is not present in this struct, then it must be nullable.
    ///     4. Both [`StructTypes`] must be valid schemas. No two fields of a struct may share a
    ///        name that only differs by case.
    fn can_read_as_internal(
        &self,
        read_type: &Self,
        allow_type_widening: bool,
    ) -> SchemaComparisonResult {
        let lowercase_field_map: HashMap<String, &StructField> = self
            .fields
            .iter()
            .map(|(name, field)| (name.to_lowercase(), field.as_ref()))
            .collect();
        require!(
            lowercase_field_map.len() == self.fields.len(),
            Error::InvalidSchema
        );

        let lowercase_read_field_names: HashSet<String> =
            read_type.fields.keys().map(|x| x.to_lowercase()).collect();
        require!(
            lowercase_read_field_names.len() == read_type.fields.len(),
            Error::InvalidSchema
        );

        // Check that the field names are a subset of the read fields.
        if lowercase_field_map
            .keys()
            .any(|name| !lowercase_read_field_names.contains(name))
        {
            return Err(Error::MissingColumn);
        }
        for read_field in read_type.fields() {
            match lowercase_field_map.get(&read_field.name().to_lowercase()) {
                Some(existing_field) => {
                    existing_field.can_read_as_internal(read_field, allow_type_widening)?
                }
                None => {
                    // Note: Delta spark does not perform the following check. Hence it ignores
                    // non-null fields that exist in the read schema that aren't in this schema.
                    require!(read_field.is_nullable(), Error::NewNonNullableColumn);
                }
            }
        }
        Ok(())
    }
}

impl SchemaComparison for DataType {
    /// Returns `Ok` if this [`DataType`] can be read as `read_type`. This is the case when:
    ///     1. The data types are the same, OR the source type can be widened to the target type
    ///        (see [`PrimitiveType::can_widen_to`])
    ///     2. For complex data types, the nested types must be compatible as defined by
    ///        [`SchemaComparison`]
    ///     3. For array data types, the nullability may not be tightened in the `read_type`. See
    ///        [`Nullable::can_read_as`]
    ///
    /// UDTs require identical complete physical types and annotations, even when
    /// `allow_type_widening` is enabled.
    ///
    /// [`PrimitiveType::can_widen_to`]: super::PrimitiveType::can_widen_to
    fn can_read_as_internal(
        &self,
        read_type: &Self,
        allow_type_widening: bool,
    ) -> SchemaComparisonResult {
        match (self, read_type) {
            (Self::Array(self_array), Self::Array(read_array)) => {
                Nullable(self_array.contains_null()).can_read_as_internal(
                    &Nullable(read_array.contains_null()),
                    allow_type_widening,
                )?;
                self_array
                    .element_type()
                    .can_read_as_internal(read_array.element_type(), allow_type_widening)?;
            }
            (Self::Struct(self_struct), Self::Struct(read_struct)) => {
                self_struct.can_read_as_internal(read_struct, allow_type_widening)?
            }
            (Self::Map(self_map), Self::Map(read_map)) => {
                Nullable(self_map.value_contains_null()).can_read_as_internal(
                    &Nullable(read_map.value_contains_null()),
                    allow_type_widening,
                )?;
                self_map
                    .key_type()
                    .can_read_as_internal(read_map.key_type(), allow_type_widening)?;
                self_map
                    .value_type()
                    .can_read_as_internal(read_map.value_type(), allow_type_widening)?;
            }
            // Exact match, including UDT annotations.
            (a, b) if a == b => {}
            // Type widening: smaller primitive types can be read as larger ones
            (Self::Primitive(a), Self::Primitive(b))
                if allow_type_widening && a.can_widen_to(b) => {}
            // Any other type change is incompatible
            _ => return Err(Error::TypeMismatch),
        };
        Ok(())
    }
}

/// Compares struct fields in order by name, nullability, and type, ignoring field metadata
/// recursively.
fn structs_equal_ignoring_metadata(left: &StructType, right: &StructType) -> bool {
    left.num_fields() == right.num_fields()
        && left
            .fields()
            .zip(right.fields())
            .all(|(left, right)| fields_equal_ignoring_metadata(left, right))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::schema::compare::{
        Error, SchemaComparison, SchemaComparisonResult, schemas_identical,
    };
    use crate::schema::{
        ArrayType, CheckpointFieldKind, DataType, MapType, PrimitiveType, StructField, schema,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ComparisonMode {
        AllowTypeWidening,
        ForbidTypeWidening,
    }

    impl ComparisonMode {
        fn can_read_as<T: SchemaComparison>(
            self,
            existing: &T,
            read: &T,
        ) -> SchemaComparisonResult {
            match self {
                Self::AllowTypeWidening => existing.can_read_as(read),
                Self::ForbidTypeWidening => existing.can_read_as_without_type_widening(read),
            }
        }

        fn allows_type_widening(self) -> bool {
            self == Self::AllowTypeWidening
        }
    }

    #[test]
    fn can_read_is_reflexive() {
        let schema = schema! {
            not_null "id": LONG,
            not_null "map": {
                { not_null "id": LONG, not_null "name": STRING }
                    => nullable { nullable "age": INTEGER }
            },
            not_null "array": [ not_null TIMESTAMP ],
            not_null "nested_struct": { not_null "name": STRING, nullable "age": INTEGER },
        };

        assert!(schema.can_read_as(&schema).is_ok());
    }
    #[rstest]
    fn add_nullable_column_to_map_key_and_value(
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        let existing_schema = schema! {
            not_null "map": {
                { not_null "id": LONG, nullable "name": STRING }
                    => not_null { not_null "age": INTEGER }
            },
        };

        let read_schema = schema! {
            not_null "map": {
                { not_null "id": LONG, nullable "name": STRING, nullable "location": STRING }
                    => not_null { nullable "age": INTEGER, nullable "years_of_experience": INTEGER }
            },
        };

        assert!(mode.can_read_as(&existing_schema, &read_schema).is_ok());
    }
    #[test]
    fn map_value_becomes_non_nullable_fails() {
        let existing_schema = schema! {
            not_null "map": {
                { not_null "id": LONG, not_null "name": STRING } => not_null { nullable "age": INTEGER }
            },
        };

        let read_schema = schema! {
            not_null "map": {
                { not_null "id": LONG, not_null "name": STRING } => not_null { not_null "age": INTEGER }
            },
        };

        assert!(matches!(
            existing_schema.can_read_as(&read_schema),
            Err(Error::NullabilityTightening)
        ));
    }
    #[test]
    fn different_field_name_case_fails() {
        // names differing only in case are not the same
        let existing_schema = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        let read_schema = schema! {
            not_null "Id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        assert!(matches!(
            existing_schema.can_read_as(&read_schema),
            Err(Error::FieldNameMismatch)
        ));
    }
    #[test]
    fn different_type_fails() {
        let existing_schema = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        let read_schema = schema! {
            not_null "id": INTEGER,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        assert!(matches!(
            existing_schema.can_read_as(&read_schema),
            Err(Error::TypeMismatch)
        ));
    }
    #[test]
    fn set_nullable_to_true() {
        let existing_schema = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        let read_schema = schema! {
            not_null "id": LONG,
            nullable "name": STRING,
            nullable "age": INTEGER,
        };
        assert!(existing_schema.can_read_as(&read_schema).is_ok());
    }
    #[test]
    fn set_nullable_to_false_fails() {
        let existing_schema = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        let read_schema = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            not_null "age": INTEGER,
        };
        assert!(matches!(
            existing_schema.can_read_as(&read_schema),
            Err(Error::NullabilityTightening)
        ));
    }
    #[test]
    fn differ_by_nullable_column() {
        let a = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };

        let b = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
            nullable "location": STRING,
        };

        // Read `a` as `b`. `b` adds a new nullable column. This is compatible with `a`'s schema.
        assert!(a.can_read_as(&b).is_ok());

        // Read `b` as `a`. `a` is missing a column that is present in `b`.
        assert!(matches!(b.can_read_as(&a), Err(Error::MissingColumn)));
    }
    #[rstest]
    fn differ_by_non_nullable_column(
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        let a = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
        };

        let b = schema! {
            not_null "id": LONG,
            not_null "name": STRING,
            nullable "age": INTEGER,
            not_null "location": STRING,
        };

        // Read `a` as `b`. `b` has an extra non-nullable column.
        assert!(matches!(
            mode.can_read_as(&a, &b),
            Err(Error::NewNonNullableColumn)
        ));

        // Read `b` as `a`. `a` is missing a column that is present in `b`.
        assert!(matches!(
            mode.can_read_as(&b, &a),
            Err(Error::MissingColumn)
        ));
    }

    #[test]
    fn duplicate_field_modulo_case() {
        let existing_schema = schema! {
            (StructField::not_null("id", DataType::LONG)),
            (StructField::not_null("Id", DataType::LONG)),
            not_null "name": STRING,
            nullable "age": INTEGER,
        };

        let read_schema = schema! {
            (StructField::not_null("id", DataType::LONG)),
            (StructField::not_null("Id", DataType::LONG)),
            not_null "name": STRING,
            nullable "age": INTEGER,
        };
        assert!(matches!(
            existing_schema.can_read_as(&read_schema),
            Err(Error::InvalidSchema)
        ));

        // Checks in the inverse order
        assert!(matches!(
            read_schema.can_read_as(&existing_schema),
            Err(Error::InvalidSchema)
        ));
    }

    #[rstest]
    #[case::byte_to_short(DataType::BYTE, DataType::SHORT)]
    #[case::byte_to_integer(DataType::BYTE, DataType::INTEGER)]
    #[case::byte_to_long(DataType::BYTE, DataType::LONG)]
    #[case::short_to_integer(DataType::SHORT, DataType::INTEGER)]
    #[case::short_to_long(DataType::SHORT, DataType::LONG)]
    #[case::integer_to_long(DataType::INTEGER, DataType::LONG)]
    #[case::float_to_double(DataType::FLOAT, DataType::DOUBLE)]
    #[case::timestamp_to_timestamp_ntz(DataType::TIMESTAMP, DataType::TIMESTAMP_NTZ)]
    #[case::timestamp_ntz_to_timestamp(DataType::TIMESTAMP_NTZ, DataType::TIMESTAMP)]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_nanos_to_timestamp_nanos_ntz(
            DataType::TIMESTAMP_NANOS,
            DataType::TIMESTAMP_NANOS_NTZ
        )
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_nanos_ntz_to_timestamp_nanos(
            DataType::TIMESTAMP_NANOS_NTZ,
            DataType::TIMESTAMP_NANOS
        )
    )]
    fn primitive_type_widening(
        #[case] source: DataType,
        #[case] target: DataType,
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        assert_eq!(
            mode.can_read_as(&source, &target).is_ok(),
            mode.allows_type_widening()
        );
    }

    #[rstest]
    #[case::long_to_integer(DataType::LONG, DataType::INTEGER)]
    #[case::integer_to_short(DataType::INTEGER, DataType::SHORT)]
    #[case::short_to_byte(DataType::SHORT, DataType::BYTE)]
    #[case::double_to_float(DataType::DOUBLE, DataType::FLOAT)]
    fn primitive_type_narrowing_is_rejected(
        #[case] source: DataType,
        #[case] target: DataType,
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        assert!(matches!(
            mode.can_read_as(&source, &target),
            Err(Error::TypeMismatch)
        ));
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[rstest]
    #[case::timestamp_to_nanos(DataType::TIMESTAMP, DataType::TIMESTAMP_NANOS)]
    #[case::nanos_to_timestamp(DataType::TIMESTAMP_NANOS, DataType::TIMESTAMP)]
    #[case::timestamp_ntz_to_nanos_ntz(DataType::TIMESTAMP_NTZ, DataType::TIMESTAMP_NANOS_NTZ)]
    #[case::nanos_ntz_to_timestamp_ntz(DataType::TIMESTAMP_NANOS_NTZ, DataType::TIMESTAMP_NTZ)]
    #[case::timestamp_to_nanos_ntz(DataType::TIMESTAMP, DataType::TIMESTAMP_NANOS_NTZ)]
    #[case::nanos_to_timestamp_ntz(DataType::TIMESTAMP_NANOS, DataType::TIMESTAMP_NTZ)]
    fn timestamp_precision_change_is_rejected(
        #[case] source: DataType,
        #[case] target: DataType,
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        assert!(matches!(
            mode.can_read_as(&source, &target),
            Err(Error::TypeMismatch)
        ));
    }

    #[rstest]
    // Physical type reinterpretation (not general widening -- can_read_as rejects these)
    #[case::integer_to_date(PrimitiveType::Integer, PrimitiveType::Date, true)]
    #[case::long_to_timestamp(PrimitiveType::Long, PrimitiveType::Timestamp, true)]
    #[case::long_to_timestamp_ntz(PrimitiveType::Long, PrimitiveType::TimestampNtz, true)]
    // Reverse (narrowing) is rejected
    #[case::date_to_integer(PrimitiveType::Date, PrimitiveType::Integer, false)]
    #[case::timestamp_to_long(PrimitiveType::Timestamp, PrimitiveType::Long, false)]
    #[case::timestamp_ntz_to_long(PrimitiveType::TimestampNtz, PrimitiveType::Long, false)]
    // Cross-type combinations are rejected
    #[case::long_to_date(PrimitiveType::Long, PrimitiveType::Date, false)]
    #[case::integer_to_timestamp(PrimitiveType::Integer, PrimitiveType::Timestamp, false)]
    #[case::integer_to_timestamp_ntz(PrimitiveType::Integer, PrimitiveType::TimestampNtz, false)]
    #[case::byte_to_date(PrimitiveType::Byte, PrimitiveType::Date, false)]
    // Identity
    #[case::date_identity(PrimitiveType::Date, PrimitiveType::Date, true)]
    #[case::timestamp_identity(PrimitiveType::Timestamp, PrimitiveType::Timestamp, true)]
    #[case::long_identity(PrimitiveType::Long, PrimitiveType::Long, true)]
    // Widening (superset of can_widen_to)
    #[case::byte_to_long(PrimitiveType::Byte, PrimitiveType::Long, true)]
    #[case::short_to_integer(PrimitiveType::Short, PrimitiveType::Integer, true)]
    #[case::float_to_double(PrimitiveType::Float, PrimitiveType::Double, true)]
    #[case::timestamp_to_ntz(PrimitiveType::Timestamp, PrimitiveType::TimestampNtz, true)]
    #[case::ntz_to_timestamp(PrimitiveType::TimestampNtz, PrimitiveType::Timestamp, true)]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_nanos_to_nanos_ntz(
            PrimitiveType::TimestampNanos,
            PrimitiveType::TimestampNanosNtz,
            true
        )
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_nanos_ntz_to_nanos(
            PrimitiveType::TimestampNanosNtz,
            PrimitiveType::TimestampNanos,
            true
        )
    )]
    // Nanosecond (or INT96) checkpoint values can back microsecond stats, but microsecond values
    // can't back nanosecond stats
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_to_nanos(PrimitiveType::Timestamp, PrimitiveType::TimestampNanos, false)
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::timestamp_ntz_to_nanos_ntz(
            PrimitiveType::TimestampNtz,
            PrimitiveType::TimestampNanosNtz,
            false
        )
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_to_timestamp(PrimitiveType::TimestampNanos, PrimitiveType::Timestamp, true)
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_to_timestamp_ntz(
            PrimitiveType::TimestampNanos,
            PrimitiveType::TimestampNtz,
            true
        )
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_ntz_to_timestamp(
            PrimitiveType::TimestampNanosNtz,
            PrimitiveType::Timestamp,
            true
        )
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_ntz_to_timestamp_ntz(
            PrimitiveType::TimestampNanosNtz,
            PrimitiveType::TimestampNtz,
            true
        )
    )]
    // Long not reinterpretable as nanosecond timestamp
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::long_to_nanos(PrimitiveType::Long, PrimitiveType::TimestampNanos, false)
    )]
    fn stats_type_compatibility(
        #[case] source: PrimitiveType,
        #[case] target: PrimitiveType,
        #[case] expected: bool,
        #[values(CheckpointFieldKind::Stats, CheckpointFieldKind::PartitionValues)]
        kind: CheckpointFieldKind,
    ) {
        assert_eq!(
            source.is_stats_type_compatible_with(&target, kind),
            expected,
            "{source:?} -> {target:?} should be {expected}"
        );
    }

    #[rstest]
    fn type_widening_in_struct(
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        let source = schema! {
            not_null "id": INTEGER,
            nullable "value": FLOAT,
        };
        let target = schema! {
            not_null "id": LONG,
            nullable "value": DOUBLE,
        };

        assert_eq!(
            mode.can_read_as(&source, &target).is_ok(),
            mode.allows_type_widening()
        );

        assert!(matches!(
            mode.can_read_as(&target, &source),
            Err(Error::TypeMismatch)
        ));
    }

    #[rstest]
    #[case::array(
        DataType::from(ArrayType::new(DataType::INTEGER, false)),
        DataType::from(ArrayType::new(DataType::LONG, false))
    )]
    #[case::map_key(
        DataType::from(MapType::new(DataType::INTEGER, DataType::STRING, false)),
        DataType::from(MapType::new(DataType::LONG, DataType::STRING, false))
    )]
    #[case::map_value(
        DataType::from(MapType::new(DataType::STRING, DataType::INTEGER, false)),
        DataType::from(MapType::new(DataType::STRING, DataType::LONG, false))
    )]
    fn type_widening_in_complex_types(
        #[case] source: DataType,
        #[case] target: DataType,
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        let result = mode.can_read_as(&source, &target);
        match mode {
            ComparisonMode::AllowTypeWidening => assert!(result.is_ok()),
            ComparisonMode::ForbidTypeWidening => {
                assert!(matches!(result, Err(Error::TypeMismatch)))
            }
        }
    }

    #[rstest]
    fn incompatible_type_change(
        #[values(ComparisonMode::AllowTypeWidening, ComparisonMode::ForbidTypeWidening)]
        mode: ComparisonMode,
    ) {
        // Cannot change between incompatible types
        assert!(matches!(
            mode.can_read_as(&DataType::STRING, &DataType::INTEGER),
            Err(Error::TypeMismatch)
        ));
        assert!(matches!(
            mode.can_read_as(&DataType::INTEGER, &DataType::STRING),
            Err(Error::TypeMismatch)
        ));
        assert!(matches!(
            mode.can_read_as(&DataType::BOOLEAN, &DataType::INTEGER),
            Err(Error::TypeMismatch)
        ));
    }

    #[rstest]
    #[case::same(
        schema! { nullable "a": LONG, nullable "s": { nullable "x": LONG, nullable "y": LONG } },
        true, true
    )]
    #[case::reordered(
        schema! { nullable "s": { nullable "x": LONG, nullable "y": LONG }, nullable "a": LONG },
        false, false
    )]
    #[case::reordered_nested(
        schema! { nullable "a": LONG, nullable "s": { nullable "y": LONG, nullable "x": LONG } },
        false, false
    )]
    #[case::different_metadata(
        crate::schema::StructType::try_new([
            StructField::nullable("a", DataType::LONG).with_metadata([("k", "v")]),
            StructField::nullable("s", schema! { nullable "x": LONG, nullable "y": LONG }),
        ]).unwrap(),
        false, true
    )]
    fn schema_comparison_checks_field_order_and_metadata(
        #[case] other: crate::schema::StructType,
        #[case] expected: bool,
        #[case] expected_ignoring_metadata: bool,
    ) {
        let schema = schema! {
            nullable "a": LONG,
            nullable "s": { nullable "x": LONG, nullable "y": LONG },
        };
        assert_eq!(schemas_identical(&schema, &other), expected);
        assert_eq!(
            schema.equals_ignoring_metadata(&other),
            expected_ignoring_metadata
        );
    }
}
