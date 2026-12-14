//! C-compatible type descriptors used by FFI callbacks and typed-null APIs.

use delta_kernel::KernelResult;
use delta_kernel::schema::{DataType, PrimitiveType};

/// C-compatible descriptor for data types passed across FFI boundaries without a full schema.
///
/// It is used by typed-null and clustering-column APIs. `Decimal` carries precision and scale.
/// `NonPrimitive` marks types that need a schema visitor or opaque expression for their full
/// structure. In C, this is a tagged union and only the payload selected by the tag is active.
///
/// Variant order, tag values, and payload layout are part of the C ABI. Changing them is a breaking
/// change.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FfiTypeDescriptor {
    /// Boolean type.
    Boolean,
    /// Byte type (8-bit signed integer).
    Byte,
    /// Short type (16-bit signed integer).
    Short,
    /// Integer type (32-bit signed integer).
    Integer,
    /// Long type (64-bit signed integer).
    Long,
    /// Float type (32-bit IEEE 754).
    Float,
    /// Double type (64-bit IEEE 754).
    Double,
    /// String type.
    String,
    /// Binary type.
    Binary,
    /// Date type (days since epoch).
    Date,
    /// Timestamp type (microseconds since epoch, UTC-adjusted).
    Timestamp,
    /// Timestamp without time zone type (microseconds since epoch).
    TimestampNtz,
    /// Decimal type with its precision and scale.
    Decimal { precision: u8, scale: u8 },
    /// Year-month interval type.
    IntervalYearMonth,
    /// Day-time interval type.
    IntervalDayTime,
    /// A type this descriptor cannot reconstruct, such as a struct, array, map, variant, void,
    /// geometry, or geography.
    NonPrimitive,
    // Not gated on `nanosecond-timestamps`, so these discriminants stay reserved and the C enum
    // is identical with or without the feature. Without it, reconstructing a type from these
    // descriptors returns an error.
    /// EXPERIMENTAL. Timestamp type (nanoseconds since epoch, UTC-adjusted).
    TimestampNanos,
    /// EXPERIMENTAL. Timestamp without time zone type (nanoseconds since epoch).
    TimestampNanosNtz,
}

impl FfiTypeDescriptor {
    /// Convert a [`DataType`] to its C-compatible descriptor.
    pub(crate) fn from_data_type(data_type: &DataType) -> Self {
        match data_type {
            DataType::Primitive(primitive) => match primitive {
                PrimitiveType::Boolean => Self::Boolean,
                PrimitiveType::Byte => Self::Byte,
                PrimitiveType::Short => Self::Short,
                PrimitiveType::Integer => Self::Integer,
                PrimitiveType::Long => Self::Long,
                PrimitiveType::Float => Self::Float,
                PrimitiveType::Double => Self::Double,
                PrimitiveType::String => Self::String,
                PrimitiveType::Binary => Self::Binary,
                PrimitiveType::Date => Self::Date,
                PrimitiveType::Timestamp => Self::Timestamp,
                PrimitiveType::TimestampNtz => Self::TimestampNtz,
                #[cfg(feature = "nanosecond-timestamps")]
                PrimitiveType::TimestampNanos => Self::TimestampNanos,
                #[cfg(feature = "nanosecond-timestamps")]
                PrimitiveType::TimestampNanosNtz => Self::TimestampNanosNtz,
                PrimitiveType::IntervalYearMonth(_) => Self::IntervalYearMonth,
                PrimitiveType::IntervalDayTime(_) => Self::IntervalDayTime,
                PrimitiveType::Decimal(decimal) => Self::Decimal {
                    precision: decimal.precision(),
                    scale: decimal.scale(),
                },
                PrimitiveType::Void => Self::NonPrimitive,
                #[cfg(feature = "geo-type-in-dev")]
                PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
                    // Geo types need CRS/algorithm data this descriptor cannot carry; see #2949.
                    Self::NonPrimitive
                }
            },
            _ => Self::NonPrimitive,
        }
    }

    /// Reconstruct the [`DataType`] represented by this descriptor.
    ///
    /// Returns an error for [`NonPrimitive`](Self::NonPrimitive), which does not contain enough
    /// information to reconstruct the type.
    pub(crate) fn to_data_type(self) -> KernelResult<DataType> {
        let data_type = match self {
            Self::Boolean => DataType::BOOLEAN,
            Self::Byte => DataType::BYTE,
            Self::Short => DataType::SHORT,
            Self::Integer => DataType::INTEGER,
            Self::Long => DataType::LONG,
            Self::Float => DataType::FLOAT,
            Self::Double => DataType::DOUBLE,
            Self::String => DataType::STRING,
            Self::Binary => DataType::BINARY,
            Self::Date => DataType::DATE,
            Self::Timestamp => DataType::TIMESTAMP,
            Self::TimestampNtz => DataType::TIMESTAMP_NTZ,
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanos => DataType::TIMESTAMP_NANOS,
            #[cfg(not(feature = "nanosecond-timestamps"))]
            Self::TimestampNanos => {
                return Err(delta_kernel::KernelError::unsupported(
                    "`nanosecond-timestamps` feature not enabled in delta-kernel",
                ));
            }
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanosNtz => DataType::TIMESTAMP_NANOS_NTZ,
            #[cfg(not(feature = "nanosecond-timestamps"))]
            Self::TimestampNanosNtz => {
                return Err(delta_kernel::KernelError::unsupported(
                    "`nanosecond-timestamps` feature not enabled in delta-kernel",
                ));
            }
            Self::Decimal { precision, scale } => {
                DataType::Primitive(PrimitiveType::decimal(precision, scale)?)
            }
            Self::IntervalYearMonth => DataType::INTERVAL_YEAR_MONTH,
            Self::IntervalDayTime => DataType::INTERVAL_DAY_TIME,
            Self::NonPrimitive => {
                return Err(delta_kernel::KernelError::generic(
                    "Non-primitive types cannot be reconstructed from FfiTypeDescriptor. \
                     Use opaque expressions or a schema visitor instead.",
                ));
            }
        };
        Ok(data_type)
    }
}
