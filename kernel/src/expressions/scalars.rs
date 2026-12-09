use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::hash::Hash;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use delta_kernel_derive::internal_api;
use derive_more::From;
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use crate::error::add_scalar_path_context;
use crate::schema::IntervalField::{Day, Hour, Minute, Month, Second, Year};
use crate::schema::IntervalYearToMonthType::{IntervalMonth, IntervalYear, IntervalYearToMonth};
use crate::schema::derive_macro_utils::{GetStructField, ToDataType};
use crate::schema::{
    ArrayType, DataType, DecimalType, IntervalDayToSecondType, IntervalFieldRange,
    IntervalYearToMonthType, MapType, PrimitiveType, SchemaRef, StructField, StructType,
    parse_interval_type,
};
use crate::utils::require;
use crate::{KernelError, KernelResult};

pub(crate) const MONTHS_PER_YEAR: i32 = 12;

/// Pairs [`Into<Scalar>`] with [`ToDataType`] for infallible container conversions.
///
/// `Option<T: IntoScalar>` is not itself `IntoScalar`: nullability belongs to the owning
/// struct/array/map rather than its value type. See [`ToDataType`] for the pairing contract.
#[internal_api]
pub(crate) trait IntoScalar: Into<Scalar> + ToDataType {}

impl<T: Into<Scalar> + ToDataType> IntoScalar for T {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecimalData {
    bits: i128,
    ty: DecimalType,
}

/// A year-month interval value stored as a signed month count and an ANSI qualifier.
///
/// For example, `INTERVAL '2' YEAR` is stored as 24 months with the `YEAR` qualifier.
/// Construction and deserialization reject `YEAR` values that are not whole multiples of 12 months.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawIntervalYearMonthData")]
pub struct IntervalYearMonthData {
    months: i32,
    ty: IntervalYearToMonthType,
}

impl IntervalYearMonthData {
    /// Creates a year-month interval payload from total months and its qualifier.
    ///
    /// Returns an error when a `YEAR` value contains a fractional year.
    pub fn try_new(months: i32, ty: IntervalYearToMonthType) -> KernelResult<Self> {
        require!(
            ty != IntervalYearToMonthType::IntervalYear || months % MONTHS_PER_YEAR == 0,
            KernelError::invalid_interval(format!(
                "interval year value {months} months is not divisible by {MONTHS_PER_YEAR}"
            ))
        );
        Ok(Self { months, ty })
    }

    /// Returns the signed total-month payload.
    pub fn months(&self) -> i32 {
        self.months
    }

    /// Returns the year-month interval qualifier.
    pub fn ty(&self) -> &IntervalYearToMonthType {
        &self.ty
    }
}

/// Creates a `YEAR TO MONTH` payload from any signed total-month count.
impl From<i32> for IntervalYearMonthData {
    fn from(months: i32) -> Self {
        Self {
            months,
            ty: IntervalYearToMonthType::IntervalYearToMonth,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename = "IntervalYearMonthData")]
struct RawIntervalYearMonthData {
    months: i32,
    ty: IntervalYearToMonthType,
}

impl TryFrom<RawIntervalYearMonthData> for IntervalYearMonthData {
    type Error = KernelError;

    fn try_from(raw: RawIntervalYearMonthData) -> KernelResult<Self> {
        Self::try_new(raw.months, raw.ty)
    }
}

/// A day-time interval value stored as signed microseconds and an ANSI qualifier.
/// Construction and deserialization reject values containing a fraction of the qualifier's
/// end unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawIntervalDayTimeData")]
pub struct IntervalDayTimeData {
    micros: i64,
    ty: IntervalDayToSecondType,
}

impl IntervalDayTimeData {
    /// Creates day-time data from microseconds and its qualifier.
    ///
    /// Returns an error when the microseconds contain a fraction of the qualifier's last unit.
    pub fn try_new(micros: i64, ty: IntervalDayToSecondType) -> KernelResult<Self> {
        let unit = ty.unit_micros();
        require!(
            micros % unit == 0,
            KernelError::invalid_interval(format!(
                "{ty} value {micros} microseconds is not divisible by {unit}"
            ))
        );
        Ok(Self { micros, ty })
    }

    /// Returns the signed total microseconds for this `IntervalDayTimeData`.
    pub fn micros(&self) -> i64 {
        self.micros
    }

    /// Returns the day-time interval qualifier.
    pub fn ty(&self) -> &IntervalDayToSecondType {
        &self.ty
    }
}

/// Creates a `DAY TO SECOND` payload from any signed microsecond count.
impl From<i64> for IntervalDayTimeData {
    fn from(micros: i64) -> Self {
        Self {
            micros,
            ty: IntervalDayToSecondType::IntervalDayToSecond,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename = "IntervalDayTimeData")]
struct RawIntervalDayTimeData {
    micros: i64,
    ty: IntervalDayToSecondType,
}

impl TryFrom<RawIntervalDayTimeData> for IntervalDayTimeData {
    type Error = KernelError;

    fn try_from(raw: RawIntervalDayTimeData) -> KernelResult<Self> {
        Self::try_new(raw.micros, raw.ty)
    }
}

impl DecimalData {
    pub fn try_new(bits: impl Into<i128>, ty: DecimalType) -> KernelResult<Self> {
        let bits = bits.into();
        require!(
            ty.precision() >= get_decimal_precision(bits),
            KernelError::invalid_decimal(format!(
                "Decimal value {} exceeds precision {}",
                bits,
                ty.precision()
            ))
        );
        Ok(Self { bits, ty })
    }

    pub fn bits(&self) -> i128 {
        self.bits
    }

    pub fn ty(&self) -> &DecimalType {
        &self.ty
    }

    pub fn precision(&self) -> u8 {
        self.ty.precision()
    }

    pub fn scale(&self) -> u8 {
        self.ty.scale()
    }
}

/// Computes the decimal precision of a 128-bit number. The largest possible magnitude is i128::MIN
/// = -2**127 with 39 decimal digits.
fn get_decimal_precision(value: i128) -> u8 {
    // Not sure why checked_ilog10 returns u32 when log10(2**127) = 38 fits easily in u8??
    value.unsigned_abs().checked_ilog10().map_or(0, |p| p + 1) as _
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArrayData {
    tpe: ArrayType,
    /// This exists currently for literal list comparisons, but should not be depended on see below
    elements: Vec<Scalar>,
}

impl ArrayData {
    pub fn try_new(
        tpe: ArrayType,
        elements: impl IntoIterator<Item = impl Into<Scalar>>,
    ) -> KernelResult<Self> {
        let elements = elements
            .into_iter()
            .map(|v| {
                let v = v.into();
                // disallow nulls if the type is not allowed to contain nulls
                if !tpe.contains_null() && v.is_null() {
                    Err(KernelError::schema(
                        "Array element cannot be null for non-nullable array",
                    ))
                // check element types match
                } else if *tpe.element_type() != v.data_type() {
                    Err(KernelError::Schema(format!(
                        "Array scalar type mismatch: expected {}, got {}",
                        tpe.element_type(),
                        v.data_type()
                    )))
                } else {
                    Ok(v)
                }
            })
            .try_collect()?;
        Ok(Self { tpe, elements })
    }

    pub fn array_type(&self) -> &ArrayType {
        &self.tpe
    }

    pub fn array_elements(&self) -> &[Scalar] {
        &self.elements
    }

    /// Consume this array and return its elements.
    #[internal_api]
    pub(crate) fn into_elements(self) -> Vec<Scalar> {
        self.elements
    }

    /// Infallible constructor used by `From<Vec<T>>` and `From<Vec<Option<T>>` where we know the
    /// resulting `Scalar::data_type` is `T:to_data_type`.
    fn from_elements<T: ToDataType>(
        elements: impl IntoIterator<Item = impl Into<Scalar>>,
        contains_null: bool,
    ) -> Self {
        Self {
            tpe: ArrayType::new(T::to_data_type(), contains_null),
            elements: elements.into_iter().map(Into::into).collect(),
        }
    }
}

/// Builds [`ArrayData`] from a Rust `Vec` whose element type implements both `Into<Scalar>` and
/// [`ToSchema`](delta_kernel::schema::ToSchema).
impl<T: IntoScalar> From<Vec<T>> for ArrayData {
    fn from(vec: Vec<T>) -> Self {
        Self::from_elements::<T>(vec, false)
    }
}

/// Like [`From<Vec<T>> for ArrayData`], but elements may be null (`contains_null = true`).
impl<T: IntoScalar> From<Vec<Option<T>>> for ArrayData {
    fn from(vec: Vec<Option<T>>) -> Self {
        Self::from_elements::<T>(vec, true)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MapData {
    data_type: MapType,
    pairs: Vec<(Scalar, Scalar)>,
}

impl MapData {
    pub fn try_new(
        data_type: MapType,
        values: impl IntoIterator<Item = (impl Into<Scalar>, impl Into<Scalar>)>,
    ) -> KernelResult<Self> {
        let key_type = data_type.key_type();
        let val_type = data_type.value_type();
        let pairs = values
            .into_iter()
            .map(|(key, val)| {
                let (k, v) = (key.into(), val.into());
                // check key types match
                if k.data_type() != *key_type {
                    Err(KernelError::Schema(format!(
                        "Map scalar type mismatch: expected key type {}, got key type {}",
                        key_type,
                        k.data_type()
                    )))
                // keys can't be null
                } else if k.is_null() {
                    Err(KernelError::schema("Map key cannot be null"))
                // check val types match
                } else if v.data_type() != *val_type {
                    Err(KernelError::Schema(format!(
                        "Map scalar type mismatch: expected value type {}, got value type {}",
                        val_type,
                        v.data_type()
                    )))
                // vals can only be null if value_contains_null is true
                } else if v.is_null() && !data_type.value_contains_null {
                    Err(KernelError::schema(
                        "Null map value disallowed if map value_contains_null is false",
                    ))
                } else {
                    Ok((k, v))
                }
            })
            .try_collect()?;
        Ok(Self { data_type, pairs })
    }

    // TODO: array.elements is deprecated? do we want to expose this? How will FFI get pairs for
    // visiting?
    pub fn pairs(&self) -> &[(Scalar, Scalar)] {
        &self.pairs
    }

    pub fn map_type(&self) -> &MapType {
        &self.data_type
    }

    /// Consume this map and return its key/value pairs.
    #[internal_api]
    pub(crate) fn into_pairs(self) -> Vec<(Scalar, Scalar)> {
        self.pairs
    }

    /// Infallible constructor used by `From<HashMap<K, V>>` / `From<HashMap<K, Option<V>>>`
    /// where key/value scalars are known to match `K`/`V`'s [`ToDataType`].
    pub(crate) fn from_pairs<K: ToDataType, V: ToDataType>(
        pairs: impl IntoIterator<Item = (impl Into<Scalar>, impl Into<Scalar>)>,
        value_contains_null: bool,
    ) -> Self {
        Self {
            data_type: MapType::new(K::to_data_type(), V::to_data_type(), value_contains_null),
            pairs: Vec::from_iter(pairs.into_iter().map(|(k, v)| (k.into(), v.into()))),
        }
    }
}

/// Builds [`MapData`] from a Rust [`HashMap`] whose key/value types implement both `Into<Scalar>`
/// and [`ToSchema`](delta_kernel::schema::ToSchema).
impl<K: IntoScalar, V: IntoScalar> From<HashMap<K, V>> for MapData {
    fn from(map: HashMap<K, V>) -> Self {
        Self::from_pairs::<K, V>(map, false)
    }
}

/// Like [`From<HashMap<K, V>> for MapData`], but values may be null (`value_contains_null = true`).
impl<K: IntoScalar, V: IntoScalar> From<HashMap<K, Option<V>>> for MapData {
    fn from(map: HashMap<K, Option<V>>) -> Self {
        Self::from_pairs::<K, V>(map, true)
    }
}

/// Values for a struct with a shared schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StructData {
    #[serde(
        rename = "fields",
        serialize_with = "serialize_struct_fields",
        deserialize_with = "deserialize_struct_fields"
    )]
    schema: SchemaRef,
    values: Vec<Scalar>,
}

impl StructData {
    /// Creates struct data from a shared schema and values in field order.
    ///
    /// This will return an error:
    /// - if the number of fields and values do not match
    /// - if the data types of the values do not match the data types of the fields
    /// - if a null value is assigned to a non-nullable field
    pub fn try_new(schema: SchemaRef, values: Vec<Scalar>) -> KernelResult<Self> {
        require!(
            schema.num_fields() == values.len(),
            KernelError::invalid_struct_data(format!(
                "Incorrect number of values for Struct fields, expected {} got {}",
                schema.num_fields(),
                values.len()
            ))
        );

        for (f, a) in schema.fields().zip(&values) {
            let matches_type = match (f.data_type(), a) {
                (expected, Scalar::Null(actual)) => expected == actual,
                (DataType::Array(expected), Scalar::Array(actual)) => {
                    expected.as_ref() == actual.array_type()
                }
                (DataType::Map(expected), Scalar::Map(actual)) => {
                    expected.as_ref() == actual.map_type()
                }
                (DataType::Struct(expected), Scalar::Struct(actual)) => {
                    expected.as_ref() == actual.schema.as_ref()
                }
                _ => f.data_type() == &a.data_type(),
            };
            require!(
                matches_type,
                KernelError::invalid_struct_data(format!(
                    "Incorrect datatype for Struct field {:?}, expected {} got {}",
                    f.name(),
                    f.data_type(),
                    a.data_type()
                ))
            );

            require!(
                f.is_nullable() || !a.is_null(),
                KernelError::invalid_struct_data(format!(
                    "Value for non-nullable field {:?} cannot be null, got {}",
                    f.name(),
                    a
                ))
            );
        }

        Ok(Self { schema, values })
    }

    /// Infallible constructor used by `From<T>` where `schema` and `values` are produced using
    /// [`ToSchema`](delta_kernel::schema::ToSchema) and `Into<Scalar>`. Does not re-validate types
    /// or lengths.
    #[internal_api]
    pub(crate) fn from_values_unchecked(schema: SchemaRef, values: Vec<Scalar>) -> Self {
        Self { schema, values }
    }

    /// Returns the shared schema of this struct.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn fields(&self) -> impl ExactSizeIterator<Item = &StructField> + DoubleEndedIterator {
        self.schema.fields()
    }

    pub fn values(&self) -> &[Scalar] {
        &self.values
    }

    /// Consume this struct and return its shared schema and values.
    #[internal_api]
    pub(crate) fn into_parts(self) -> (SchemaRef, Vec<Scalar>) {
        (self.schema, self.values)
    }
}

impl PartialEq for StructData {
    fn eq(&self, other: &Self) -> bool {
        // StructType equality ignores field order; struct values are positional.
        (Arc::ptr_eq(&self.schema, &other.schema) || self.fields().eq(other.fields()))
            && self.values == other.values
    }
}

/// A single value, which can be null. Used for representing literal values
/// in [Expressions][crate::expressions::Expression].
///
/// NOTE: `PartialEq` uses physical (structural) comparison semantics.
/// For SQL NULL semantics, use [`Scalar::logical_eq`] or [`Scalar::logical_partial_cmp`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, AsRefStr, From)]
#[strum(serialize_all = "snake_case")]
pub enum Scalar {
    /// 32bit integer
    #[from]
    Integer(i32),
    /// 64bit integer
    #[from]
    Long(i64),
    /// 16bit integer
    #[from]
    Short(i16),
    /// 8bit integer
    #[from]
    Byte(i8),
    /// 32bit floating point
    #[from]
    Float(f32),
    /// 64bit floating point
    #[from]
    Double(f64),
    /// utf-8 encoded string.
    #[from(String, &str)]
    String(String),
    /// true or false value
    #[from]
    Boolean(bool),
    /// Microsecond precision timestamp, adjusted to UTC.
    Timestamp(i64),
    /// Microsecond precision timestamp, with no timezone.
    TimestampNtz(i64),
    #[cfg(feature = "nanosecond-timestamps")]
    /// Nanosecond precision timestamp, adjusted to UTC.
    TimestampNanos(i64),
    #[cfg(feature = "nanosecond-timestamps")]
    /// Nanosecond precision timestamp, with no timezone.
    TimestampNanosNtz(i64),
    /// Year-month interval, stored as a signed month count aligned to its ANSI qualifier.
    ///
    /// `YEAR` values must be multiples of 12 months; other qualifiers accept any `i32`.
    #[from]
    IntervalYearMonth(IntervalYearMonthData),
    /// Day-time interval, stored as signed microseconds aligned to its ANSI qualifier.
    ///
    /// Qualifiers ending in `DAY`, `HOUR`, or `MINUTE` require whole end units; those ending in
    /// `SECOND` accept any `i64` microsecond count.
    #[from]
    IntervalDayTime(IntervalDayTimeData),
    /// Date stored as a signed 32bit int days since UNIX epoch 1970-01-01
    Date(i32),
    /// Binary data
    #[from(Vec<u8>, &[u8], bytes::Bytes)]
    Binary(Vec<u8>),
    /// Decimal value with a given precision and scale.
    #[from]
    Decimal(DecimalData),
    /// Null value with a given data type.
    Null(DataType),
    /// Struct value
    #[from]
    Struct(StructData),
    /// Array Value
    #[from]
    Array(ArrayData),
    /// Map Value
    #[from]
    Map(MapData),
}

impl Scalar {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Integer(_) => DataType::INTEGER,
            Self::Long(_) => DataType::LONG,
            Self::Short(_) => DataType::SHORT,
            Self::Byte(_) => DataType::BYTE,
            Self::Float(_) => DataType::FLOAT,
            Self::Double(_) => DataType::DOUBLE,
            Self::String(_) => DataType::STRING,
            Self::Boolean(_) => DataType::BOOLEAN,
            Self::Timestamp(_) => DataType::TIMESTAMP,
            Self::TimestampNtz(_) => DataType::TIMESTAMP_NTZ,
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanos(_) => DataType::TIMESTAMP_NANOS,
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanosNtz(_) => DataType::TIMESTAMP_NANOS_NTZ,
            Self::IntervalYearMonth(data) => DataType::interval_year_month(*data.ty()),
            Self::IntervalDayTime(data) => DataType::interval_day_time(*data.ty()),
            Self::Date(_) => DataType::DATE,
            Self::Binary(_) => DataType::BINARY,
            Self::Decimal(d) => DataType::from(*d.ty()),
            Self::Null(data_type) => data_type.clone(),
            Self::Struct(data) => data.schema.as_ref().clone().into(),
            Self::Array(data) => data.tpe.clone().into(),
            Self::Map(data) => data.data_type.clone().into(),
        }
    }

    /// Returns true if this scalar is null.
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null(_))
    }

    /// Constructs a null `Scalar` of the given type. Accepts anything convertible into a
    /// [`DataType`], so container types like [`StructType`], [`ArrayType`], and [`MapType`]
    /// can be passed directly without an explicit `DataType::from(...)` wrapper.
    ///
    /// [`StructType`]: crate::schema::StructType
    /// [`ArrayType`]: crate::schema::ArrayType
    /// [`MapType`]: crate::schema::MapType
    pub fn null(data_type: impl Into<DataType>) -> Self {
        Self::Null(data_type.into())
    }

    /// Constructs a Decimal value from raw parts
    pub fn decimal(bits: impl Into<i128>, precision: u8, scale: u8) -> KernelResult<Self> {
        let dtype = DecimalType::try_new(precision, scale)?;
        let dval = DecimalData::try_new(bits, dtype)?;
        Ok(Self::Decimal(dval))
    }

    /// Constructs a year-month interval from a signed total-month count and its ANSI qualifier.
    ///
    /// Returns an error when a `YEAR` value contains a fractional year.
    pub fn interval_year_month(months: i32, ty: IntervalYearToMonthType) -> KernelResult<Self> {
        Ok(Self::IntervalYearMonth(IntervalYearMonthData::try_new(
            months, ty,
        )?))
    }

    /// Constructs a day-time interval from signed microseconds and its ANSI qualifier.
    ///
    /// Returns an error when the microseconds contain a fraction of the qualifier's last unit.
    pub fn interval_day_time(micros: i64, ty: IntervalDayToSecondType) -> KernelResult<Self> {
        Ok(Self::IntervalDayTime(IntervalDayTimeData::try_new(
            micros, ty,
        )?))
    }

    /// KernelError for a failed conversion of this scalar into the Rust type named by `target`.
    #[internal_api]
    pub(crate) fn conversion_error(&self, target: &str) -> KernelError {
        KernelError::scalar_conversion(target, self.as_ref())
    }

    /// Constructs a Scalar timestamp (in UTC) from an `i64` millisecond since unix epoch
    pub(crate) fn timestamp_from_millis(millis: i64) -> KernelResult<Self> {
        let Some(timestamp) = DateTime::from_timestamp_millis(millis) else {
            return Err(KernelError::generic(format!(
                "Failed to create millisecond timestamp from {millis}"
            )));
        };
        Ok(Self::Timestamp(timestamp.timestamp_micros()))
    }

    /// Attempts to add two scalars, returning None if they were incompatible.
    pub fn try_add(&self, other: &Scalar) -> Option<Scalar> {
        use Scalar::*;
        let result = match (self, other) {
            (Integer(a), Integer(b)) => Integer(a.checked_add(*b)?),
            (Long(a), Long(b)) => Long(a.checked_add(*b)?),
            (Short(a), Short(b)) => Short(a.checked_add(*b)?),
            (Byte(a), Byte(b)) => Byte(a.checked_add(*b)?),
            _ => return None,
        };
        Some(result)
    }

    /// Attempts to subtract two scalars, returning None if they were incompatible.
    pub fn try_sub(&self, other: &Scalar) -> Option<Scalar> {
        use Scalar::*;
        let result = match (self, other) {
            (Integer(a), Integer(b)) => Integer(a.checked_sub(*b)?),
            (Long(a), Long(b)) => Long(a.checked_sub(*b)?),
            (Short(a), Short(b)) => Short(a.checked_sub(*b)?),
            (Byte(a), Byte(b)) => Byte(a.checked_sub(*b)?),
            _ => return None,
        };
        Some(result)
    }

    /// Attempts to multiply two scalars, returning None if they were incompatible.
    pub fn try_mul(&self, other: &Scalar) -> Option<Scalar> {
        use Scalar::*;
        let result = match (self, other) {
            (Integer(a), Integer(b)) => Integer(a.checked_mul(*b)?),
            (Long(a), Long(b)) => Long(a.checked_mul(*b)?),
            (Short(a), Short(b)) => Short(a.checked_mul(*b)?),
            (Byte(a), Byte(b)) => Byte(a.checked_mul(*b)?),
            _ => return None,
        };
        Some(result)
    }

    /// Attempts to divide two scalars, truncating toward zero. Returns None if they were
    /// incompatible, if `other` is zero, or on overflow. Only the integral types divide; a float or
    /// decimal operand is treated as incompatible.
    pub fn try_div(&self, other: &Scalar) -> Option<Scalar> {
        use Scalar::*;
        let result = match (self, other) {
            (Integer(a), Integer(b)) => Integer(a.checked_div(*b)?),
            (Long(a), Long(b)) => Long(a.checked_div(*b)?),
            (Short(a), Short(b)) => Short(a.checked_div(*b)?),
            (Byte(a), Byte(b)) => Byte(a.checked_div(*b)?),
            _ => return None,
        };
        Some(result)
    }
}

impl Display for Scalar {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Integer(i) => write!(f, "{i}"),
            Self::Long(i) => write!(f, "{i}"),
            Self::Short(i) => write!(f, "{i}"),
            Self::Byte(i) => write!(f, "{i}"),
            Self::Float(fl) => write!(f, "{fl}"),
            Self::Double(fl) => write!(f, "{fl}"),
            Self::String(s) => write!(f, "'{s}'"),
            Self::Boolean(b) => write!(f, "{b}"),
            Self::Timestamp(ts) => write!(f, "{ts}"),
            Self::TimestampNtz(ts) => write!(f, "{ts}"),
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanos(ts) => write!(f, "{ts}"),
            #[cfg(feature = "nanosecond-timestamps")]
            Self::TimestampNanosNtz(ts) => write!(f, "{ts}"),
            Self::IntervalYearMonth(data) => write!(f, "{}", data.months()),
            Self::IntervalDayTime(data) => write!(f, "{}", data.micros()),
            Self::Date(d) => write!(f, "{d}"),
            Self::Binary(b) => write!(f, "{b:?}"),
            Self::Decimal(d) => match d.scale().cmp(&0) {
                Ordering::Equal => {
                    write!(f, "{}", d.bits())
                }
                Ordering::Greater => {
                    let scale = d.scale();
                    let scalar_multiple = 10_i128.pow(scale as u32);
                    let value = d.bits();
                    write!(f, "{}", value / scalar_multiple)?;
                    write!(f, ".")?;
                    write!(
                        f,
                        "{:0>scale$}",
                        value % scalar_multiple,
                        scale = scale as usize
                    )
                }
                Ordering::Less => {
                    write!(f, "{}", d.bits())?;
                    for _ in 0..d.scale() {
                        write!(f, "0")?;
                    }
                    Ok(())
                }
            },
            Self::Null(_) => write!(f, "null"),
            Self::Struct(data) => {
                write!(f, "{{")?;
                let mut delim = "";
                for (value, field) in data.values.iter().zip(data.fields()) {
                    write!(f, "{delim}{}: {value}", field.name)?;
                    delim = ", ";
                }
                write!(f, "}}")
            }
            Self::Array(data) => {
                write!(f, "(")?;
                let mut delim = "";
                for element in &data.elements {
                    write!(f, "{delim}{element}")?;
                    delim = ", ";
                }
                write!(f, ")")
            }
            Self::Map(data) => {
                write!(f, "{{")?;
                let mut delim = "";
                for (key, val) in &data.pairs {
                    write!(f, "{delim}{key}: {val}")?;
                    delim = ", ";
                }
                write!(f, "}}")
            }
        }
    }
}

impl Scalar {
    /// Logical (SQL semantics) equality comparison of two scalars.
    ///
    /// Returns `None` if the scalars cannot be compared (different types, NULL values, or
    /// unsupported types like Struct/Array/Map).
    ///
    /// Logical (SQL semantics) equality comparison of two scalars.
    ///
    /// Returns `true` if the scalars are logically equal, `false` otherwise.
    ///
    /// NOTE: This implements SQL NULL semantics where NULL is incomparable to everything,
    /// including itself, so `NULL != NULL` (returns `false`).
    pub fn logical_eq(&self, other: &Self) -> bool {
        self.logical_partial_cmp(other) == Some(Ordering::Equal)
    }

    /// Physical (structural) equality comparison of two scalars.
    ///
    /// Returns `true` if the scalars are structurally identical, `false` otherwise.
    ///
    /// Unlike logical comparison, this treats `Null(dt1) == Null(dt2)` as `true` when `dt1 == dt2`.
    /// This is used for query plan comparison, not SQL evaluation.
    pub fn physical_eq(&self, other: &Self) -> bool {
        self == other
    }

    /// Logical (SQL semantics) comparison of two scalars.
    ///
    /// Returns `None` if the scalars are incomparable (different types, NULL values, or
    /// unsupported types like Struct/Array/Map).
    ///
    /// NOTE: This implements SQL NULL semantics where NULL is incomparable to everything,
    /// including itself.
    pub fn logical_partial_cmp(&self, other: &Self) -> Option<Ordering> {
        use Scalar::*;
        match (self, other) {
            // NOTE: We intentionally do two match arms for each variant to avoid a catch-all, so
            // that new variants trigger compilation failures instead of being silently ignored.
            (Integer(a), Integer(b)) => a.partial_cmp(b),
            (Integer(_), _) => None,
            (Long(a), Long(b)) => a.partial_cmp(b),
            (Long(_), _) => None,
            (Short(a), Short(b)) => a.partial_cmp(b),
            (Short(_), _) => None,
            (Byte(a), Byte(b)) => a.partial_cmp(b),
            (Byte(_), _) => None,
            (Float(a), Float(b)) => a.partial_cmp(b),
            (Float(_), _) => None,
            (Double(a), Double(b)) => a.partial_cmp(b),
            (Double(_), _) => None,
            (String(a), String(b)) => a.partial_cmp(b),
            (String(_), _) => None,
            (Boolean(a), Boolean(b)) => a.partial_cmp(b),
            (Boolean(_), _) => None,
            (Timestamp(a), Timestamp(b)) => a.partial_cmp(b),
            (Timestamp(_), _) => None,
            (TimestampNtz(a), TimestampNtz(b)) => a.partial_cmp(b),
            (TimestampNtz(_), _) => None,
            #[cfg(feature = "nanosecond-timestamps")]
            (TimestampNanos(a), TimestampNanos(b)) => a.partial_cmp(b),
            #[cfg(feature = "nanosecond-timestamps")]
            (TimestampNanos(_), _) => None,
            #[cfg(feature = "nanosecond-timestamps")]
            (TimestampNanosNtz(a), TimestampNanosNtz(b)) => a.partial_cmp(b),
            #[cfg(feature = "nanosecond-timestamps")]
            (TimestampNanosNtz(_), _) => None,
            (IntervalYearMonth(a), IntervalYearMonth(b)) => a.months().partial_cmp(&b.months()),
            (IntervalYearMonth(_), _) => None,
            (IntervalDayTime(a), IntervalDayTime(b)) => a.micros().partial_cmp(&b.micros()),
            (IntervalDayTime(_), _) => None,
            (Date(a), Date(b)) => a.partial_cmp(b),
            (Date(_), _) => None,
            (Binary(a), Binary(b)) => a.partial_cmp(b),
            (Binary(_), _) => None,
            (Decimal(d1), Decimal(d2)) => (d1.ty() == d2.ty())
                .then(|| d1.bits().partial_cmp(&d2.bits()))
                .flatten(),
            (Decimal(_), _) => None,
            // NOTE: NULL values are incomparable by definition (SQL NULL semantics)
            (Null(_), _) => None,
            (Struct(_), _) => None, // TODO: Support Struct?
            (Array(_), _) => None,  // TODO: Support Array?
            (Map(_), _) => None,    // TODO: Support Map?
        }
    }
}

impl<T: Into<Scalar> + Copy> From<&T> for Scalar {
    fn from(t: &T) -> Self {
        (*t).into()
    }
}

impl<T> From<Vec<T>> for Scalar
where
    Vec<T>: Into<ArrayData>,
{
    fn from(vec: Vec<T>) -> Self {
        Self::Array(vec.into())
    }
}

impl<K, V> From<HashMap<K, V>> for Scalar
where
    HashMap<K, V>: Into<MapData>,
{
    fn from(map: HashMap<K, V>) -> Self {
        Self::Map(map.into())
    }
}

/// Converts to a string scalar, reusing the string buffer when uniquely owned and cloning it
/// when shared with another owner.
impl From<Arc<String>> for Scalar {
    fn from(value: Arc<String>) -> Self {
        Self::String(Arc::unwrap_or_clone(value))
    }
}

// NOTE: We "cheat" and use the macro support trait `ToDataType`
impl<T: IntoScalar> From<Option<T>> for Scalar {
    fn from(t: Option<T>) -> Self {
        match t {
            Some(t) => t.into(),
            None => Self::Null(T::to_data_type()),
        }
    }
}

// ===== Scalar -> rust conversions, inverting the `From<T> for Scalar` impls above =====

/// Inverts the corresponding `From<T> for Scalar` conversion. The generated `try_from` matches on
/// the single `Scalar` variant its forward counterpart produces and returns a conversion error for
/// every other variant.
///
/// Matching is by variant, not by physical representation, so a target type is never produced from
/// a variant that merely shares its in-memory layout: `i64` accepts `Long` but rejects `Timestamp`,
/// `TimestampNtz`, and `IntervalDayTime`; `i32` accepts `Integer` but rejects `Date` and
/// `IntervalYearMonth`. This keeps `Scalar` <-> rust conversions type-preserving, so a value's data
/// type survives the round trip rather than collapsing onto whichever variant shares its layout.
macro_rules! impl_try_from_scalar {
    ( $(($variant:ident, $rust_type:ty)),* $(,)? ) => {
        $(
            impl TryFrom<Scalar> for $rust_type {
                type Error = KernelError;

                fn try_from(scalar: Scalar) -> KernelResult<Self> {
                    match scalar {
                        Scalar::$variant(value) => Ok(value.into()),
                        other => Err(other.conversion_error(stringify!($rust_type))),
                    }
                }
            }
        )*
    };
}

impl_try_from_scalar!(
    (Byte, i8),
    (Short, i16),
    (Integer, i32),
    (Long, i64),
    (Float, f32),
    (Double, f64),
    (Boolean, bool),
    (String, String),
    (String, Arc<String>),
    (Binary, bytes::Bytes),
    (Decimal, DecimalData),
    (IntervalYearMonth, IntervalYearMonthData),
    (IntervalDayTime, IntervalDayTimeData),
    (Array, ArrayData),
    (Map, MapData),
    (Struct, StructData),
);

/// Null becomes `None` when its typed null matches `T::to_data_type`; anything else must convert
/// to `T`.
impl<T: TryFrom<Scalar, Error = KernelError> + ToDataType> TryFrom<Scalar> for Option<T> {
    type Error = KernelError;

    fn try_from(scalar: Scalar) -> KernelResult<Self> {
        match scalar {
            Scalar::Null(data_type) => {
                require!(
                    T::matches_data_type(&data_type),
                    KernelError::scalar_conversion(
                        T::to_data_type().kind_name(),
                        data_type.kind_name()
                    )
                );
                Ok(None)
            }
            other => Ok(Some(T::try_from(other)?)),
        }
    }
}

/// Extracts an array scalar's elements. Use `Vec<Option<T>>` for arrays that contain nulls.
impl<T> TryFrom<Scalar> for Vec<T>
where
    T: GetStructField + TryFrom<Scalar, Error = KernelError>,
{
    type Error = KernelError;

    fn try_from(scalar: Scalar) -> KernelResult<Self> {
        let array: ArrayData = scalar.try_into()?;
        let element = T::get_struct_field("element");
        let expected = ArrayType::new(element.data_type().clone(), element.is_nullable());
        require!(
            array.array_type() == &expected,
            KernelError::scalar_conversion(
                format!(
                    "array<{}, contains_null={}>",
                    expected.element_type().kind_name(),
                    expected.contains_null()
                ),
                format!(
                    "array<{}, contains_null={}>",
                    array.array_type().element_type().kind_name(),
                    array.array_type().contains_null()
                ),
            )
        );
        array
            .into_elements()
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                T::try_from(value)
                    .map_err(|error| add_scalar_path_context(error, format!("[{index}]")))
            })
            .try_collect()
    }
}

/// Extracts a map scalar's entries. Use `HashMap<K, Option<V>>` for maps with null values.
impl<K, V> TryFrom<Scalar> for HashMap<K, V>
where
    K: TryFrom<Scalar, Error = KernelError> + Eq + Hash,
    V: GetStructField + TryFrom<Scalar, Error = KernelError>,
    K: ToDataType,
{
    type Error = KernelError;

    fn try_from(scalar: Scalar) -> KernelResult<Self> {
        let map: MapData = scalar.try_into()?;
        let value = V::get_struct_field("value");
        let expected = MapType::new(
            K::to_data_type(),
            value.data_type().clone(),
            value.is_nullable(),
        );
        require!(
            map.map_type() == &expected,
            KernelError::scalar_conversion(
                format!(
                    "map<{}, {}, value_contains_null={}>",
                    expected.key_type().kind_name(),
                    expected.value_type().kind_name(),
                    expected.value_contains_null()
                ),
                format!(
                    "map<{}, {}, value_contains_null={}>",
                    map.map_type().key_type().kind_name(),
                    map.map_type().value_type().kind_name(),
                    map.map_type().value_contains_null()
                ),
            )
        );
        map.into_pairs()
            .into_iter()
            .enumerate()
            .map(|(index, (key, value))| {
                let key = K::try_from(key)
                    .map_err(|error| add_scalar_path_context(error, format!("[{index}].key")))?;
                let value = V::try_from(value)
                    .map_err(|error| add_scalar_path_context(error, format!("[{index}].value")))?;
                Ok((key, value))
            })
            .try_collect()
    }
}

impl PrimitiveType {
    fn data_type(&self) -> DataType {
        DataType::Primitive(self.clone())
    }

    /// Parses a date-time string into a UTC [`DateTime`].
    /// Always accepts the `%Y-%m-%d %H:%M:%S%.f` form. When `with_timezone` is set,
    /// also accepts ISO 8601 / RFC 3339 strings with an optional timezone offset.
    fn parse_timestamp(&self, raw: &str, with_timezone: bool) -> KernelResult<DateTime<Utc>> {
        let mut timestamp = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f");
        if timestamp.is_err() && with_timezone {
            // `%+` is chrono's relaxed ISO 8601 / RFC 3339 parser: unlike the stricter
            // DateTime::parse_from_rfc3339, it also accepts a space or lowercase `t`
            // separator and colon-less offsets (e.g. `+0530`).
            // Parse into a `DateTime<FixedOffset>` and convert to UTC so the offset is applied;
            timestamp = DateTime::parse_from_str(raw, "%+").map(|dt| dt.naive_utc());
        }

        let timestamp = timestamp.map_err(|_| self.parse_error(raw))?;
        Ok(Utc.from_utc_datetime(&timestamp))
    }

    /// Parses a serialized string into a [`Scalar`] of this primitive type, per the Delta
    /// protocol's [partition value serialization] rules. An empty string parses as
    /// [`Scalar::Null`].
    ///
    /// Note: the scan read path does not use this empty-string handling for partition values; it
    /// applies a type-dependent cast instead (empty string on a string or binary column surfaces as
    /// an empty value rather than null).
    ///
    /// Timestamp and TimestampNtz accept the space-separated form `{year}-{month}-{day}
    /// {hour}:{minute}:{second}[.{fraction}]`. Timestamp (only) also accepts ISO 8601 / RFC 3339
    /// strings such as `1970-01-01T00:00:00.123456Z`; an explicit offset is honored and the value
    /// is normalized to UTC. The spec stores timestamp partition values either without a zone
    /// (interpreted in the writer's local time zone) or adjusted to UTC with a `Z` suffix.
    ///
    /// Year-month interval literals must have the same qualifier as this primitive type.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::ParseError`] if `raw` is not a valid encoding of this type.
    ///
    /// [partition value serialization]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization
    pub fn parse_scalar(&self, raw: &str) -> KernelResult<Scalar> {
        use PrimitiveType::*;

        if raw.is_empty() {
            return Ok(Scalar::Null(self.data_type()));
        }

        match self {
            String => Ok(Scalar::String(raw.to_string())),
            Binary => Ok(Scalar::Binary(raw.to_string().into_bytes())),
            Byte => self.parse_str_as_scalar(raw, Scalar::Byte),
            Decimal(dtype) => Self::parse_decimal(raw, *dtype),
            Short => self.parse_str_as_scalar(raw, Scalar::Short),
            Integer => self.parse_str_as_scalar(raw, Scalar::Integer),
            Long => self.parse_str_as_scalar(raw, Scalar::Long),
            Float => self.parse_str_as_scalar(raw, Scalar::Float),
            Double => self.parse_str_as_scalar(raw, Scalar::Double),
            Void => Err(self.parse_error(raw)),
            Boolean => {
                if raw.eq_ignore_ascii_case("true") {
                    Ok(Scalar::Boolean(true))
                } else if raw.eq_ignore_ascii_case("false") {
                    Ok(Scalar::Boolean(false))
                } else {
                    Err(self.parse_error(raw))
                }
            }
            Date => {
                let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                    .map_err(|_| self.parse_error(raw))?
                    .and_hms_opt(0, 0, 0)
                    .ok_or(self.parse_error(raw))?;
                let date = Utc.from_utc_datetime(&date);
                let days = date.signed_duration_since(DateTime::UNIX_EPOCH).num_days() as i32;
                Ok(Scalar::Date(days))
            }
            // NOTE: Timestamp and TimestampNtz are both parsed into microseconds since unix
            // epoch. The difference arises mostly in how they are to be handled on the engine
            // side - i.e. timestampNTZ is not adjusted to UTC, this is just so we can
            // (de-)serialize it as a date string.
            TimestampNtz | Timestamp => {
                let with_timezone = *self == Timestamp;
                let timestamp = self.parse_timestamp(raw, with_timezone)?;
                let micros = timestamp
                    .signed_duration_since(DateTime::UNIX_EPOCH)
                    .num_microseconds()
                    .ok_or(self.parse_error(raw))?;
                match self {
                    Timestamp => Ok(Scalar::Timestamp(micros)),
                    TimestampNtz => Ok(Scalar::TimestampNtz(micros)),
                    _ => unreachable!(),
                }
            }
            #[cfg(feature = "nanosecond-timestamps")]
            // TimestampNanos and TimestampNanosNtz are parsed into nanoseconds since unix
            // epoch. They may both have the format `{year}-{month}-{day} {hour}:{minute}:{second}`.
            // TimestampNanos additionally accepts ISO 8601 formatted strings such as
            // `1970-01-01T00:00:00.123456789Z`. As with the microsecond variants, the NTZ form
            // is not adjusted to UTC.
            TimestampNanos | TimestampNanosNtz => {
                let with_timezone = *self == TimestampNanos;
                let timestamp = self.parse_timestamp(raw, with_timezone)?;
                let nanos = timestamp
                    .signed_duration_since(DateTime::UNIX_EPOCH)
                    .num_nanoseconds()
                    .ok_or(self.parse_error(raw))?;
                match self {
                    TimestampNanos => Ok(Scalar::TimestampNanos(nanos)),
                    TimestampNanosNtz => Ok(Scalar::TimestampNanosNtz(nanos)),
                    _ => unreachable!(),
                }
            }
            IntervalYearMonth(dtype) => parse_year_month_interval(raw, *dtype),
            IntervalDayTime(dtype) => parse_day_time_interval(raw, *dtype),
            // Kernel does not support parsing text into Geometry/Geography types yet.
            #[cfg(feature = "geo-type-in-dev")]
            Geometry(_) | Geography(_) => Err(KernelError::Unsupported(format!(
                "parse_scalar is not supported for {self:?}"
            ))),
        }
    }

    /// Casts an empty partition-value string to its target [`Scalar`], or `None` for a null value.
    ///
    /// An empty string is a value for a string or binary column (the empty string / empty bytes)
    /// but has no representation for any other type, so it casts to null there. This aligns with
    /// Spark, which reads the partition-value map as a non-ANSI SQL cast, and is the empty-string
    /// rule the scan read path applies, in place of [`parse_scalar`]'s null-for-every-type
    /// handling.
    ///
    /// A literal empty string only reaches this path from a foreign writer, since kernel
    /// serializes its own empty and null partition values to JSON null on write.
    ///
    /// [`parse_scalar`]: PrimitiveType::parse_scalar
    pub(crate) fn empty_string_partition_cast(&self) -> Option<Scalar> {
        match self {
            PrimitiveType::String => Some(Scalar::String(String::new())),
            PrimitiveType::Binary => Some(Scalar::Binary(Vec::new())),
            _ => None,
        }
    }

    fn parse_error(&self, raw: &str) -> KernelError {
        KernelError::ParseError(raw.to_string(), self.data_type())
    }

    /// Parse a string as a scalar value, returning an error if the string is not parseable.
    ///
    /// The `f` function is used to convert the parsed value into a `Scalar`.
    /// The desired type that `FromStr::parse` should parse into is inferred from the parameter type
    /// of `f`.
    fn parse_str_as_scalar<T: std::str::FromStr>(
        &self,
        raw: &str,
        f: impl FnOnce(T) -> Scalar,
    ) -> KernelResult<Scalar> {
        match raw.parse() {
            Ok(val) => Ok(f(val)),
            Err(..) => Err(self.parse_error(raw)),
        }
    }

    fn parse_decimal(raw: &str, dtype: DecimalType) -> KernelResult<Scalar> {
        let parse_error = || PrimitiveType::from(dtype).parse_error(raw);
        let (base, exp): (&str, i128) = match raw.find(['e', 'E']) {
            None => (raw, 0), // no 'e' or 'E', so there's no exponent
            Some(pos) => {
                let (base, exp) = raw.split_at(pos);
                // exp now has '[e/E][exponent]', strip the 'e/E' and parse it
                (base, exp[1..].parse().map_err(|_| parse_error())?)
            }
        };
        require!(!base.is_empty(), parse_error());

        // now split on any '.' and parse
        let (int_part, frac_part, frac_digits) = match base.find('.') {
            None => {
                // no, '.', just base base as int_part
                (base, None, 0)
            }
            Some(pos) if pos == base.len() - 1 => {
                // '.' is at the end, just strip it
                (&base[..pos], None, 0)
            }
            Some(pos) => {
                let (int_part, frac_part) = (&base[..pos], &base[pos + 1..]);
                (int_part, Some(frac_part), frac_part.len() as i128)
            }
        };

        // we can assume this won't underflow since `frac_digits` is at minimum 0, and exp is at
        // most i128::MAX, and 0-i128::MAX doesn't underflow
        let scale = frac_digits - exp;
        let scale: u8 = scale.try_into().map_err(|_| parse_error())?;
        require!(scale == dtype.scale(), parse_error());
        let int: i128 = match frac_part {
            None => int_part.parse().map_err(|_| parse_error())?,
            Some(frac_part) => format!("{int_part}{frac_part}")
                .parse()
                .map_err(|_| parse_error())?,
        };
        DecimalData::try_new(int, dtype)
            .map(Scalar::Decimal)
            .map_err(|_| parse_error())
    }
}

// === ANSI interval literal parsing ===
//
// Spark serializes interval partition values as ANSI interval literal strings, e.g.
// `INTERVAL '1-0' YEAR TO MONTH` (= 12 months) and
// `INTERVAL '1 12:30:45.000000' DAY TO SECOND`. Kernel stores year-month intervals as a
// month count and qualifier, and day-time intervals as microseconds.
//
// Currently, there's no DAT test for DAY TO SECOND partition values.
// TODO: Unify SQL literal parsing with `expressions/sql.rs`.

/// Extracts the quoted body and field range of an ANSI interval literal.
fn extract_interval_literal(raw: &str) -> Option<(&str, IntervalFieldRange)> {
    let trimmed = raw.trim();
    if !trimmed.get(..8)?.eq_ignore_ascii_case("INTERVAL") {
        return None;
    }
    let rest = trimmed[8..].trim_start().strip_prefix('\'')?;
    let (body, after) = rest.split_once('\'')?;
    let field_range = after
        .split_whitespace()
        .map(str::to_ascii_lowercase)
        .join(" ");
    let interval_type = parse_interval_type(&format!("interval {field_range}"))?;
    Some((body, interval_type))
}

fn interval_magnitude(body: &str) -> Option<(bool, &str)> {
    let (negative, magnitude) = body.strip_prefix('-').map_or((false, body), |m| (true, m));
    (!magnitude.starts_with('-') && !magnitude.contains('+')).then_some((negative, magnitude))
}

fn signed_i32(magnitude: u32, negative: bool) -> Option<i32> {
    let signed = if negative {
        -(magnitude as i64)
    } else {
        magnitude as i64
    };
    i32::try_from(signed).ok()
}

fn signed_i64(magnitude: u64, negative: bool) -> Option<i64> {
    let signed = if negative {
        -(magnitude as i128)
    } else {
        magnitude as i128
    };
    i64::try_from(signed).ok()
}

fn parse_seconds(raw: &str) -> Option<(u64, u64)> {
    match raw.split_once('.') {
        Some((seconds, fraction)) => {
            if fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            // Fractional precision beyond microseconds is truncated.
            let fraction: String = fraction
                .chars()
                .chain(std::iter::repeat('0'))
                .take(6)
                .collect();
            Some((seconds.parse().ok()?, fraction.parse().ok()?))
        }
        None => Some((raw.parse().ok()?, 0)),
    }
}

fn parse_clock(raw: &str, has_seconds: bool) -> Option<(u64, u64, u64, u64)> {
    let mut parts = raw.split(':');
    let hours = parts.next()?.parse().ok()?;
    let minutes = parts.next()?.parse::<u64>().ok()?;
    let (seconds, micros) = if has_seconds {
        parse_seconds(parts.next()?)?
    } else {
        (0, 0)
    };
    (parts.next().is_none() && minutes < 60 && seconds < 60)
        .then_some((hours, minutes, seconds, micros))
}

fn checked_day_time_micros(
    days: u64,
    hours: u64,
    minutes: u64,
    seconds: u64,
    micros: u64,
) -> Option<u64> {
    days.checked_mul(24)?
        .checked_add(hours)?
        .checked_mul(60)?
        .checked_add(minutes)?
        .checked_mul(60)?
        .checked_add(seconds)?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}

/// Parses `raw` as a year-month interval literal aligned to the `target` qualifier.
///
/// Returns a scalar only when the literal's qualifier matches `target` and its month count fits
/// in `i32`. `YEAR` values are whole multiples of 12 months; parsing never rounds or truncates.
fn parse_year_month_interval(raw: &str, target: IntervalYearToMonthType) -> KernelResult<Scalar> {
    let parse_error = || PrimitiveType::interval_year_month(target).parse_error(raw);
    let (body, field_range) = extract_interval_literal(raw).ok_or_else(parse_error)?;
    let (negative, magnitude) = interval_magnitude(body).ok_or_else(parse_error)?;
    let (parsed_type, total) = match (field_range.start, field_range.end) {
        (Year, Year) => (
            IntervalYear,
            magnitude
                .parse::<u32>()
                .ok()
                .and_then(|years| years.checked_mul(MONTHS_PER_YEAR as u32))
                .ok_or_else(parse_error)?,
        ),
        (Month, Month) => (IntervalMonth, magnitude.parse().map_err(|_| parse_error())?),
        (Year, Month) => {
            let (years, months) = magnitude.split_once('-').ok_or_else(parse_error)?;
            let months = months.parse::<u32>().map_err(|_| parse_error())?;
            if months >= MONTHS_PER_YEAR as u32 {
                return Err(parse_error());
            }
            (
                IntervalYearToMonth,
                years
                    .parse::<u32>()
                    .ok()
                    .and_then(|years| years.checked_mul(MONTHS_PER_YEAR as u32))
                    .and_then(|years| years.checked_add(months))
                    .ok_or_else(parse_error)?,
            )
        }
        _ => return Err(parse_error()),
    };
    if parsed_type != target {
        return Err(parse_error());
    }
    let months = signed_i32(total, negative).ok_or_else(parse_error)?;
    Scalar::interval_year_month(months, target).map_err(|_| parse_error())
}

/// Parses `raw` as a day-time interval literal aligned to the `target` qualifier.
///
/// Returns a scalar only when the literal's qualifier matches `target` and its microsecond count
/// fits in `i64`. Fractional seconds beyond microsecond precision are truncated.
fn parse_day_time_interval(raw: &str, target: IntervalDayToSecondType) -> KernelResult<Scalar> {
    let parse_error = || PrimitiveType::interval_day_time(target).parse_error(raw);
    let (_, range) = extract_interval_literal(raw).ok_or_else(parse_error)?;
    if range.primitive_type() != Some(PrimitiveType::interval_day_time(target)) {
        return Err(parse_error());
    }
    let micros = parse_day_time_micros(raw).ok_or_else(parse_error)?;
    Scalar::interval_day_time(micros, target).map_err(|_| parse_error())
}

/// Parses a day-time interval literal into a signed total microsecond count.
fn parse_day_time_micros(raw: &str) -> Option<i64> {
    let (body, field_range) = extract_interval_literal(raw)?;
    let (negative, magnitude) = interval_magnitude(body)?;
    let (days, hours, minutes, seconds, micros) = match (field_range.start, field_range.end) {
        (Day, Day) => (magnitude.parse().ok()?, 0, 0, 0, 0),
        (Hour, Hour) => (0, magnitude.parse().ok()?, 0, 0, 0),
        (Minute, Minute) => (0, 0, magnitude.parse().ok()?, 0, 0),
        (Second, Second) => {
            let (seconds, micros) = parse_seconds(magnitude)?;
            (0, 0, 0, seconds, micros)
        }
        (Day, Hour) => {
            let (days, hours) = magnitude.split_once(' ')?;
            let hours = hours.parse::<u64>().ok()?;
            if hours >= 24 {
                return None;
            }
            (days.parse().ok()?, hours, 0, 0, 0)
        }
        (Day, Minute) | (Day, Second) => {
            let (days, time) = magnitude.split_once(' ')?;
            let (hours, minutes, seconds, micros) = parse_clock(time, field_range.end == Second)?;
            if hours >= 24 {
                return None;
            }
            (days.parse().ok()?, hours, minutes, seconds, micros)
        }
        (Hour, Minute) | (Hour, Second) => {
            let (hours, minutes, seconds, micros) =
                parse_clock(magnitude, field_range.end == Second)?;
            (0, hours, minutes, seconds, micros)
        }
        (Minute, Second) => {
            let (minutes, seconds) = magnitude.split_once(':')?;
            let (seconds, micros) = parse_seconds(seconds)?;
            if seconds >= 60 {
                return None;
            }
            (0, 0, minutes.parse().ok()?, seconds, micros)
        }
        _ => return None,
    };
    signed_i64(
        checked_day_time_micros(days, hours, minutes, seconds, micros)?,
        negative,
    )
}

fn serialize_struct_fields<S: serde::Serializer>(
    schema: &SchemaRef,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(schema.fields())
}

fn deserialize_struct_fields<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<SchemaRef, D::Error> {
    let fields = Vec::<StructField>::deserialize(deserializer)?;
    StructType::try_new(fields)
        .map(Arc::new)
        .map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use std::f32::consts::PI;
    use std::fmt::Debug;
    use std::sync::LazyLock;

    use bytes::Bytes;
    use delta_kernel_derive::{IntoStructData, ToSchema, TryFromStructData};
    use rstest::rstest;

    use super::*;
    use crate::Predicate as Pred;
    use crate::expressions::{BinaryPredicateOp, col, lit};
    use crate::schema::{ColumnNamesAndTypes, ToSchema, lazy_schema_ref, schema, schema_ref};
    use crate::table_features::TableFeature;
    use crate::unit_test_utils::assert_result_error_with_message;

    #[rstest]
    #[case::truncates(Scalar::Integer(7), Scalar::Integer(2), Some(Scalar::Integer(3)))]
    #[case::zero_divisor(Scalar::Integer(7), Scalar::Integer(0), None)]
    #[case::floats_unsupported(Scalar::Double(7.0), Scalar::Double(2.0), None)]
    fn test_try_div_truncates_and_returns_none_for_zero_divisor_and_floats(
        #[case] left: Scalar,
        #[case] right: Scalar,
        #[case] expected: Option<Scalar>,
    ) {
        assert_eq!(left.try_div(&right), expected);
    }

    #[test]
    fn test_void_parse_scalar() {
        // Empty string should produce Null (like all primitive types)
        let scalar = PrimitiveType::Void.parse_scalar("").unwrap();
        assert_eq!(scalar, Scalar::Null(DataType::VOID));

        // Non-empty string should fail
        PrimitiveType::Void.parse_scalar("anything").unwrap_err();
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest::rstest]
    #[case(PrimitiveType::Geometry(Box::new(
        crate::schema::GeometryType::try_new("EPSG:4326").unwrap()
    )))]
    #[case(PrimitiveType::Geography(Box::new(
        crate::schema::GeographyType::try_new(
            "EPSG:4326",
            crate::schema::EdgeInterpolationAlgorithm::Spherical,
        )
        .unwrap()
    )))]
    fn test_geo_parse_scalar_unsupported(#[case] ptype: PrimitiveType) {
        let err = ptype.parse_scalar("anything").unwrap_err();
        assert!(
            matches!(err, KernelError::Unsupported(_)),
            "expected Unsupported, got: {err:?}"
        );
    }

    #[test]
    fn test_bad_decimal() {
        let dtype = DecimalType::try_new(3, 0).unwrap();
        DecimalData::try_new(123456789, dtype).expect_err("should have failed");
        PrimitiveType::parse_decimal("0.12345", dtype).expect_err("should have failed");
        PrimitiveType::parse_decimal("12345", dtype).expect_err("should have failed");
    }

    #[test]
    fn test_decimal_display() {
        let s = Scalar::decimal(123456789, 9, 2).unwrap();
        assert_eq!(s.to_string(), "1234567.89");

        let s = Scalar::decimal(123456789, 9, 0).unwrap();
        assert_eq!(s.to_string(), "123456789");

        let s = Scalar::decimal(123456789, 9, 9).unwrap();
        assert_eq!(s.to_string(), "0.123456789");
    }

    fn assert_decimal(
        raw: &str,
        expect_int: i128,
        expect_prec: u8,
        expect_scale: u8,
    ) -> KernelResult<()> {
        let s = PrimitiveType::decimal(expect_prec, expect_scale)?;
        match s.parse_scalar(raw)? {
            Scalar::Decimal(val) => {
                assert_eq!(val.bits(), expect_int);
                assert_eq!(val.precision(), expect_prec);
                assert_eq!(val.scale(), expect_scale);
            }
            _ => panic!("Didn't parse as decimal"),
        };
        Ok(())
    }

    #[test]
    fn test_decimal_precision() {
        // Test around 0, 1, 2, and 4 digit boundaries
        assert_eq!(get_decimal_precision(0), 0);
        assert_eq!(get_decimal_precision(1), 1);
        assert_eq!(get_decimal_precision(9), 1);
        assert_eq!(get_decimal_precision(10), 2);
        assert_eq!(get_decimal_precision(99), 2);
        assert_eq!(get_decimal_precision(100), 3);
        assert_eq!(get_decimal_precision(999), 3);
        assert_eq!(get_decimal_precision(1000), 4);
        assert_eq!(get_decimal_precision(9999), 4);
        assert_eq!(get_decimal_precision(10000), 5);

        // Test around the 8 digit boundary
        assert_eq!(get_decimal_precision(999_9999), 7);
        assert_eq!(get_decimal_precision(1000_0000), 8);
        assert_eq!(get_decimal_precision(9999_9999), 8);
        assert_eq!(get_decimal_precision(1_0000_0000), 9);

        // Test around the 16 digit boundary
        assert_eq!(get_decimal_precision(999_9999_9999_9999), 15);
        assert_eq!(get_decimal_precision(1000_0000_0000_0000), 16);
        assert_eq!(get_decimal_precision(9999_9999_9999_9999), 16);
        assert_eq!(get_decimal_precision(1_0000_0000_0000_0000), 17);

        // Test around the 32 digit boundary
        assert_eq!(
            get_decimal_precision(999_9999_9999_9999_9999_9999_9999_9999),
            31
        );
        assert_eq!(
            get_decimal_precision(1000_0000_0000_0000_0000_0000_0000_0000),
            32
        );
        assert_eq!(
            get_decimal_precision(9999_9999_9999_9999_9999_9999_9999_9999),
            32
        );
        assert_eq!(
            get_decimal_precision(1_0000_0000_0000_0000_0000_0000_0000_0000),
            33
        );

        // Test around the 38 digit boundary
        assert_eq!(
            get_decimal_precision(9_9999_9999_9999_9999_9999_9999_9999_9999_9999),
            37
        );
        assert_eq!(
            get_decimal_precision(10_0000_0000_0000_0000_0000_0000_0000_0000_0000),
            38
        );
        assert_eq!(
            get_decimal_precision(99_9999_9999_9999_9999_9999_9999_9999_9999_9999),
            38
        );
        assert_eq!(
            get_decimal_precision(100_0000_0000_0000_0000_0000_0000_0000_0000_0000),
            39
        );
    }

    #[test]
    fn test_parse_decimal() -> KernelResult<()> {
        assert_decimal("0.999", 999, 3, 3)?;
        assert_decimal("0", 0, 1, 0)?;
        assert_decimal("0.00", 0, 3, 2)?;
        assert_decimal("123", 123, 3, 0)?;
        assert_decimal("-123", -123, 3, 0)?;
        assert_decimal("-123.", -123, 3, 0)?;
        assert_decimal("123000", 123000, 6, 0)?;
        assert_decimal("12.0", 120, 3, 1)?;
        assert_decimal("12.3", 123, 3, 1)?;
        assert_decimal("0.00123", 123, 5, 5)?;
        assert_decimal("1234.5E-4", 12345, 5, 5)?;
        assert_decimal("-0", 0, 1, 0)?;
        assert_decimal("12.000000000000000000", 12000000000000000000, 38, 18)?;
        Ok(())
    }

    fn expect_fail_parse(raw: &str, prec: u8, scale: u8) {
        let s = PrimitiveType::decimal(prec, scale).unwrap();
        match s.parse_scalar(raw) {
            Err(KernelError::ParseError(..)) => {}
            other => panic!("expected ParseError for {raw:?}, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_decimal_expect_fail() {
        expect_fail_parse("1.000", 3, 3);
        expect_fail_parse("iowjef", 1, 0);
        expect_fail_parse("123Ef", 1, 0);
        expect_fail_parse("1d2E3", 1, 0);
        expect_fail_parse("a", 1, 0);
        expect_fail_parse("2.a", 1, 1);
        expect_fail_parse("E45", 1, 0);
        expect_fail_parse("1.2.3", 1, 0);
        expect_fail_parse("1.2E1.3", 1, 0);
        expect_fail_parse("123.45", 5, 1);
        expect_fail_parse(".45", 5, 1);
        expect_fail_parse("+", 1, 0);
        expect_fail_parse("-", 1, 0);
        expect_fail_parse("0.-0", 2, 1);
        expect_fail_parse("--1.0", 1, 1);
        expect_fail_parse("+-1.0", 1, 1);
        expect_fail_parse("-+1.0", 1, 1);
        expect_fail_parse("++1.0", 1, 1);
        expect_fail_parse("1.0E1+", 1, 1);
        // overflow i8 for `scale`
        expect_fail_parse(
            "0.999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999",
            1,
            0,
        );
        // scale will be too small to fit in i8
        expect_fail_parse("0.E170141183460469231731687303715884105727", 1, 0);
    }

    #[test]
    fn test_arrays() {
        let array = Scalar::Array(ArrayData {
            tpe: ArrayType::new(DataType::INTEGER, false),
            elements: vec![Scalar::Integer(1), Scalar::Integer(2), Scalar::Integer(3)],
        });

        let array_op = Pred::binary(BinaryPredicateOp::In, lit(10), array.clone());
        let array_not_op = Pred::not(Pred::binary(BinaryPredicateOp::In, lit(10), array));
        let column_op = Pred::binary(BinaryPredicateOp::In, lit(PI), col!("item"));
        let column_not_op = Pred::not(Pred::binary(
            BinaryPredicateOp::In,
            lit("Cool"),
            col!("item"),
        ));
        assert_eq!(&format!("{array_op}"), "10 IN (1, 2, 3)");
        assert_eq!(&format!("{array_not_op}"), "NOT(10 IN (1, 2, 3))");
        assert_eq!(&format!("{column_op}"), "3.1415927 IN Column(item)");
        assert_eq!(&format!("{column_not_op}"), "NOT('Cool' IN Column(item))");
    }

    #[test]
    fn test_invalid_array() {
        assert_result_error_with_message(
            ArrayData::try_new(
                ArrayType::new(DataType::INTEGER, false),
                [Scalar::Integer(1), Scalar::String("s".to_string())],
            ),
            "Schema error: Array scalar type mismatch: expected integer, got string",
        );

        assert_result_error_with_message(
            ArrayData::try_new(ArrayType::new(DataType::INTEGER, false), [1.into(), None]),
            "Schema error: Array element cannot be null for non-nullable array",
        );
    }

    #[test]
    fn test_invalid_map() {
        // incorrect schema
        assert_result_error_with_message(
            MapData::try_new(
                MapType::new(DataType::STRING, DataType::INTEGER, false),
                [(Scalar::Integer(1), Scalar::String("s".to_string()))],
            ),
            "Schema error: Map scalar type mismatch: expected key type string, got key type integer",
        );

        // key must be non-null
        assert_result_error_with_message(
            MapData::try_new(
                MapType::new(DataType::STRING, DataType::STRING, true),
                [(
                    Scalar::Null(DataType::STRING),  // key
                    Scalar::String("s".to_string()), // val
                )],
            ),
            "Schema error: Map key cannot be null",
        );

        // val must be non-null if we have value_contains_null = false
        assert_result_error_with_message(
            MapData::try_new(
                MapType::new(DataType::STRING, DataType::STRING, false),
                [(
                    Scalar::String("s".to_string()), // key
                    Scalar::Null(DataType::STRING),  // val
                )],
            ),
            "Schema error: Null map value disallowed if map value_contains_null is false",
        );
    }

    #[rstest]
    #[case::seconds("2011-01-11 13:06:07", 1294751167000000)]
    #[case::fractional_seconds("2011-01-11 13:06:07.123456", 1294751167123456)]
    #[case::epoch("1970-01-01 00:00:00", 0)]
    fn test_timestamp_space_form_parse(
        #[values(PrimitiveType::Timestamp, PrimitiveType::TimestampNtz)] p_type: PrimitiveType,
        #[case] raw: &str,
        #[case] micros: i64,
    ) {
        let expected = match p_type {
            PrimitiveType::Timestamp => Scalar::Timestamp(micros),
            PrimitiveType::TimestampNtz => Scalar::TimestampNtz(micros),
            _ => unreachable!(),
        };
        assert_eq!(p_type.parse_scalar(raw).unwrap(), expected);
    }

    #[rstest]
    #[case::z_fractional("1971-07-22T03:06:40.678910Z", 49000000678910)]
    #[case::z_seconds("1971-07-22T03:06:40Z", 49000000000000)]
    #[case::z("2024-06-15T14:30:00Z", 1718461800000000)]
    #[case::lowercase_t_z("2024-06-15t14:30:00z", 1718461800000000)]
    #[case::zero_offset("2024-06-15T14:30:00+00:00", 1718461800000000)]
    #[case::negative_zero_offset("2024-06-15T14:30:00-00:00", 1718461800000000)]
    #[case::positive_offset("2024-06-15T14:30:00+05:00", 1718443800000000)] // 09:30:00Z
    #[case::negative_offset("2024-06-15T14:30:00-05:00", 1718479800000000)] // 19:30:00Z
    #[case::half_hour_offset("2024-06-15T14:30:00+05:30", 1718442000000000)] // 09:00:00Z
    #[case::colonless_offset("2024-06-15T14:30:00+0530", 1718442000000000)] // 09:00:00Z
    #[case::fractional_with_offset("2024-06-15T14:30:00.456+05:00", 1718443800456000)]
    #[case::space_separator_with_offset("2024-06-15 14:30:00+05:00", 1718443800000000)]
    #[case::pre_epoch_after_normalization("1970-01-01T00:00:00+05:00", -18000000000)]
    fn test_timestamp_iso8601_parse(#[case] raw: &str, #[case] micros: i64) {
        let scalar = PrimitiveType::Timestamp.parse_scalar(raw).unwrap();
        assert_eq!(scalar, Scalar::Timestamp(micros));
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[test]
    fn test_timestamp_nanos_parse() {
        let assert_timestamp_eq = |scalar_string, nanos| {
            let scalar = PrimitiveType::TimestampNanos
                .parse_scalar(scalar_string)
                .unwrap();
            assert_eq!(scalar, Scalar::TimestampNanos(nanos));
        };
        assert_timestamp_eq("1971-07-22T03:06:40.678910Z", 49000000678910000);
        assert_timestamp_eq("1970-01-01T00:00:00.1234567Z", 123456700);
        assert_timestamp_eq("1971-07-22T03:06:40.678910674Z", 49000000678910674);
        assert_timestamp_eq("1971-07-22T03:06:40Z", 49000000000000000);
        assert_timestamp_eq("2011-01-11 13:06:07", 1294751167000000000);
        assert_timestamp_eq("2011-01-11 13:06:07.123456", 1294751167123456000);
        assert_timestamp_eq("2011-01-11 13:06:07.1234567", 1294751167123456700);
        assert_timestamp_eq("2011-01-11 13:06:07.123456789", 1294751167123456789);
        assert_timestamp_eq("1970-01-01 00:00:00", 0);
        assert_timestamp_eq("2024-06-15T14:30:00+00:00", 1718461800000000000); // 14:30:00Z
        assert_timestamp_eq("2024-06-15T14:30:00+05:00", 1718443800000000000); // 09:30:00Z
        assert_timestamp_eq("2024-06-15T14:30:00-05:00", 1718479800000000000); // 19:30:00Z
        assert_timestamp_eq("2024-06-15T14:30:00+05:30", 1718442000000000000); // 09:00:00Z
        assert_timestamp_eq("2024-06-15T14:30:00+0530", 1718442000000000000); // 09:00:00Z
        assert_timestamp_eq("2024-06-15 14:30:00+05:00", 1718443800000000000); // space separator
        assert_timestamp_eq("1971-07-22T03:06:40.678910674+05:00", 48982000678910674);
        assert_timestamp_eq("1970-01-01T00:00:00+05:00", -18000000000000);
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[test]
    fn test_timestamp_nanos_ntz_parse() {
        let assert_timestamp_eq = |scalar_string, nanos| {
            let scalar = PrimitiveType::TimestampNanosNtz
                .parse_scalar(scalar_string)
                .unwrap();
            assert_eq!(scalar, Scalar::TimestampNanosNtz(nanos));
        };
        assert_timestamp_eq("2011-01-11 13:06:07", 1294751167000000000);
        assert_timestamp_eq("2011-01-11 13:06:07.123456", 1294751167123456000);
        assert_timestamp_eq("2011-01-11 13:06:07.1234567", 1294751167123456700);
        assert_timestamp_eq("2011-01-11 13:06:07.123456789", 1294751167123456789);
        assert_timestamp_eq("1970-01-01 00:00:00", 0);
    }

    #[rstest]
    // TimestampNtz has no ISO 8601 fallback: rejects Z, offsets, and date-only
    #[case::ntz_z_fractional(PrimitiveType::TimestampNtz, "1971-07-22T03:06:40.678910Z")]
    #[case::ntz_z(PrimitiveType::TimestampNtz, "1971-07-22T03:06:40Z")]
    #[case::ntz_offset(PrimitiveType::TimestampNtz, "2024-06-15T14:30:00+05:00")]
    #[case::ntz_space_offset(PrimitiveType::TimestampNtz, "2024-06-15 14:30:00+05:00")]
    #[case::ntz_date_only(PrimitiveType::TimestampNtz, "1971-07-22")]
    // Timestamp rejects date-only and the T-form without a trailing Z or offset
    #[case::date_only(PrimitiveType::Timestamp, "1971-07-22")]
    #[case::zoneless_t_form(PrimitiveType::Timestamp, "2024-06-15T14:30:00")]
    // out-of-range offsets and UTC normalizations that overflow chrono's datetime range
    // error cleanly rather than being misinterpreted
    #[case::offset_out_of_range(PrimitiveType::Timestamp, "2024-06-15T14:30:00+24:00")]
    #[case::normalization_overflow(PrimitiveType::Timestamp, "-262143-01-01T00:00:00+05:00")]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_date_only(PrimitiveType::TimestampNanos, "1971-07-22")
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_ntz_date_only(PrimitiveType::TimestampNanosNtz, "1971-07-22")
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_ntz_z(PrimitiveType::TimestampNanosNtz, "1971-07-22T03:06:40.678910Z")
    )]
    #[cfg_attr(
        feature = "nanosecond-timestamps",
        case::nanos_ntz_s_z(PrimitiveType::TimestampNanosNtz, "1971-07-22T03:06:40Z")
    )]
    fn test_timestamp_parse_fails(#[case] p_type: PrimitiveType, #[case] raw: &str) {
        assert!(p_type.parse_scalar(raw).is_err());
    }

    #[test]
    fn test_partial_cmp_integer() {
        test_partial_cmp(Scalar::Integer(1), Scalar::Integer(2), DataType::INTEGER);
    }

    /// Compare two scalars of the given datatype; a should be smaller than b.
    fn test_partial_cmp(a: Scalar, b: Scalar, dtype: DataType) {
        let null = Scalar::Null(dtype);

        assert_eq!(a.logical_partial_cmp(&b), Some(Ordering::Less));
        assert_eq!(b.logical_partial_cmp(&a), Some(Ordering::Greater));
        assert_eq!(a.logical_partial_cmp(&a), Some(Ordering::Equal));
        assert_eq!(b.logical_partial_cmp(&b), Some(Ordering::Equal));
        assert_eq!(a.logical_partial_cmp(&null), None);
        assert_eq!(null.logical_partial_cmp(&a), None);

        // assert that NULL values are incomparable
        assert_eq!(null.logical_partial_cmp(&null), None);
    }

    #[test]
    fn test_partial_eq_integer() {
        test_partial_eq(Scalar::Integer(1), Scalar::Integer(2), DataType::INTEGER);
    }

    /// Compare two scalars of the given datatype; a should be different than b.
    fn test_partial_eq(a: Scalar, b: Scalar, dtype: DataType) {
        let null = Scalar::Null(dtype);
        assert!(!a.logical_eq(&b));
        assert!(a.logical_eq(&a));
        assert!(!a.logical_eq(&null));
        assert!(!null.logical_eq(&a));

        // assert that NULL values are incomparable
        assert!(!null.logical_eq(&null));
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[test]
    fn test_partial_eq_cmp_timestamp_nanos() {
        test_partial_eq(
            Scalar::TimestampNanos(-123),
            Scalar::TimestampNanos(123),
            DataType::TIMESTAMP_NANOS,
        );
        test_partial_cmp(
            Scalar::TimestampNanos(-123),
            Scalar::TimestampNanos(123),
            DataType::TIMESTAMP_NANOS,
        );
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[test]
    fn test_partial_eq_cmp_timestamp_nanos_ntz() {
        test_partial_eq(
            Scalar::TimestampNanosNtz(-123),
            Scalar::TimestampNanosNtz(123),
            DataType::TIMESTAMP_NANOS_NTZ,
        );
        test_partial_cmp(
            Scalar::TimestampNanosNtz(-123),
            Scalar::TimestampNanosNtz(123),
            DataType::TIMESTAMP_NANOS_NTZ,
        );
    }

    fn assert_into_scalar_matches_to_data_type<T: IntoScalar>(value: T) {
        let scalar: Scalar = value.into();
        assert!(!scalar.is_null());
        assert_eq!(scalar.data_type(), T::to_data_type());
    }

    #[test]
    fn into_scalar_matches_to_data_type() {
        assert_into_scalar_matches_to_data_type(true);
        assert_into_scalar_matches_to_data_type(1i8);
        assert_into_scalar_matches_to_data_type(1i16);
        assert_into_scalar_matches_to_data_type(1i32);
        assert_into_scalar_matches_to_data_type(1i64);
        assert_into_scalar_matches_to_data_type(1.0f32);
        assert_into_scalar_matches_to_data_type(1.0f64);
        assert_into_scalar_matches_to_data_type("x".to_string());
        assert_into_scalar_matches_to_data_type(Arc::new("x".to_string()));
        assert_into_scalar_matches_to_data_type(Bytes::from_static(b"x"));
        assert_into_scalar_matches_to_data_type(TableFeature::DeletionVectors);

        assert_into_scalar_matches_to_data_type(vec![1i8, 2, 3]);
        assert_into_scalar_matches_to_data_type(vec![1, 2, 3]);
        assert_into_scalar_matches_to_data_type(vec![Some(1i32), None]);
        assert_into_scalar_matches_to_data_type(HashMap::from([
            ("key1".to_string(), 42i32),
            ("key2".to_string(), 100i32),
        ]));
        assert_into_scalar_matches_to_data_type(HashMap::from([
            ("key1".to_string(), Some(42i32)),
            ("key2".to_string(), None),
        ]));
    }

    #[rstest]
    #[case::unique(false)]
    #[case::shared(true)]
    fn arc_string_conversion_reuses_unique_buffer_and_copies_shared_buffer(#[case] shared: bool) {
        let value = Arc::new("value".to_string());
        let original_ptr = value.as_ptr();
        let other_owner = shared.then(|| value.clone());

        let Scalar::String(converted) = Scalar::from(value) else {
            panic!("Expected string scalar");
        };
        assert_eq!(converted, "value");
        if let Some(other_owner) = other_owner {
            assert_ne!(converted.as_ptr(), other_owner.as_ptr());
        } else {
            assert_eq!(converted.as_ptr(), original_ptr);
        }
    }

    #[test]
    fn test_hashmap_conversion() {
        // Create a simple HashMap with string keys and integer values
        let mut map = HashMap::new();
        map.insert("key1".to_string(), 42i32);
        map.insert("key2".to_string(), 100i32);

        // Convert HashMap to Scalar
        let scalar = Scalar::from(map);

        // Verify the scalar is of Map type
        assert!(matches!(scalar, Scalar::Map(_)));

        // Verify the data type
        let expected_map_type = MapType::new(DataType::STRING, DataType::INTEGER, false);
        assert_eq!(scalar.data_type(), DataType::from(expected_map_type));

        // Extract the MapData and verify contents
        let Scalar::Map(map_data) = scalar else {
            panic!("Expected Map scalar");
        };
        let pairs = map_data.pairs();
        assert_eq!(pairs.len(), 2);
        assert!(!map_data.map_type().value_contains_null());

        // Check that both expected pairs are present
        let entry1 = (Scalar::String("key1".to_string()), Scalar::Integer(42));
        let entry2 = (Scalar::String("key2".to_string()), Scalar::Integer(100));
        assert!(pairs.contains(&entry1), "Missing key1 -> 42 pair");
        assert!(pairs.contains(&entry2), "Missing key2 -> 100 pair");
    }

    #[test]
    fn test_hashmap_conversion_with_nullable_values() {
        // Create a HashMap with string keys and optional integer values
        let mut map = HashMap::new();
        map.insert("key1".to_string(), Some(42i32));
        map.insert("key2".to_string(), None);
        map.insert("key3".to_string(), Some(100i32));

        // Convert HashMap to Scalar
        let scalar = Scalar::from(map);

        // Verify the scalar is of Map type
        assert!(matches!(scalar, Scalar::Map(_)));

        // Verify the data type (should have value_contains_null = true)
        let expected_map_type = MapType::new(DataType::STRING, DataType::INTEGER, true);
        assert_eq!(scalar.data_type(), DataType::from(expected_map_type));

        // Extract the MapData and verify contents
        let Scalar::Map(map_data) = scalar else {
            panic!("Expected Map scalar");
        };
        let pairs = map_data.pairs();
        assert_eq!(pairs.len(), 3);
        assert!(map_data.map_type().value_contains_null());

        // Check that all expected pairs are present
        let entry1 = (Scalar::String("key1".to_string()), Scalar::Integer(42));
        let entry2 = (
            Scalar::String("key2".to_string()),
            Scalar::Null(DataType::INTEGER),
        );
        let entry3 = (Scalar::String("key3".to_string()), Scalar::Integer(100));
        assert!(pairs.contains(&entry1), "Missing key1 -> 42 pair");
        assert!(pairs.contains(&entry2), "Missing key2 -> null pair");
        assert!(pairs.contains(&entry3), "Missing key3 -> 100 pair");
    }

    #[test]
    fn test_vec_conversion() {
        // Create a simple Vec with integer values
        let vec = vec![42i32, 100i32, 200i32];

        // Convert Vec to Scalar
        let scalar = Scalar::from(vec);

        // Verify the scalar is of Array type
        assert!(matches!(scalar, Scalar::Array(_)));

        // Verify the data type
        let expected_array_type = ArrayType::new(DataType::INTEGER, false);
        assert_eq!(scalar.data_type(), DataType::from(expected_array_type));

        // Extract the ArrayData and verify contents
        let Scalar::Array(array_data) = scalar else {
            panic!("Expected Array scalar");
        };
        let elements = array_data.array_elements();
        assert_eq!(elements.len(), 3);
        assert!(!array_data.array_type().contains_null());

        // Check that all expected values are present
        assert_eq!(elements[0], Scalar::Integer(42));
        assert_eq!(elements[1], Scalar::Integer(100));
        assert_eq!(elements[2], Scalar::Integer(200));
    }

    #[test]
    fn test_vec_conversion_with_nullable_values() {
        // Create a Vec with optional integer values
        let vec = vec![Some(42i32), None, Some(100i32)];

        // Convert Vec to Scalar
        let scalar = Scalar::from(vec);

        // Verify the scalar is of Array type
        assert!(matches!(scalar, Scalar::Array(_)));

        // Verify the data type (should have contains_null = true)
        let expected_array_type = ArrayType::new(DataType::INTEGER, true);
        assert_eq!(scalar.data_type(), DataType::from(expected_array_type));

        // Extract the ArrayData and verify contents
        let Scalar::Array(array_data) = scalar else {
            panic!("Expected Array scalar");
        };

        let elements = array_data.array_elements();
        assert_eq!(elements.len(), 3);
        assert!(array_data.array_type().contains_null());

        // Check that all expected values are present
        assert_eq!(elements[0], Scalar::Integer(42));
        assert!(elements[1].is_null());
        assert_eq!(elements[2], Scalar::Integer(100));
    }

    #[test]
    fn test_vec_conversion_different_types() {
        // Test with string Vec
        let string_vec = vec!["hello".to_string(), "world".to_string()];
        let string_scalar = Scalar::from(string_vec);

        if let Scalar::Array(array_data) = string_scalar {
            let expected_array_type = ArrayType::new(DataType::STRING, false);
            assert_eq!(array_data.array_type(), &expected_array_type);
        } else {
            panic!("Expected Array scalar");
        }

        // Test with bool Vec
        let bool_vec = vec![true, false, true];
        let bool_scalar = Scalar::from(bool_vec);

        if let Scalar::Array(array_data) = bool_scalar {
            let expected_array_type = ArrayType::new(DataType::BOOLEAN, false);
            assert_eq!(array_data.array_type(), &expected_array_type);
        } else {
            panic!("Expected Array scalar");
        }
    }

    #[test]
    fn test_bytes_conversion() {
        // Test with non-empty bytes
        let bytes = bytes::Bytes::from(vec![1, 2, 3, 4, 5]);
        let scalar: Scalar = bytes.into();

        // Verify the scalar is of Binary type
        assert!(matches!(scalar, Scalar::Binary(_)));

        // Verify the data type
        assert_eq!(scalar.data_type(), DataType::BINARY);

        // Extract the binary data and verify contents
        if let Scalar::Binary(data) = scalar {
            assert_eq!(data, vec![1, 2, 3, 4, 5]);
        } else {
            panic!("Expected Binary scalar");
        }

        // Owned Vec moves into Binary without reallocation via slice.
        let owned = vec![9u8, 8, 7];
        let from_vec: Scalar = owned.into();
        assert_eq!(from_vec, Scalar::Binary(vec![9, 8, 7]));
        let from_slice: Scalar = [9u8, 8, 7].as_slice().into();
        assert_eq!(from_slice, Scalar::Binary(vec![9, 8, 7]));

        // Test with empty bytes
        let empty_bytes = bytes::Bytes::new();
        let empty_scalar: Scalar = empty_bytes.into();

        assert!(matches!(empty_scalar, Scalar::Binary(_)));
        if let Scalar::Binary(data) = empty_scalar {
            assert!(data.is_empty());
        } else {
            panic!("Expected Binary scalar");
        }
    }

    const INTERVAL_YM_LITERAL: &str = "INTERVAL '1-0' YEAR TO MONTH";
    const INTERVAL_YM_LITERAL_LARGER: &str = "INTERVAL '2-0' YEAR TO MONTH";
    const INTERVAL_DT_LITERAL: &str = "INTERVAL '0 01:00:00.000000' DAY TO SECOND";
    const INTERVAL_DT_LITERAL_LARGER: &str = "INTERVAL '0 02:00:00.000000' DAY TO SECOND";

    #[test]
    fn interval_parse_and_data_type() {
        let ym = PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
            .parse_scalar(INTERVAL_YM_LITERAL)
            .unwrap();
        assert_eq!(ym.data_type(), DataType::INTERVAL_YEAR_MONTH);

        let dt = PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
            .parse_scalar(INTERVAL_DT_LITERAL)
            .unwrap();
        assert_eq!(dt.data_type(), DataType::INTERVAL_DAY_TIME);
    }

    #[test]
    fn interval_logical_partial_cmp() {
        let ym = PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
            .parse_scalar(INTERVAL_YM_LITERAL)
            .unwrap();
        let ym_larger =
            PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
                .parse_scalar(INTERVAL_YM_LITERAL_LARGER)
                .unwrap();
        assert_eq!(ym.logical_partial_cmp(&ym_larger), Some(Ordering::Less));
        assert_eq!(ym_larger.logical_partial_cmp(&ym), Some(Ordering::Greater));
        assert_eq!(ym.logical_partial_cmp(&ym), Some(Ordering::Equal));

        let dt = PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
            .parse_scalar(INTERVAL_DT_LITERAL)
            .unwrap();
        let dt_larger =
            PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
                .parse_scalar(INTERVAL_DT_LITERAL_LARGER)
                .unwrap();
        assert_eq!(dt.logical_partial_cmp(&dt_larger), Some(Ordering::Less));

        // Comparison is defined only within a family; everything else is incomparable.
        assert_eq!(ym.logical_partial_cmp(&dt), None);
        assert_eq!(ym.logical_partial_cmp(&Scalar::Integer(0)), None);
    }

    #[test]
    fn interval_logical_eq() {
        let ym = PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
            .parse_scalar(INTERVAL_YM_LITERAL)
            .unwrap();
        let ym_same =
            PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
                .parse_scalar(INTERVAL_YM_LITERAL)
                .unwrap();
        assert!(ym.logical_eq(&ym_same));
        // SQL NULL semantics: NULL is not equal to anything, including a like-typed value.
        assert!(!ym.logical_eq(&Scalar::null(DataType::INTERVAL_YEAR_MONTH)));
    }

    #[test]
    fn interval_year_month_structural_and_logical_equality_differ() {
        let year = Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalYear).unwrap();
        let month =
            Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalMonth).unwrap();
        let full =
            Scalar::interval_year_month(24, IntervalYearToMonthType::IntervalYearToMonth).unwrap();

        assert!(year.logical_eq(&month));
        assert!(month.logical_eq(&full));
        assert_eq!(year.logical_partial_cmp(&full), Some(Ordering::Equal));

        assert_ne!(year, month);
        assert!(!year.physical_eq(&month));
        assert_eq!(
            year.logical_partial_cmp(
                &Scalar::interval_day_time(24, IntervalDayToSecondType::IntervalDayToSecond)
                    .unwrap()
            ),
            None
        );
        assert_eq!(
            year.logical_partial_cmp(&Scalar::null(year.data_type())),
            None
        );
    }

    #[test]
    fn interval_day_time_structural_and_logical_equality_differ() {
        let hour = Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalHour)
            .unwrap();
        let day = Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay)
            .unwrap();
        let full =
            Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDayToSecond)
                .unwrap();

        assert!(day.logical_eq(&hour));
        assert!(hour.logical_eq(&full));
        assert_eq!(day.logical_partial_cmp(&full), Some(Ordering::Equal));
        assert_ne!(day, hour);
        assert!(!day.physical_eq(&hour));
        assert_eq!(day.logical_partial_cmp(&Scalar::Integer(0)), None);
        assert_eq!(
            day.logical_partial_cmp(&Scalar::null(day.data_type())),
            None
        );
    }

    #[rstest]
    fn interval_year_month_from_months_preserves_full_range(
        #[values(0, 17, -13, 24, -24, i32::MIN, i32::MAX)] months: i32,
    ) {
        let data = IntervalYearMonthData::from(months);
        assert_eq!(data.months(), months);
        assert_eq!(data.ty(), &IntervalYearToMonthType::IntervalYearToMonth);
    }

    #[rstest]
    fn interval_year_month_payload_requires_whole_years(
        #[values(0, -13, 24, -24, i32::MIN, i32::MAX)] months: i32,
        #[values(
            IntervalYearToMonthType::IntervalYear,
            IntervalYearToMonthType::IntervalMonth,
            IntervalYearToMonthType::IntervalYearToMonth
        )]
        dtype: IntervalYearToMonthType,
    ) {
        let payload = IntervalYearMonthData::try_new(months, dtype);
        let scalar = Scalar::interval_year_month(months, dtype);
        if dtype == IntervalYearToMonthType::IntervalYear && months % MONTHS_PER_YEAR != 0 {
            assert!(matches!(
                payload.unwrap_err(),
                KernelError::InvalidInterval(_)
            ));
            assert!(matches!(
                scalar.unwrap_err(),
                KernelError::InvalidInterval(_)
            ));
            return;
        }
        let data = payload.unwrap();
        assert_eq!(data.months(), months);
        assert_eq!(data.ty(), &dtype);
        assert_eq!(
            scalar.unwrap().data_type(),
            DataType::interval_year_month(dtype)
        );
    }

    #[rstest]
    #[case(26)]
    #[case(-13)]
    fn interval_year_month_constructor_rejects_unaligned_years(#[case] months: i32) {
        let err =
            Scalar::interval_year_month(months, IntervalYearToMonthType::IntervalYear).unwrap_err();
        assert!(
            matches!(err, KernelError::InvalidInterval(message) if message.contains("not divisible by 12"))
        );
    }

    #[rstest]
    fn interval_year_month_deserialization_rejects_unaligned_years(
        #[values(13, -13, i32::MIN, i32::MAX)] months: i32,
        #[values(false, true)] inside_scalar: bool,
    ) {
        let payload = serde_json::json!({ "months": months, "ty": "interval year" });
        let err = if inside_scalar {
            serde_json::from_value::<Scalar>(serde_json::json!({ "IntervalYearMonth": payload }))
                .unwrap_err()
        } else {
            serde_json::from_value::<IntervalYearMonthData>(payload).unwrap_err()
        };
        assert!(err.to_string().contains("not divisible by 12"));
    }

    #[rstest]
    #[case::year_zero(0, IntervalYearToMonthType::IntervalYear)]
    #[case::year_positive(24, IntervalYearToMonthType::IntervalYear)]
    #[case::year_negative(-24, IntervalYearToMonthType::IntervalYear)]
    #[case::year_min_aligned(-2_147_483_640, IntervalYearToMonthType::IntervalYear)]
    #[case::year_max_aligned(2_147_483_640, IntervalYearToMonthType::IntervalYear)]
    #[case::month_positive(13, IntervalYearToMonthType::IntervalMonth)]
    #[case::month_negative(-13, IntervalYearToMonthType::IntervalMonth)]
    #[case::month_min(i32::MIN, IntervalYearToMonthType::IntervalMonth)]
    #[case::month_max(i32::MAX, IntervalYearToMonthType::IntervalMonth)]
    #[case::full_positive(13, IntervalYearToMonthType::IntervalYearToMonth)]
    #[case::full_negative(-13, IntervalYearToMonthType::IntervalYearToMonth)]
    #[case::full_min(i32::MIN, IntervalYearToMonthType::IntervalYearToMonth)]
    #[case::full_max(i32::MAX, IntervalYearToMonthType::IntervalYearToMonth)]
    fn interval_year_month_serde_preserves_payload_and_qualifier(
        #[case] months: i32,
        #[case] ty: IntervalYearToMonthType,
        #[values(false, true)] inside_scalar: bool,
    ) {
        let payload = serde_json::json!({ "months": months, "ty": ty });
        if inside_scalar {
            let serialized = serde_json::json!({ "IntervalYearMonth": payload });
            let scalar: Scalar = serde_json::from_value(serialized.clone()).unwrap();
            assert_eq!(scalar, Scalar::interval_year_month(months, ty).unwrap());
            assert_eq!(serde_json::to_value(scalar).unwrap(), serialized);
        } else {
            let data: IntervalYearMonthData = serde_json::from_value(payload.clone()).unwrap();
            assert_eq!(data.months(), months);
            assert_eq!(data.ty(), &ty);
            assert_eq!(serde_json::to_value(data).unwrap(), payload);
        }
    }

    #[rstest]
    fn interval_day_time_payload_requires_end_unit_alignment(
        #[values(
            0,
            -1,
            60_000_000,
            60_000_001,
            3_600_000_000,
            86_400_000_000,
            i64::MIN,
            i64::MAX
        )]
        micros: i64,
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
        dtype: IntervalDayToSecondType,
    ) {
        let payload = IntervalDayTimeData::try_new(micros, dtype);
        let scalar = Scalar::interval_day_time(micros, dtype);
        let serialized_data = serde_json::json!({ "micros": micros, "ty": dtype });
        let deserialized_data =
            serde_json::from_value::<IntervalDayTimeData>(serialized_data.clone());
        let deserialized_scalar = serde_json::from_value::<Scalar>(
            serde_json::json!({ "IntervalDayTime": serialized_data }),
        );
        if micros % dtype.unit_micros() != 0 {
            assert!(matches!(
                payload.unwrap_err(),
                KernelError::InvalidInterval(_)
            ));
            assert!(matches!(
                scalar.unwrap_err(),
                KernelError::InvalidInterval(_)
            ));
            assert!(
                deserialized_data
                    .unwrap_err()
                    .to_string()
                    .contains("not divisible")
            );
            assert!(
                deserialized_scalar
                    .unwrap_err()
                    .to_string()
                    .contains("not divisible")
            );
            return;
        }
        let data = payload.unwrap();
        let scalar = scalar.unwrap();
        assert_eq!(data.micros(), micros);
        assert_eq!(data.ty(), &dtype);
        assert_eq!(scalar.data_type(), DataType::interval_day_time(dtype));
        assert_eq!(deserialized_data.unwrap(), data);
        assert_eq!(deserialized_scalar.unwrap(), scalar);
    }

    #[rstest]
    fn interval_day_time_from_micros_preserves_full_range(
        #[values(0, 1, -1, 86_400_000_001, i64::MIN, i64::MAX)] micros: i64,
    ) {
        let data = IntervalDayTimeData::from(micros);
        assert_eq!(data.micros(), micros);
        assert_eq!(data.ty(), &IntervalDayToSecondType::IntervalDayToSecond);
    }

    #[rstest]
    #[case::day_zero(0, IntervalDayToSecondType::IntervalDay)]
    #[case::day_positive(86_400_000_000, IntervalDayToSecondType::IntervalDay)]
    #[case::day_negative(-86_400_000_000, IntervalDayToSecondType::IntervalDay)]
    #[case::day_min_aligned(
        i64::MIN / 86_400_000_000 * 86_400_000_000,
        IntervalDayToSecondType::IntervalDay
    )]
    #[case::day_max_aligned(
        i64::MAX / 86_400_000_000 * 86_400_000_000,
        IntervalDayToSecondType::IntervalDay
    )]
    #[case::hour(93_600_000_000, IntervalDayToSecondType::IntervalHour)]
    #[case::minute(93_780_000_000, IntervalDayToSecondType::IntervalMinute)]
    #[case::second(93_784_500_000, IntervalDayToSecondType::IntervalSecond)]
    #[case::day_hour(93_600_000_000, IntervalDayToSecondType::IntervalDayToHour)]
    #[case::day_minute(93_780_000_000, IntervalDayToSecondType::IntervalDayToMinute)]
    #[case::day_second(93_784_500_000, IntervalDayToSecondType::IntervalDayToSecond)]
    #[case::hour_minute(93_780_000_000, IntervalDayToSecondType::IntervalHourToMinute)]
    #[case::hour_second(93_784_500_000, IntervalDayToSecondType::IntervalHourToSecond)]
    #[case::minute_second(93_784_500_000, IntervalDayToSecondType::IntervalMinuteToSecond)]
    #[case::second_min(i64::MIN, IntervalDayToSecondType::IntervalSecond)]
    #[case::full_max(i64::MAX, IntervalDayToSecondType::IntervalDayToSecond)]
    fn interval_day_time_serde_preserves_payload_and_qualifier(
        #[case] micros: i64,
        #[case] ty: IntervalDayToSecondType,
        #[values(false, true)] inside_scalar: bool,
    ) {
        let payload = serde_json::json!({ "micros": micros, "ty": ty });
        if inside_scalar {
            let serialized = serde_json::json!({ "IntervalDayTime": payload });
            let scalar: Scalar = serde_json::from_value(serialized.clone()).unwrap();
            assert_eq!(scalar, Scalar::interval_day_time(micros, ty).unwrap());
            assert_eq!(serde_json::to_value(scalar).unwrap(), serialized);
        } else {
            let data: IntervalDayTimeData = serde_json::from_value(payload.clone()).unwrap();
            assert_eq!(data.micros(), micros);
            assert_eq!(data.ty(), &ty);
            assert_eq!(serde_json::to_value(data).unwrap(), payload);
        }
    }

    #[rstest]
    #[case::year(IntervalYearToMonthType::IntervalYear, "INTERVAL '2' YEAR", 24)]
    #[case::month(IntervalYearToMonthType::IntervalMonth, "INTERVAL '24' MONTH", 24)]
    #[case::year_to_month(
        IntervalYearToMonthType::IntervalYearToMonth,
        "INTERVAL '2-6' YEAR TO MONTH",
        30
    )]
    fn interval_year_month_parser_requires_matching_qualifier(
        #[case] dtype: IntervalYearToMonthType,
        #[case] literal: &str,
        #[case] months: i32,
    ) {
        let primitive = PrimitiveType::interval_year_month(dtype);
        assert_eq!(
            primitive.parse_scalar(literal).unwrap(),
            Scalar::interval_year_month(months, dtype).unwrap()
        );
    }

    #[rstest]
    #[case::year_as_month(IntervalYearToMonthType::IntervalMonth, "INTERVAL '2' YEAR")]
    #[case::year_as_full(IntervalYearToMonthType::IntervalYearToMonth, "INTERVAL '2' YEAR")]
    #[case::month_as_year(IntervalYearToMonthType::IntervalYear, "INTERVAL '24' MONTH")]
    #[case::month_as_full(IntervalYearToMonthType::IntervalYearToMonth, "INTERVAL '24' MONTH")]
    #[case::full_as_year(IntervalYearToMonthType::IntervalYear, "INTERVAL '2-0' YEAR TO MONTH")]
    #[case::full_as_month(IntervalYearToMonthType::IntervalMonth, "INTERVAL '2-0' YEAR TO MONTH")]
    fn interval_year_month_parser_rejects_cross_qualifier_literal(
        #[case] dtype: IntervalYearToMonthType,
        #[case] literal: &str,
    ) {
        let primitive = PrimitiveType::interval_year_month(dtype);
        let err = primitive.parse_scalar(literal).unwrap_err();
        assert!(
            matches!(err, KernelError::ParseError(raw, ty) if raw == literal && ty == DataType::interval_year_month(dtype))
        );
    }

    #[rstest]
    #[case::day_as_hour(IntervalDayToSecondType::IntervalDay, "INTERVAL '24' HOUR")]
    #[case::hour_as_day(IntervalDayToSecondType::IntervalHour, "INTERVAL '1' DAY")]
    #[case::day_to_second_as_second(
        IntervalDayToSecondType::IntervalDayToSecond,
        "INTERVAL '86400' SECOND"
    )]
    #[case::minute_to_second_as_minute(
        IntervalDayToSecondType::IntervalMinuteToSecond,
        "INTERVAL '1' MINUTE"
    )]
    fn interval_day_time_parser_rejects_cross_qualifier_literal(
        #[case] dtype: IntervalDayToSecondType,
        #[case] literal: &str,
    ) {
        let err = PrimitiveType::interval_day_time(dtype)
            .parse_scalar(literal)
            .unwrap_err();
        assert!(
            matches!(err, KernelError::ParseError(raw, ty) if raw == literal && ty == DataType::interval_day_time(dtype))
        );
    }

    #[test]
    fn test_year_month_interval_literal_parse() {
        // Values observed in the DAT intv_003 workload, plus negatives and zero.
        let cases = [
            ("INTERVAL '1-0' YEAR TO MONTH", 12),
            ("INTERVAL '2-6' YEAR TO MONTH", 30),
            ("INTERVAL '0-0' YEAR TO MONTH", 0),
            ("INTERVAL '0-11' YEAR TO MONTH", 11),
            ("INTERVAL '-1-6' YEAR TO MONTH", -18),
        ];
        for (literal, months) in cases {
            assert_eq!(
                PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
                    .parse_scalar(literal)
                    .unwrap(),
                Scalar::interval_year_month(months, IntervalYearToMonthType::IntervalYearToMonth)
                    .unwrap(),
                "parsing {literal}"
            );
        }
    }

    #[test]
    fn test_day_time_interval_literal_parse() {
        let cases = [
            ("INTERVAL '0 00:00:00.000000' DAY TO SECOND", 0_i64),
            (
                "INTERVAL '1 12:30:45.000000' DAY TO SECOND",
                131_445_000_000,
            ),
            ("INTERVAL '0 00:00:00.000005' DAY TO SECOND", 5),
            (
                "INTERVAL '-1 00:00:00.000000' DAY TO SECOND",
                -86_400_000_000,
            ),
        ];
        for (literal, micros) in cases {
            assert_eq!(
                PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
                    .parse_scalar(literal)
                    .unwrap(),
                Scalar::interval_day_time(micros, IntervalDayToSecondType::IntervalDayToSecond)
                    .unwrap(),
                "parsing {literal}"
            );
        }
        // Fractional seconds shorter than 6 digits are right-padded to microseconds.
        assert_eq!(
            PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
                .parse_scalar("INTERVAL '0 00:00:00.5' DAY TO SECOND")
                .unwrap(),
            Scalar::interval_day_time(500_000, IntervalDayToSecondType::IntervalDayToSecond)
                .unwrap()
        );
    }

    #[test]
    fn test_interval_literal_parse_rejects_malformed() {
        for bad in [
            "1-0",                              // missing INTERVAL/unit
            "INTERVAL '1-0' DAY TO SECOND",     // unit mismatch
            "INTERVAL 'x-0' YEAR TO MONTH",     // non-numeric
            "INTERVAL '1' YEAR TO MONTH",       // missing '-'
            "INTERVAL '1-12' YEAR TO MONTH",    // month field out of range
            "INTERVAL '+5' YEAR",               // leading plus sign
            "INTERVAL '1-+5' YEAR TO MONTH",    // embedded plus sign
            "INTERVAL '1 12:30' DAY TO SECOND", // missing seconds field
            "INTERVAL '0.+5' SECOND",           // fractional plus sign
            "INTERVAL '0 00:00:00.123456xyz' DAY TO SECOND",
            "INTERVAL '5.' SECOND",
            "INTERVAL '0.123456.789' SECOND",
        ] {
            assert!(
                PrimitiveType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth)
                    .parse_scalar(bad)
                    .is_err()
                    && PrimitiveType::interval_day_time(
                        IntervalDayToSecondType::IntervalDayToSecond
                    )
                    .parse_scalar(bad)
                    .is_err(),
                "expected {bad} to fail parsing as both interval families"
            );
        }
    }

    #[rstest]
    #[case("INTERVAL '1 24' DAY TO HOUR")]
    #[case("INTERVAL '1 00:60' DAY TO MINUTE")]
    #[case("INTERVAL '1 00:00:60' DAY TO SECOND")]
    #[case("INTERVAL '00:60' HOUR TO MINUTE")]
    #[case("INTERVAL '00:00:60' HOUR TO SECOND")]
    #[case("INTERVAL '00:60' MINUTE TO SECOND")]
    #[case("INTERVAL '1 02:03:04:05' DAY TO SECOND")]
    fn test_day_time_interval_rejects_out_of_range_subordinate(#[case] bad: &str) {
        assert!(
            PrimitiveType::interval_day_time(IntervalDayToSecondType::IntervalDayToSecond)
                .parse_scalar(bad)
                .is_err(),
            "{bad}"
        );
    }

    #[rstest]
    #[case(
        "INTERVAL '1' YEAR",
        Scalar::interval_year_month(12, IntervalYearToMonthType::IntervalYear).unwrap()
    )]
    #[case(
        "INTERVAL '-1' YEAR",
        Scalar::interval_year_month(-12, IntervalYearToMonthType::IntervalYear).unwrap()
    )]
    #[case(
        "INTERVAL '-6' MONTH",
        Scalar::interval_year_month(-6, IntervalYearToMonthType::IntervalMonth).unwrap()
    )]
    #[case(
        "INTERVAL '2-6' YEAR TO MONTH",
        Scalar::interval_year_month(30, IntervalYearToMonthType::IntervalYearToMonth).unwrap()
    )]
    #[case(
        "INTERVAL '-1-6' YEAR TO MONTH",
        Scalar::interval_year_month(-18, IntervalYearToMonthType::IntervalYearToMonth).unwrap()
    )]
    #[case("INTERVAL '1' DAY", Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay).unwrap())]
    #[case("INTERVAL '25' HOUR", Scalar::interval_day_time(90_000_000_000, IntervalDayToSecondType::IntervalHour).unwrap())]
    #[case("INTERVAL '90' MINUTE", Scalar::interval_day_time(5_400_000_000, IntervalDayToSecondType::IntervalMinute).unwrap())]
    #[case("INTERVAL '1.5' SECOND", Scalar::interval_day_time(1_500_000, IntervalDayToSecondType::IntervalSecond).unwrap())]
    #[case("INTERVAL '1 02' DAY TO HOUR", Scalar::interval_day_time(93_600_000_000, IntervalDayToSecondType::IntervalDayToHour).unwrap())]
    #[case(
        "INTERVAL '1 02:03' DAY TO MINUTE",
        Scalar::interval_day_time(93_780_000_000, IntervalDayToSecondType::IntervalDayToMinute).unwrap()
    )]
    #[case(
        "INTERVAL '1 02:03:04.5' DAY TO SECOND",
        Scalar::interval_day_time(93_784_500_000, IntervalDayToSecondType::IntervalDayToSecond).unwrap()
    )]
    #[case(
        "INTERVAL '25:30' HOUR TO MINUTE",
        Scalar::interval_day_time(91_800_000_000, IntervalDayToSecondType::IntervalHourToMinute).unwrap()
    )]
    #[case(
        "INTERVAL '25:30:45.25' HOUR TO SECOND",
        Scalar::interval_day_time(91_845_250_000, IntervalDayToSecondType::IntervalHourToSecond).unwrap()
    )]
    #[case(
        "INTERVAL '90:45.25' MINUTE TO SECOND",
        Scalar::interval_day_time(5_445_250_000, IntervalDayToSecondType::IntervalMinuteToSecond).unwrap()
    )]
    fn test_narrowed_interval_literal_parse(#[case] literal: &str, #[case] expected: Scalar) {
        assert_eq!(
            expected
                .data_type()
                .as_primitive_opt()
                .unwrap()
                .parse_scalar(literal)
                .unwrap(),
            expected
        );
    }

    #[test]
    fn test_interval_literal_overflow_rejected() {
        let year_month = IntervalYearToMonthType::IntervalYearToMonth;
        for literal in [
            "INTERVAL '178956970-8' YEAR TO MONTH",
            "INTERVAL '-178956970-9' YEAR TO MONTH",
        ] {
            let err = parse_year_month_interval(literal, year_month).unwrap_err();
            assert!(
                matches!(err, KernelError::ParseError(raw, ty) if raw == literal && ty == DataType::interval_year_month(year_month))
            );
        }
        let second = IntervalDayToSecondType::IntervalSecond;
        for literal in [
            "INTERVAL '9223372036854.775808' SECOND",
            "INTERVAL '-9223372036854.775809' SECOND",
        ] {
            let err = parse_day_time_interval(literal, second).unwrap_err();
            assert!(
                matches!(err, KernelError::ParseError(raw, ty) if raw == literal && ty == DataType::interval_day_time(second))
            );
        }
    }

    #[test]
    fn test_interval_literal_case_whitespace_and_fraction_truncation() {
        assert_eq!(
            parse_year_month_interval(
                "  interval   '1-0'   year   to   month  ",
                IntervalYearToMonthType::IntervalYearToMonth,
            )
            .unwrap(),
            Scalar::interval_year_month(12, IntervalYearToMonthType::IntervalYearToMonth).unwrap()
        );
        assert_eq!(
            parse_day_time_interval(
                "INTERVAL '0.1234567' SECOND",
                IntervalDayToSecondType::IntervalSecond
            )
            .unwrap(),
            Scalar::interval_day_time(123_456, IntervalDayToSecondType::IntervalSecond).unwrap()
        );
    }

    /// `TryFrom<Scalar>` must invert `Into<Scalar>` and produce the expected data type.
    fn assert_round_trip<T>(value: T, expected_type: impl Into<DataType>)
    where
        T: Clone + Debug + PartialEq + Into<Scalar> + TryFrom<Scalar, Error = KernelError>,
    {
        let scalar: Scalar = value.clone().into();
        assert_eq!(scalar.data_type(), expected_type.into());
        assert_eq!(T::try_from(scalar).unwrap(), value);
    }

    #[test]
    fn scalar_conversions_round_trip() {
        assert_round_trip(1i8, DataType::BYTE);
        assert_round_trip(2i16, DataType::SHORT);
        assert_round_trip(3i32, DataType::INTEGER);
        assert_round_trip(4i64, DataType::LONG);
        assert_round_trip(PI, DataType::FLOAT);
        assert_round_trip(6.0f64, DataType::DOUBLE);
        assert_round_trip(true, DataType::BOOLEAN);
        assert_round_trip("seven".to_string(), DataType::STRING);
        assert_round_trip(Bytes::from_static(b"eight"), DataType::BINARY);
        let decimal_type = DecimalType::try_new(2, 1).unwrap();
        assert_round_trip(DecimalData::try_new(9, decimal_type).unwrap(), decimal_type);
        assert_round_trip(vec![10i32, 11], ArrayType::new(DataType::INTEGER, false));
        assert_round_trip(
            vec![Some(12i32), None],
            ArrayType::new(DataType::INTEGER, true),
        );
        assert_round_trip(
            HashMap::from([("k".to_string(), "v".to_string())]),
            MapType::new(DataType::STRING, DataType::STRING, false),
        );
        assert_round_trip(
            HashMap::from([("k".to_string(), None as Option<String>)]),
            MapType::new(DataType::STRING, DataType::STRING, true),
        );
        assert_round_trip(Some(13i32), DataType::INTEGER);
        assert_round_trip(None::<i32>, DataType::INTEGER);
    }

    #[rstest]
    #[case::long(Scalar::Long(1), "expected i32, found long")]
    #[case::date(Scalar::Date(1), "expected i32, found date")]
    #[case::interval_year_month(
        Scalar::interval_year_month(1, IntervalYearToMonthType::IntervalYearToMonth).unwrap(),
        "expected i32, found interval_year_month"
    )]
    #[case::string(Scalar::from("1"), "expected i32, found string")]
    #[case::null(Scalar::null(DataType::INTEGER), "expected i32, found null")]
    fn i32_conversion_rejects_other_variants(#[case] scalar: Scalar, #[case] expected: &str) {
        assert_result_error_with_message(i32::try_from(scalar), expected);
    }

    #[rstest]
    #[case::timestamp(Scalar::Timestamp(1), "expected i64, found timestamp")]
    #[case::timestamp_ntz(Scalar::TimestampNtz(1), "expected i64, found timestamp_ntz")]
    #[case::interval_day_time(Scalar::interval_day_time(1, IntervalDayToSecondType::IntervalDayToSecond).unwrap(), "expected i64, found interval_day_time")]
    #[case::integer(Scalar::Integer(1), "expected i64, found integer")]
    fn i64_conversion_rejects_other_variants(#[case] scalar: Scalar, #[case] expected: &str) {
        assert_result_error_with_message(i64::try_from(scalar), expected);
    }

    #[rstest]
    #[case::integer(Option::<i32>::try_from, DataType::INTEGER, None)]
    #[case::wrong_primitive(Option::<i32>::try_from, DataType::STRING, Some("expected integer, found string"))]
    #[case::derived_struct(Option::<Address>::try_from, Address::to_schema().into(), None)]
    #[case::wrong_struct_type(Option::<Address>::try_from, DataType::STRING, Some("expected struct, found string"))]
    #[case::reordered_fields(Option::<Address>::try_from,
        schema! { nullable "zip": INTEGER, not_null "city": STRING }.into(), None)]
    #[case::changed_nullability(Option::<Address>::try_from,
        schema! { nullable "city": STRING, nullable "zip": INTEGER }.into(),
        Some("expected struct, found struct"))]
    #[case::changed_metadata(Option::<Address>::try_from,
        schema! {
            (StructField::not_null("city", DataType::STRING).with_metadata([("key", "value")])),
            nullable "zip": INTEGER,
        }.into(), Some("expected struct, found struct"))]
    fn null_option_requires_matching_element_data_type<T: Debug>(
        #[case] decode: fn(Scalar) -> KernelResult<Option<T>>,
        #[case] data_type: DataType,
        #[case] expected_error: Option<&str>,
    ) {
        let result = decode(Scalar::null(data_type));
        match expected_error {
            Some(message) => assert_result_error_with_message(result, message),
            None => assert!(result.unwrap().is_none()),
        }
    }

    #[test]
    fn array_with_nulls_requires_optional_element_type() {
        let scalar = Scalar::from(vec![Some(1i32), None]);
        assert_result_error_with_message(
            Vec::<i32>::try_from(scalar),
            "expected array<integer, contains_null=false>, found array<integer, contains_null=true>",
        );
    }

    #[derive(Clone, Debug, PartialEq, ToSchema, IntoStructData, TryFromStructData)]
    struct Address {
        city: String,
        zip: Option<i32>,
    }

    #[derive(Clone, Debug, PartialEq, ToSchema, IntoStructData, TryFromStructData)]
    struct Person {
        id: i32,
        address: Address,
        display_names: Vec<String>,
    }

    #[derive(ToSchema, IntoStructData)]
    struct OptionalFeatures {
        features: Option<Vec<TableFeature>>,
    }

    #[derive(IntoStructData)]
    struct NullableMapValues {
        #[allow_null_container_values]
        values: HashMap<String, String>,
    }

    impl ToSchema for NullableMapValues {
        fn schema_ref() -> &'static SchemaRef {
            static SCHEMA_INFO: LazyLock<SchemaRef> = lazy_schema_ref! {
                not_null "values": { STRING => nullable STRING }
            };
            &SCHEMA_INFO
        }

        fn leaf_columns() -> &'static ColumnNamesAndTypes {
            static LEAF_COLUMNS: LazyLock<ColumnNamesAndTypes> =
                LazyLock::new(|| NullableMapValues::schema_ref().leaves(None));
            &LEAF_COLUMNS
        }
    }

    #[derive(ToSchema, IntoStructData)]
    struct OptionalNullableMapValues {
        #[allow_null_container_values]
        values: Option<HashMap<String, String>>,
    }

    fn test_person() -> Person {
        Person {
            id: 1,
            address: Address {
                city: "NYC".to_string(),
                zip: None,
            },
            display_names: vec!["ace".to_string()],
        }
    }

    #[test]
    fn derived_struct_conversions_round_trip() {
        assert_round_trip(test_person(), Person::to_schema());
    }

    #[rstest]
    #[case::empty(StructData::try_new(schema_ref! {}, vec![]).unwrap())]
    #[case::nested(StructData::from(test_person()))]
    fn struct_data_shares_schema_and_preserves_serialization(#[case] data: StructData) {
        assert!(Arc::ptr_eq(data.schema(), data.clone().schema()));
        let expected = serde_json::json!({
            "fields": data.fields().collect::<Vec<_>>(),
            "values": data.values(),
        });
        let serialized = serde_json::to_value(&data).unwrap();
        assert_eq!(serialized, expected);
        assert_eq!(
            serde_json::from_value::<StructData>(serialized).unwrap(),
            data
        );
    }

    #[test]
    fn struct_data_equality_preserves_field_order() {
        let a = StructData::try_new(
            schema_ref! { not_null "a": INTEGER, not_null "b": INTEGER },
            vec![1.into(), 1.into()],
        )
        .unwrap();
        let b = StructData::try_new(
            schema_ref! { not_null "b": INTEGER, not_null "a": INTEGER },
            vec![1.into(), 1.into()],
        )
        .unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn derived_struct_conversion_preserves_nullable_map_value_type() {
        let data: StructData = NullableMapValues {
            values: HashMap::from([("key".to_string(), "value".to_string())]),
        }
        .into();
        let [Scalar::Map(values)] = data.values() else {
            panic!("expected one map value");
        };
        assert!(values.map_type().value_contains_null());
        StructData::try_new(data.schema().clone(), data.values().to_vec())
            .expect("derived value must match its declared schema");
    }

    #[rstest]
    #[case::absent(None)]
    #[case::empty(Some(HashMap::new()))]
    #[case::present(Some(HashMap::from([("key".to_string(), "value".to_string())])))]
    fn derived_optional_struct_conversion_preserves_nullable_map_value_type(
        #[case] values: Option<HashMap<String, String>>,
    ) {
        let data: StructData = OptionalNullableMapValues {
            values: values.clone(),
        }
        .into();
        StructData::try_new(data.schema().clone(), data.values().to_vec())
            .expect("derived value must match its declared schema");
        match (values, &data.values()[0]) {
            (None, Scalar::Null(_)) => {}
            (Some(expected), Scalar::Map(actual)) => {
                assert_eq!(actual.pairs().len(), expected.len());
                for (key, value) in expected {
                    assert!(actual.pairs().contains(&(key.into(), value.into())));
                }
            }
            (expected, actual) => panic!("expected {expected:?}, got {actual:?}"),
        }
    }

    #[test]
    fn derived_struct_conversion_distinguishes_absent_and_empty_arrays() {
        let Scalar::Struct(absent) = Scalar::from(OptionalFeatures { features: None }) else {
            unreachable!()
        };
        let Scalar::Struct(empty) = Scalar::from(OptionalFeatures {
            features: Some(vec![]),
        }) else {
            unreachable!()
        };

        let array_type = ArrayType::new(DataType::STRING, false);
        assert_eq!(absent.values(), &[Scalar::null(array_type.clone())]);
        let [Scalar::Array(empty)] = empty.values() else {
            panic!("expected one array value");
        };
        assert_eq!(empty.array_type(), &array_type);
        assert!(empty.array_elements().is_empty());
    }

    #[test]
    fn struct_data_rejects_null_for_non_nullable_field() {
        assert_result_error_with_message(
            StructData::try_new(
                schema_ref! { not_null "value": STRING },
                vec![Scalar::null(DataType::STRING)],
            ),
            "Value for non-nullable field \"value\" cannot be null",
        );
    }

    #[rstest]
    #[case::not_a_struct(Scalar::Long(1), "expected Person, found long")]
    #[case::wrong_field_type(
        Scalar::Struct(StructData::from_values_unchecked(
            Person::schema_ref().clone(),
            vec![
                Scalar::from("not an integer"),
                Scalar::from(Address { city: "NYC".to_string(), zip: None }),
                Scalar::from(vec!["ace".to_string()]),
            ],
        )),
        "id: expected i32, found string"
    )]
    fn derived_struct_conversion_rejects_mismatched_scalars(
        #[case] scalar: Scalar,
        #[case] expected: &str,
    ) {
        assert_result_error_with_message(Person::try_from(scalar), expected);
    }

    #[rstest]
    fn derived_struct_conversion_rejects_unconsumed_manual_schema_fields(
        #[values(false, true)] wrapped: bool,
    ) {
        #[derive(Debug, TryFromStructData)]
        struct Row {
            value: i32,
        }

        impl ToSchema for Row {
            fn schema_ref() -> &'static SchemaRef {
                static SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
                    not_null "value": INTEGER,
                    nullable "zExtra": STRING,
                    nullable "aExtra": STRING,
                };
                &SCHEMA
            }

            fn leaf_columns() -> &'static ColumnNamesAndTypes {
                static LEAF_COLUMNS: LazyLock<ColumnNamesAndTypes> =
                    LazyLock::new(|| Row::schema_ref().leaves(None));
                &LEAF_COLUMNS
            }
        }

        let data = StructData::try_new(
            Row::schema_ref().clone(),
            vec![Scalar::Integer(7), Scalar::from("z"), Scalar::from("a")],
        )
        .unwrap();
        let result = if wrapped {
            Row::try_from(Scalar::Struct(data))
        } else {
            Row::try_from(data)
        };
        assert_result_error_with_message(
            result.map(|row| row.value),
            "expected no additional fields, found fields [\"aExtra\", \"zExtra\"]",
        );
    }

    #[test]
    fn derived_struct_conversion_requires_exact_field_count() {
        let values = vec![Scalar::from(1)];
        let struct_data = StructData::from_values_unchecked(Person::schema_ref().clone(), values);
        assert_result_error_with_message(
            Person::try_from(struct_data),
            "expected 3 struct values, found 1 struct values",
        );
    }

    #[test]
    fn derived_struct_conversion_matches_fields_by_name() {
        let person = test_person();
        let Scalar::Struct(data) = Scalar::from(person.clone()) else {
            unreachable!()
        };
        let (schema, mut values) = data.into_parts();
        let mut fields: Vec<_> = schema.fields().cloned().collect();
        fields.swap(0, 2);
        values.swap(0, 2);
        let reordered =
            StructData::try_new(Arc::new(StructType::try_new(fields).unwrap()), values).unwrap();
        assert_eq!(Person::try_from(reordered).unwrap(), person);
    }

    #[test]
    fn derived_struct_conversion_builds_nested_error_path_while_unwinding() {
        let address = StructData::from_values_unchecked(
            Address::schema_ref().clone(),
            vec![Scalar::from(7), Scalar::null(DataType::INTEGER)],
        );
        let person = StructData::from_values_unchecked(
            Person::schema_ref().clone(),
            vec![
                Scalar::from(1),
                Scalar::from(address),
                Scalar::from(vec!["ace".to_string()]),
            ],
        );
        assert_result_error_with_message(
            Person::try_from(person),
            "address.city: expected String, found integer",
        );
    }

    #[test]
    fn container_conversion_adds_index_to_nested_error_path() {
        let address = StructData::from_values_unchecked(
            Address::schema_ref().clone(),
            vec![Scalar::from(7), Scalar::null(DataType::INTEGER)],
        );
        let array = ArrayData::try_new(
            ArrayType::new(Address::to_schema(), false),
            [Scalar::from(address)],
        )
        .unwrap();
        assert_result_error_with_message(
            Vec::<Address>::try_from(Scalar::from(array)),
            "[0].city: expected String, found integer",
        );
    }

    #[test]
    fn derived_struct_conversion_checks_null_field_data_type() {
        // `Option::try_from` rejects a typed null whose data type does not match `T`.
        let address = StructData::from_values_unchecked(
            schema_ref! {
                not_null "city": STRING,
                nullable "zip": STRING,
            },
            vec![Scalar::from("NYC"), Scalar::null(DataType::STRING)],
        );
        assert_result_error_with_message(
            Address::try_from(address),
            "zip: expected integer, found string",
        );
    }
}
