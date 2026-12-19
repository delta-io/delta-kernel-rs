//! An implementation of parquet row group skipping using data skipping predicates over footer
//! stats.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Days};
use delta_kernel_derive::internal_api;
use tracing::trace;

use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::arrow::datatypes::DataType as ArrowDataType;
use crate::engine::arrow_utils::RowIndexBuilder;
use crate::engine::ensure_data_types::decimal_upcast_factor;
use crate::expressions::{ColumnName, DecimalData, Predicate, Scalar};
use crate::kernel_predicates::parquet_stats_skipping::ParquetStatsProvider;
use crate::parquet::arrow::arrow_reader::ArrowReaderBuilder;
use crate::parquet::arrow::parquet_to_arrow_schema;
use crate::parquet::basic::{ConvertedType, LogicalType, TimeUnit};
use crate::parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use crate::parquet::file::statistics::Statistics;
use crate::parquet::schema::types::{
    ColumnDescPtr, ColumnDescriptor, SchemaDescriptor, Type as ParquetType,
};
use crate::schema::{DataType, DecimalType, PrimitiveType};

#[cfg(test)]
mod tests;

/// An extension trait for [`ArrowReaderBuilder`] that injects row group skipping capability.
#[internal_api]
pub(crate) trait ParquetRowGroupSkipping {
    /// Instructs the parquet reader to perform row group skipping, eliminating any row group whose
    /// stats prove that none of the group's rows can satisfy the given `predicate`.
    ///
    /// If a [`RowIndexBuilder`] is provided, it will be updated to only include row indices of the
    /// row groups that survived the filter.
    ///
    /// Build the reader with [`crate::engine::reader_options`] (or equivalent options that ignore
    /// embedded Arrow schema metadata) and cast timestamp output to Kernel's microsecond types.
    /// Footer timestamp units and decimal scales come from Parquet annotations and must agree
    /// with decoded values. Integer columns read as decimals have scale 0 and must be cast by
    /// value, not reinterpreted as unscaled decimals.
    fn with_row_group_filter(
        self,
        predicate: &Predicate,
        row_indexes: Option<&mut RowIndexBuilder>,
    ) -> Self;

    /// Filters checkpoint and sidecar row groups based on matching Add actions. Callers that need
    /// non-Add actions must protect those rows separately. Statistics are nested under
    /// `add.stats_parsed.*`, with partition values under `add.partitionValues_parsed.*`.
    ///
    /// The `predicate` uses physical column names (e.g. `x > 10`, or `col-abc-123 > 10` under
    /// column mapping), and the filter internally maps them to the checkpoint's nested stats
    /// schema layout.
    /// Statistics for data columns are null-guarded: if a stat column contains any null values
    /// in the row group (indicating some files lack that statistic), the stat is treated as
    /// unavailable to prevent false pruning.
    ///
    /// The reader must satisfy the requirements of [`Self::with_row_group_filter`].
    // TODO: remove #[allow(dead_code)] once production callers land
    #[allow(dead_code)]
    fn with_checkpoint_row_group_filter(
        self,
        predicate: &Predicate,
        partition_columns: &HashSet<String>,
        row_indexes: Option<&mut RowIndexBuilder>,
    ) -> Self;
}
impl<T> ParquetRowGroupSkipping for ArrowReaderBuilder<T> {
    fn with_row_group_filter(
        self,
        predicate: &Predicate,
        row_indexes: Option<&mut RowIndexBuilder>,
    ) -> Self {
        let ordinals: Vec<_> = self
            .metadata()
            .row_groups()
            .iter()
            .enumerate()
            .filter_map(|(ordinal, row_group)| {
                // If the group survives the filter, return Some(ordinal) so filter_map keeps it.
                RowGroupFilter::apply(row_group, predicate).then_some(ordinal)
            })
            .collect();
        trace!("with_row_group_filter({predicate:#?}) = {ordinals:?})");
        if let Some(row_indexes) = row_indexes {
            row_indexes.select_row_groups(&ordinals);
        }
        self.with_row_groups(ordinals)
    }

    fn with_checkpoint_row_group_filter(
        self,
        predicate: &Predicate,
        partition_columns: &HashSet<String>,
        row_indexes: Option<&mut RowIndexBuilder>,
    ) -> Self {
        let ordinals: Vec<_> = self
            .metadata()
            .row_groups()
            .iter()
            .enumerate()
            .filter_map(|(ordinal, row_group)| {
                CheckpointRowGroupFilter::apply(row_group, predicate, partition_columns)
                    .then_some(ordinal)
            })
            .collect();
        trace!("with_checkpoint_row_group_filter({predicate:#?}) = {ordinals:?})");
        if let Some(row_indexes) = row_indexes {
            row_indexes.select_row_groups(&ordinals);
        }
        self.with_row_groups(ordinals)
    }
}

/// A [`ParquetStatsProvider`] for data file row group skipping. It obtains stats from a parquet
/// [`RowGroupMetaData`] and pre-computes the mapping of each referenced column path to its
/// corresponding field index, for O(1) stats lookups.
struct RowGroupFilter<'a> {
    row_group: &'a RowGroupMetaData,
    field_indices: HashMap<ColumnName, usize>,
}

impl<'a> RowGroupFilter<'a> {
    /// Creates a new row group filter for the given row group and predicate.
    fn new(row_group: &'a RowGroupMetaData, predicate: &Predicate) -> Self {
        Self {
            row_group,
            field_indices: compute_field_indices(row_group.schema_descr().columns(), predicate),
        }
    }

    /// Applies a filtering predicate to a row group. Return value false means to skip it.
    fn apply(row_group: &'a RowGroupMetaData, predicate: &Predicate) -> bool {
        use crate::kernel_predicates::KernelPredicateEvaluator as _;
        RowGroupFilter::new(row_group, predicate).eval_sql_where(predicate) != Some(false)
    }

    /// Returns the column chunk metadata, or `None` if the column doesn't exist.
    fn get_column(&self, col: &ColumnName) -> Option<&ColumnChunkMetaData> {
        self.field_indices
            .get(col)
            .map(|&i| self.row_group.column(i))
    }
}

impl ParquetStatsProvider for RowGroupFilter<'_> {
    fn get_parquet_min_stat(&self, col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        extract_min_scalar(data_type, self.get_column(col)?)
    }

    fn get_parquet_max_stat(&self, col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        extract_max_scalar(data_type, self.get_column(col)?)
    }

    fn get_parquet_nullcount_stat(&self, col: &ColumnName) -> Option<i64> {
        // NOTE: Stats for any given column are optional, which may produce a NULL nullcount. But if
        // the column itself is missing, then we know all values are implied to be NULL.
        //
        let Some(column) = self.get_column(col) else {
            // WARNING: This optimization is only sound if the caller has verified that the column
            // actually exists in the table's logical schema, and that any necessary logical to
            // physical name mapping has been performed. Because we currently lack both the
            // validation and the name mapping support, we must disable this optimization for the
            // time being. See https://github.com/delta-io/delta-kernel-rs/issues/434.
            return self.get_parquet_rowcount_stat().filter(|_| false);
        };

        extract_nullcount(column.statistics())
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        Some(self.row_group.num_rows())
    }
}

/// Extracts the minimum stat value from a parquet column chunk, converting from the physical
/// parquet type to the requested logical Delta type. INT64 timestamp stats are rescaled to
/// the requested timestamp unit and decimal stats widened to the requested scale using the
/// column's Parquet annotation; a decimal stat that cannot be widened exactly is `None`, as is a
/// string or binary stat taken from the legacy `min`/`max` footer fields (see
/// [`byte_array_bound`]).
fn extract_min_scalar(data_type: &DataType, column: &ColumnChunkMetaData) -> Option<Scalar> {
    let stats = column.statistics()?;
    let value = match (data_type.as_primitive_opt()?, stats) {
        (PrimitiveType::String, _) => {
            let bytes = byte_array_bound(stats, StatBound::Min)?;
            std::str::from_utf8(bytes).ok()?.into()
        }
        (PrimitiveType::Long, Statistics::Int64(s)) => s.min_opt()?.into(),
        (PrimitiveType::Long, Statistics::Int32(s)) => (*s.min_opt()? as i64).into(),
        (PrimitiveType::Long, _) => return None,
        (PrimitiveType::Integer, Statistics::Int32(s)) => s.min_opt()?.into(),
        (PrimitiveType::Integer, _) => return None,
        (PrimitiveType::Short, Statistics::Int32(s)) => (*s.min_opt()? as i16).into(),
        (PrimitiveType::Short, _) => return None,
        (PrimitiveType::Byte, Statistics::Int32(s)) => (*s.min_opt()? as i8).into(),
        (PrimitiveType::Byte, _) => return None,
        (PrimitiveType::Float, Statistics::Float(s)) => s.min_opt()?.into(),
        (PrimitiveType::Float, _) => return None,
        (PrimitiveType::Double, Statistics::Double(s)) => s.min_opt()?.into(),
        (PrimitiveType::Double, Statistics::Float(s)) => (*s.min_opt()? as f64).into(),
        (PrimitiveType::Double, _) => return None,
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => s.min_opt()?.into(),
        (PrimitiveType::Boolean, _) => return None,
        (PrimitiveType::Binary, _) => byte_array_bound(stats, StatBound::Min)?.into(),
        (PrimitiveType::Date, Statistics::Int32(s)) => Scalar::Date(*s.min_opt()?),
        (PrimitiveType::Date, _) => return None,
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanos, Statistics::Int64(s)) => Scalar::TimestampNanos(
            timestamp_stat_as_nanos(*s.min_opt()?, column.column_descr())?,
        ),
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanos, _) => return None,
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanosNtz, Statistics::Int64(s)) => Scalar::TimestampNanosNtz(
            timestamp_stat_as_nanos(*s.min_opt()?, column.column_descr())?,
        ),
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanosNtz, _) => return None,
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => Scalar::Timestamp(
            timestamp_stat_as_micros(*s.min_opt()?, column.column_descr())?,
        ),
        (PrimitiveType::Timestamp, _) => return None, // TODO: Int96 timestamps
        (PrimitiveType::TimestampNtz, Statistics::Int64(s)) => Scalar::TimestampNtz(
            timestamp_stat_as_micros(*s.min_opt()?, column.column_descr())?,
        ),
        (PrimitiveType::TimestampNtz, Statistics::Int32(s)) => timestamp_from_date(s.min_opt())?,
        (PrimitiveType::TimestampNtz, _) => return None, // TODO: Int96 timestamps
        (PrimitiveType::IntervalYearMonth(_) | PrimitiveType::IntervalDayTime(_), _) => {
            return None;
        }
        (PrimitiveType::Decimal(d), _) => {
            let column = column.column_descr();
            decimal_stat_as(decimal_unscaled(stats, column, StatBound::Min)?, column, *d)?
        }
        // Void columns have no Parquet representation, so no stats exist
        (PrimitiveType::Void, _) => return None,
        #[cfg(feature = "geo-type-in-dev")]
        (PrimitiveType::Geometry(_) | PrimitiveType::Geography(_), _) => return None,
    };
    Some(value)
}

/// Extracts the maximum stat value from a parquet column chunk, converting from the physical
/// parquet type to the requested logical Delta type. INT64 timestamp stats are rescaled to
/// the requested timestamp unit and decimal stats widened to the requested scale using the
/// column's Parquet annotation; a decimal stat that cannot be widened exactly is `None`, as is a
/// string or binary stat taken from the legacy `min`/`max` footer fields (see
/// [`byte_array_bound`]).
fn extract_max_scalar(data_type: &DataType, column: &ColumnChunkMetaData) -> Option<Scalar> {
    let stats = column.statistics()?;
    let value = match (data_type.as_primitive_opt()?, stats) {
        (PrimitiveType::String, _) => {
            let bytes = byte_array_bound(stats, StatBound::Max)?;
            std::str::from_utf8(bytes).ok()?.into()
        }
        (PrimitiveType::Long, Statistics::Int64(s)) => s.max_opt()?.into(),
        (PrimitiveType::Long, Statistics::Int32(s)) => (*s.max_opt()? as i64).into(),
        (PrimitiveType::Long, _) => return None,
        (PrimitiveType::Integer, Statistics::Int32(s)) => s.max_opt()?.into(),
        (PrimitiveType::Integer, _) => return None,
        (PrimitiveType::Short, Statistics::Int32(s)) => (*s.max_opt()? as i16).into(),
        (PrimitiveType::Short, _) => return None,
        (PrimitiveType::Byte, Statistics::Int32(s)) => (*s.max_opt()? as i8).into(),
        (PrimitiveType::Byte, _) => return None,
        (PrimitiveType::Float, Statistics::Float(s)) => s.max_opt()?.into(),
        (PrimitiveType::Float, _) => return None,
        (PrimitiveType::Double, Statistics::Double(s)) => s.max_opt()?.into(),
        (PrimitiveType::Double, Statistics::Float(s)) => (*s.max_opt()? as f64).into(),
        (PrimitiveType::Double, _) => return None,
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => s.max_opt()?.into(),
        (PrimitiveType::Boolean, _) => return None,
        (PrimitiveType::Binary, _) => byte_array_bound(stats, StatBound::Max)?.into(),
        (PrimitiveType::Date, Statistics::Int32(s)) => Scalar::Date(*s.max_opt()?),
        (PrimitiveType::Date, _) => return None,
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanos, Statistics::Int64(s)) => Scalar::TimestampNanos(
            timestamp_stat_as_nanos(*s.max_opt()?, column.column_descr())?,
        ),
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanos, _) => return None,
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanosNtz, Statistics::Int64(s)) => Scalar::TimestampNanosNtz(
            timestamp_stat_as_nanos(*s.max_opt()?, column.column_descr())?,
        ),
        #[cfg(feature = "nanosecond-timestamps")]
        (PrimitiveType::TimestampNanosNtz, _) => return None,
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => Scalar::Timestamp(
            timestamp_stat_as_micros(*s.max_opt()?, column.column_descr())?,
        ),
        (PrimitiveType::Timestamp, _) => return None, // TODO: Int96 timestamps
        (PrimitiveType::TimestampNtz, Statistics::Int64(s)) => Scalar::TimestampNtz(
            timestamp_stat_as_micros(*s.max_opt()?, column.column_descr())?,
        ),
        (PrimitiveType::TimestampNtz, Statistics::Int32(s)) => timestamp_from_date(s.max_opt())?,
        (PrimitiveType::TimestampNtz, _) => return None, // TODO: Int96 timestamps
        (PrimitiveType::IntervalYearMonth(_) | PrimitiveType::IntervalDayTime(_), _) => {
            return None;
        }
        (PrimitiveType::Decimal(d), _) => {
            let column = column.column_descr();
            decimal_stat_as(decimal_unscaled(stats, column, StatBound::Max)?, column, *d)?
        }
        // Void columns have no Parquet representation, so no stats exist
        (PrimitiveType::Void, _) => return None,
        #[cfg(feature = "geo-type-in-dev")]
        (PrimitiveType::Geometry(_) | PrimitiveType::Geography(_), _) => return None,
    };
    Some(value)
}

/// Extracts the null count from parquet footer statistics for a column. Returns `None` for a
/// missing count (supported parquet versions do not force it to zero, see arrow-rs#9451).
fn extract_nullcount(stats: Option<&Statistics>) -> Option<i64> {
    // Cast u64 to i64 is safe: nullcount can never exceed the i64 rowcount.
    Some(stats?.null_count_opt()? as i64)
}

enum StatBound {
    Min,
    Max,
}

/// Bound of a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY column chunk as raw bytes.
///
/// Legacy `min`/`max` footer fields are rejected: writers filled them using signed byte
/// comparison, while data skipping compares these bounds with predicate literals through
/// [`Scalar::logical_partial_cmp`], which orders `String` and `Binary` by unsigned bytes. The two
/// orders disagree as soon as a byte is >= 0x80, so either bound may exclude values the row group
/// holds. Equal legacy bounds do not prove a single value either: parquet-mr before 1.8.0 could
/// store a reused buffer as both bounds (PARQUET-251), and kernel has no `created_by` check to
/// rule such files out.
fn byte_array_bound(stats: &Statistics, bound: StatBound) -> Option<&[u8]> {
    if stats.is_min_max_deprecated() {
        return None;
    }
    match (stats, bound) {
        (Statistics::ByteArray(s), StatBound::Min) => s.min_bytes_opt(),
        (Statistics::ByteArray(s), StatBound::Max) => s.max_bytes_opt(),
        (Statistics::FixedLenByteArray(s), StatBound::Min) => s.min_bytes_opt(),
        (Statistics::FixedLenByteArray(s), StatBound::Max) => s.max_bytes_opt(),
        _ => None,
    }
}

/// Unscaled bound of a decimal column chunk from its INT32, INT64 or FIXED_LEN_BYTE_ARRAY stats.
///
/// FIXED_LEN_BYTE_ARRAY bounds come from [`byte_array_bound`], which rejects legacy `min`/`max`
/// footer fields; byte-wise comparison is not numeric order for multi-byte two's complement
/// either. Bounds must match the column's `type_length` so a truncated value cannot be
/// sign-extended to a different number.
fn decimal_unscaled(
    stats: &Statistics,
    column: &ColumnDescriptor,
    bound: StatBound,
) -> Option<i128> {
    Some(match (stats, bound) {
        (Statistics::Int32(s), StatBound::Min) => (*s.min_opt()?).into(),
        (Statistics::Int32(s), StatBound::Max) => (*s.max_opt()?).into(),
        (Statistics::Int64(s), StatBound::Min) => (*s.min_opt()?).into(),
        (Statistics::Int64(s), StatBound::Max) => (*s.max_opt()?).into(),
        (Statistics::FixedLenByteArray(_), bound) => {
            fixed_len_decimal_bits(byte_array_bound(stats, bound)?, column)?
        }
        _ => return None,
    })
}

fn fixed_len_decimal_bits(bytes: &[u8], column: &ColumnDescriptor) -> Option<i128> {
    if bytes.len() != usize::try_from(column.type_length()).ok()? {
        return None;
    }
    decimal_bits_from_bytes(bytes)
}

/// Widens an unscaled footer bound to `target` with the multiplier the reader cast applies. A
/// bound exists only when `ensure_data_types` admits decoding the column as `target` and the
/// widened value fits `target`'s precision; otherwise `None`, so the bound cannot justify
/// skipping a row group.
fn decimal_stat_as(bits: i128, column: &ColumnDescriptor, target: DecimalType) -> Option<Scalar> {
    let source = reader_arrow_type(column)?;
    let target_scale = i8::try_from(target.scale()).ok()?;
    let factor = decimal_upcast_factor(&source, target.precision(), target_scale)?;
    let bits = bits.checked_mul(factor)?;
    DecimalData::try_new(bits, target).ok().map(Scalar::Decimal)
}

/// Arrow type parquet-rs decodes this column to, derived from the same Parquet annotations the
/// reader uses under [`crate::engine::reader_options`].
fn reader_arrow_type(column: &ColumnDescriptor) -> Option<ArrowDataType> {
    let root = ParquetType::group_type_builder("schema")
        .with_fields(vec![column.self_type_ptr()])
        .build()
        .ok()?;
    let schema = parquet_to_arrow_schema(&SchemaDescriptor::new(Arc::new(root)), None).ok()?;
    Some(schema.field(0).data_type().clone())
}

fn decimal_bits_from_bytes(bytes: &[u8]) -> Option<i128> {
    // Bounds are a big-endian two's-complement integer of at most 16 bytes; FIXED_LEN_BYTE_ARRAY
    // bounds are `type_length` wide, which callers check. Sign-extend to 16 bytes on the stack
    // (no heap alloc) and copy in as little-endian: fill with 0xFF when the sign bit of the
    // most-significant (first, big-endian) byte is set, else 0x00. Zero-padding a negative value
    // would decode it as a large positive i128 and wrongly prune row groups. `(b >> 7) * 0xFF`
    // sets the fill without a data-dependent branch.
    if bytes.len() > 16 {
        return None;
    }
    let fill = bytes.first().map_or(0x00, |&b| (b >> 7) * 0xFF);
    let mut le = [fill; 16];
    for (dst, &src) in le.iter_mut().zip(bytes.iter().rev()) {
        *dst = src;
    }
    Some(i128::from_le_bytes(le))
}

fn timestamp_from_date(days: Option<&i32>) -> Option<Scalar> {
    let days = u64::try_from(*days?).ok()?;
    let timestamp = DateTime::UNIX_EPOCH.checked_add_days(Days::new(days))?;
    let timestamp = timestamp.signed_duration_since(DateTime::UNIX_EPOCH);
    Some(Scalar::TimestampNtz(timestamp.num_microseconds()?))
}

/// Converts an INT64 footer timestamp bound to the microsecond value the reader returns.
///
/// Requires the metadata policy from [`crate::engine::reader_options`]: parquet-rs derives the
/// decoded source type from Parquet annotations, ignoring the embedded Arrow schema. Bounds must
/// match Arrow's cast to microseconds, allowed by `check_cast_compat` in
/// `engine/ensure_data_types.rs`; unannotated INT64 values are reinterpreted as microseconds.
///
/// Returns `None` for non-timestamp annotations or scaling overflow, so that bound cannot justify
/// skipping a row group.
fn timestamp_stat_as_micros(value: i64, column: &ColumnDescriptor) -> Option<i64> {
    let unit = match timestamp_stat_unit(column) {
        Some(unit) => unit,
        None if column.logical_type_ref().is_none()
            && column.converted_type() == ConvertedType::NONE =>
        {
            TimeUnit::MICROS
        }
        None => return None,
    };
    match unit {
        TimeUnit::MILLIS => value.checked_mul(1_000),
        TimeUnit::MICROS => Some(value),
        // Match the reader's microsecond cast, which truncates toward zero even for negatives.
        // Pruning could drop matching rows if predicates were evaluated at nanosecond
        // precision.
        TimeUnit::NANOS => Some(value / 1_000),
    }
}

/// Converts an INT64 footer timestamp bound to the nanosecond value the reader returns.
///
/// The counterpart of [`timestamp_stat_as_micros`] for nanosecond read types, with the same
/// metadata policy requirement. Rescaling to nanoseconds is exact, so only overflow is lossy.
///
/// Returns `None` for non-timestamp or missing annotations, or scaling overflow.
#[cfg(feature = "nanosecond-timestamps")]
fn timestamp_stat_as_nanos(value: i64, column: &ColumnDescriptor) -> Option<i64> {
    match timestamp_stat_unit(column)? {
        TimeUnit::MILLIS => value.checked_mul(1_000_000),
        TimeUnit::MICROS => value.checked_mul(1_000),
        TimeUnit::NANOS => Some(value),
    }
}

/// Returns the unit of an INT64 column's timestamp annotation, from its logical type or legacy
/// converted type. Returns `None` for unannotated columns and non-timestamp annotations.
fn timestamp_stat_unit(column: &ColumnDescriptor) -> Option<TimeUnit> {
    match column.logical_type_ref() {
        Some(LogicalType::Timestamp(timestamp)) => Some(timestamp.unit),
        Some(_) => None,
        None => match column.converted_type() {
            ConvertedType::TIMESTAMP_MILLIS => Some(TimeUnit::MILLIS),
            ConvertedType::TIMESTAMP_MICROS => Some(TimeUnit::MICROS),
            _ => None,
        },
    }
}

/// Checks whether a parquet column has any null values in a row group, based on its footer stats.
/// Returns `true` if the column has nulls, or if nullcount stats are unavailable (conservative).
#[allow(dead_code)]
fn column_has_nulls(row_group: &RowGroupMetaData, col_index: usize) -> bool {
    row_group
        .column(col_index)
        .statistics()
        .and_then(|s| s.null_count_opt())
        .is_none_or(|n| n > 0)
}

/// Parquet field indices for a single column's Delta statistics within a checkpoint file.
/// Each index points to a leaf column in the checkpoint parquet schema.
#[derive(Default)]
#[allow(dead_code)]
struct StatsColumnIndices {
    /// Index of `add.stats_parsed.minValues.<col>` in the parquet schema.
    min_index: Option<usize>,
    /// Index of `add.stats_parsed.maxValues.<col>` in the parquet schema.
    max_index: Option<usize>,
    /// Index of `add.stats_parsed.nullCount.<col>` in the parquet schema.
    nullcount_index: Option<usize>,
}

/// A [`ParquetStatsProvider`] for row group skipping in checkpoint and sidecar parquet files.
///
/// Unlike [`RowGroupFilter`] which evaluates a predicate whose column references directly match
/// the parquet schema, this filter evaluates a predicate with physical column names (e.g.
/// `x > 10`, or `col-abc-123 > 10` under column mapping) against
/// a checkpoint file where statistics are nested under `add.stats_parsed.{minValues,maxValues,
/// nullCount}.<col>` and partition values under `add.partitionValues_parsed.<col>`.
///
/// A data-stat leaf is null when an Add lacks that statistic or when the row is not an Add. Because
/// parquet footer min/max ignore those nulls, the filter treats a stat as unavailable whenever its
/// footer null count is nonzero.
///
/// Partition columns read their footer min/max of `add.partitionValues_parsed.<col>` directly,
/// without a null guard. Footer min/max ignore nulls, so a non-matching comparison may prune a row
/// group containing a null partition leaf. This is sound for scan checkpoint reads because non-Add
/// rows do not participate in replay and an Add with a null partition value cannot match the
/// comparison.
///
/// For example, consider a row group with an Add for partition `p = "A"` whose data statistics are
/// all null, plus a Remove whose entire `add` struct is null. The partition leaf still contains
/// `["A", null]`, even though both rows have null data-stat leaves. Its footer min/max is therefore
/// `"A"`, because parquet ignores the Remove's null. For `p = "B"`, pruning drops the non-matching
/// Add and the irrelevant Remove. The null data-stat leaves remain guarded and cannot cause
/// pruning.
#[allow(dead_code)]
pub(crate) struct CheckpointRowGroupFilter<'a> {
    row_group: &'a RowGroupMetaData,
    /// Maps each predicate data column to its stats column indices in the checkpoint parquet file.
    stats_column_indices: HashMap<ColumnName, StatsColumnIndices>,
    /// Maps each predicate partition column to its `add.partitionValues_parsed.<col>` field index.
    partition_column_indices: HashMap<ColumnName, usize>,
    /// Physical names of table partition columns.
    partition_columns: &'a HashSet<String>,
}

#[allow(dead_code)]
impl<'a> CheckpointRowGroupFilter<'a> {
    /// Creates a new checkpoint row group filter. The `predicate` uses physical column names
    /// (e.g. `x > 10`, or `col-abc-123 > 10` under column mapping), and `partition_columns`
    /// are the physical names of the table's partition columns.
    pub(crate) fn new(
        row_group: &'a RowGroupMetaData,
        predicate: &Predicate,
        partition_columns: &'a HashSet<String>,
    ) -> Self {
        let (stats_column_indices, partition_column_indices) = compute_checkpoint_field_indices(
            row_group.schema_descr().columns(),
            predicate,
            partition_columns,
        );
        Self {
            row_group,
            stats_column_indices,
            partition_column_indices,
            partition_columns,
        }
    }

    /// Applies the predicate to a checkpoint row group. Returns `false` if the row group can be
    /// safely skipped (none of its add file rows can match the predicate).
    pub(crate) fn apply(
        row_group: &'a RowGroupMetaData,
        predicate: &Predicate,
        partition_columns: &'a HashSet<String>,
    ) -> bool {
        use crate::kernel_predicates::KernelPredicateEvaluator as _;
        CheckpointRowGroupFilter::new(row_group, predicate, partition_columns)
            .eval_sql_where(predicate)
            != Some(false)
    }

    /// Returns the footer statistics for a parquet column at the given index.
    fn get_stats_at(&self, index: usize) -> Option<&Statistics> {
        self.row_group.column(index).statistics()
    }

    /// Retrieves a stat value for a data column, but only if the stat column has no null values
    /// in this row group. A null in the stat column means some file is missing that statistic,
    /// making the footer aggregate unreliable.
    fn get_guarded_stat(
        &self,
        col: &ColumnName,
        data_type: &DataType,
        get_index: impl FnOnce(&StatsColumnIndices) -> Option<usize>,
        extract: impl FnOnce(&DataType, &ColumnChunkMetaData) -> Option<Scalar>,
    ) -> Option<Scalar> {
        let indices = self.stats_column_indices.get(col)?;
        let stat_index = get_index(indices)?;
        // If the stat column has any nulls, some files are missing this stat and the footer
        // aggregate is unreliable.
        if column_has_nulls(self.row_group, stat_index) {
            return None;
        }
        extract(data_type, self.row_group.column(stat_index))
    }
}

impl ParquetStatsProvider for CheckpointRowGroupFilter<'_> {
    fn get_parquet_min_stat(&self, col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        if is_top_level_partition_column(col, self.partition_columns) {
            let &idx = self.partition_column_indices.get(col)?;
            return extract_min_scalar(data_type, self.row_group.column(idx));
        }
        self.get_guarded_stat(col, data_type, |i| i.min_index, extract_min_scalar)
    }

    fn get_parquet_max_stat(&self, col: &ColumnName, data_type: &DataType) -> Option<Scalar> {
        if is_top_level_partition_column(col, self.partition_columns) {
            let &idx = self.partition_column_indices.get(col)?;
            return extract_max_scalar(data_type, self.row_group.column(idx));
        }
        let max = self.get_guarded_stat(col, data_type, |i| i.max_index, extract_max_scalar)?;
        Some(adjust_stats_for_truncation(max))
    }

    fn get_parquet_nullcount_stat(&self, col: &ColumnName) -> Option<i64> {
        if is_top_level_partition_column(col, self.partition_columns) {
            let &idx = self.partition_column_indices.get(col)?;
            return extract_nullcount(self.get_stats_at(idx));
        }
        let indices = self.stats_column_indices.get(col)?;
        let nullcount_index = indices.nullcount_index?;
        // If the nullCount stat column itself has nulls, some files are missing nullCount
        // stats, making the aggregate unreliable.
        if column_has_nulls(self.row_group, nullcount_index) {
            return None;
        }
        // Return the MAX of the nullCount column from the footer. If any file has null values,
        // max(nullCount) > 0, so IS NULL predicates won't falsely prune the row group.
        let stats = self.get_stats_at(nullcount_index)?;
        extract_max_i64(stats)
    }

    fn get_parquet_rowcount_stat(&self) -> Option<i64> {
        // The footer row count is the number of add file _rows_ in this row group, not the
        // sum of data file row counts. Returning `None` makes IS NOT NULL evaluate to `None`
        // (can't decide), which prevents it from ever pruning checkpoint row groups. This also
        // allows the IS NOT NULL guard in `eval_pred_sql_where` to pass through for
        // null-intolerant binary comparisons, letting the actual comparison decide.
        None
    }
}

/// Adjusts a max stat value to account for millisecond truncation in JSON-serialized stats.
/// `stats_parsed` inherits from JSON stats which truncate timestamps to millisecond precision:
/// `stored_max <= actual_max <= stored_max + max_gap`. Adding the maximum possible truncation gap
/// ensures we never falsely prune files whose actual max exceeds the truncated value. The gap is
/// one millisecond minus one unit, expressed in each type's resolution: 999us for microsecond
/// timestamps, 999_999ns for nanosecond timestamps. Non-timestamp values pass through unchanged.
///
/// See also [`DataSkippingPredicateCreator::adjust_scalar_for_max_stat_truncation`] in
/// `scan/data_skipping.rs`, which handles the same truncation issue from the predicate side
/// (subtracting the gap from the comparison value instead of adding to the stat).
#[allow(dead_code)]
fn adjust_stats_for_truncation(val: Scalar) -> Scalar {
    match val {
        Scalar::Timestamp(us) => Scalar::Timestamp(us.saturating_add(999)),
        Scalar::TimestampNtz(us) => Scalar::TimestampNtz(us.saturating_add(999)),
        #[cfg(feature = "nanosecond-timestamps")]
        Scalar::TimestampNanos(ns) => Scalar::TimestampNanos(ns.saturating_add(999_999)),
        #[cfg(feature = "nanosecond-timestamps")]
        Scalar::TimestampNanosNtz(ns) => Scalar::TimestampNanosNtz(ns.saturating_add(999_999)),
        other => other,
    }
}

/// Extracts the maximum value as i64 from parquet statistics. Used for reading checkpoint
/// nullCount stats where the footer max represents the largest per-file null count.
#[allow(dead_code)]
fn extract_max_i64(stats: &Statistics) -> Option<i64> {
    match stats {
        Statistics::Int64(s) => Some(*s.max_opt()?),
        Statistics::Int32(s) => Some(i64::from(*s.max_opt()?)),
        _ => None,
    }
}

/// Given a predicate of interest and a set of parquet column descriptors, build a column ->
/// index mapping for columns the predicate references. This ensures O(1) lookup times, for an
/// overall O(n) cost to evaluate a predicate tree with n nodes.
pub(crate) fn compute_field_indices(
    fields: &[ColumnDescPtr],
    predicate: &Predicate,
) -> HashMap<ColumnName, usize> {
    // Build up a set of requested column paths, then take each found path as the corresponding map
    // key (avoids unnecessary cloning).
    //
    // NOTE: If a requested column was not available, it is silently ignored. These missing columns
    // are implied all-null, so we will infer their min/max stats as NULL and nullcount == rowcount.
    let mut requested_columns = predicate.references();
    fields
        .iter()
        .enumerate()
        .filter_map(|(i, f)| {
            requested_columns
                .take(f.path().parts())
                .map(|path| (path.clone(), i))
        })
        .collect()
}

/// Returns `true` if the column is a top-level partition column.
/// Delta partition columns are always top-level (no nested partition columns).
#[allow(dead_code)]
fn is_top_level_partition_column(col: &ColumnName, partition_columns: &HashSet<String>) -> bool {
    let path = col.path();
    path.len() == 1 && partition_columns.contains(path[0].as_str())
}

/// Builds column index mappings for checkpoint row group skipping. Maps each predicate column to
/// its corresponding stats column indices
/// (`add.stats_parsed.{minValues,maxValues,nullCount}.<col>`) or partition column index
/// (`add.partitionValues_parsed.<col>`).
#[allow(dead_code)]
fn compute_checkpoint_field_indices(
    fields: &[ColumnDescPtr],
    predicate: &Predicate,
    partition_columns: &HashSet<String>,
) -> (
    HashMap<ColumnName, StatsColumnIndices>,
    HashMap<ColumnName, usize>,
) {
    let referenced_columns = predicate.references();
    let mut stats_indices: HashMap<ColumnName, StatsColumnIndices> = HashMap::new();
    let mut partition_indices: HashMap<ColumnName, usize> = HashMap::new();

    for (i, field) in fields.iter().enumerate() {
        let parts = field.path().parts();

        // Match add.partitionValues_parsed.<col>
        // Delta partition columns are always top-level (no nested partition columns).
        if parts.len() == 3 && parts[0] == "add" && parts[1] == "partitionValues_parsed" {
            let col_name = ColumnName::new([&parts[2]]);
            if referenced_columns.contains(&col_name)
                && is_top_level_partition_column(&col_name, partition_columns)
            {
                partition_indices.insert(col_name, i);
            }
            continue;
        }

        // Match add.stats_parsed.{minValues,maxValues,nullCount}.<col_path...>
        if parts.len() >= 4 && parts[0] == "add" && parts[1] == "stats_parsed" {
            let stat_type = parts[2].as_str();
            let col_name = ColumnName::new(&parts[3..]);
            // Skip partition columns (they use partitionValues_parsed, not stats_parsed)
            if !referenced_columns.contains(&col_name)
                || is_top_level_partition_column(&col_name, partition_columns)
            {
                continue;
            }
            let entry = stats_indices.entry(col_name).or_default();
            match stat_type {
                MIN_VALUES => entry.min_index = Some(i),
                MAX_VALUES => entry.max_index = Some(i),
                NULL_COUNT => entry.nullcount_index = Some(i),
                _ => {}
            }
        }
    }

    (stats_indices, partition_indices)
}
