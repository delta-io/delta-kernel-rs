use std::cmp::Ordering;
use std::collections::HashSet;
use std::fs::File;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use rstest::rstest;

use super::*;
use crate::arrow::array::{
    ArrayRef, AsArray, Decimal128Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use crate::arrow::compute::{CastOptions, cast, cast_with_options};
#[cfg(feature = "nanosecond-timestamps")]
use crate::arrow::datatypes::TimestampNanosecondType;
use crate::arrow::datatypes::{
    DataType as ArrowDataType, Decimal128Type, Field, Fields, Schema as ArrowSchema,
    TimeUnit as ArrowTimeUnit, TimestampMicrosecondType,
};
use crate::engine::ensure_data_types::{ValidationMode, ensure_data_types};
use crate::engine::reader_options;
use crate::expressions::{
    Expression, OpaquePredicateOp, ScalarExpressionEvaluator, col, column_name, column_pred, expr,
    lit,
};
use crate::kernel_predicates::{
    DataSkippingPredicateEvaluator as _, DirectDataSkippingPredicateEvaluator,
    DirectPredicateEvaluator, IndirectDataSkippingPredicateEvaluator,
    KernelPredicateEvaluator as _,
};
use crate::parquet::arrow::ArrowWriter;
use crate::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use crate::parquet::basic::Type as PhysicalType;
use crate::parquet::data_type::{ByteArray, FixedLenByteArray};
use crate::parquet::file::properties::WriterProperties;
use crate::parquet::file::reader::{ChunkReader, FileReader};
use crate::parquet::file::serialized_reader::SerializedFileReader;
use crate::parquet::schema::types::{ColumnPath, Type};
use crate::scan::data_skipping::as_checkpoint_skipping_predicate;
use crate::schema::PrimitiveType;
use crate::{KernelResult, Predicate};

/// Empty partition column set for tests that don't need partition columns.
static NO_PARTITIONS: LazyLock<HashSet<String>> = LazyLock::new(HashSet::new);

/// Performs an exhaustive set of reads against a specially crafted parquet file.
///
/// There is a column for each primitive type, and each has a distinct set of values so we can
/// reliably determine which physical column a given logical value was taken from (even in case of
/// type widening). We also "cheat" in a few places, interpreting the byte array of a 128-bit
/// decimal as STRING and BINARY column types (because Delta doesn't support fixed-len binary or
/// string types). The file also has nested columns to ensure we handle that case correctly. The
/// parquet footer of the file we use is:
///
/// ```text
/// Row group 0:  count: 5  total(compressed): 905 B total(uncompressed):940 B
/// --------------------------------------------------------------------------------
///                              type      nulls   min / max
/// bool                         BOOLEAN   3       "false" / "true"
/// chrono.date32                INT32     0       "1971-01-01" / "1971-01-05"
/// chrono.timestamp             INT96     0
/// chrono.timestamp_ntz         INT64     0       "1970-01-02T00:00:00.000000" / "1970-01-02T00:04:00.000000"
/// numeric.decimals.decimal128  FIXED[14] 0       "11.128" / "15.128"
/// numeric.decimals.decimal32   INT32     0       "11.032" / "15.032"
/// numeric.decimals.decimal64   INT64     0       "11.064" / "15.064"
/// numeric.floats.float32       FLOAT     0       "139.0" / "1048699.0"
/// numeric.floats.float64       DOUBLE    0       "1147.0" / "1.125899906842747E15"
/// numeric.ints.int16           INT32     0       "1000" / "1004"
/// numeric.ints.int32           INT32     0       "1000000" / "1000004"
/// numeric.ints.int64           INT64     0       "1000000000" / "1000000004"
/// numeric.ints.int8            INT32     0       "0" / "4"
/// varlen.binary                BINARY    0       "0x" / "0x00000000"
/// varlen.utf8                  BINARY    0       "a" / "e"
/// ```
#[test]
fn test_get_stat_values() {
    let file = File::open("./tests/data/parquet_row_group_skipping/part-00000-b92e017a-50ba-4676-8322-48fc371c2b59-c000.snappy.parquet").unwrap();
    let metadata = ArrowReaderMetadata::load(&file, reader_options()).unwrap();

    // The predicate doesn't matter -- it just needs to mention all the columns we care about.
    let columns = Predicate::from_expr(expr!(and(
        col("varlen.utf8"),
        col("numeric.ints.int64"),
        col("numeric.ints.int32"),
        col("numeric.ints.int16"),
        col("numeric.ints.int8"),
        col("numeric.floats.float32"),
        col("numeric.floats.float64"),
        col("bool"),
        col("varlen.binary"),
        col("numeric.decimals.decimal32"),
        col("numeric.decimals.decimal64"),
        col("numeric.decimals.decimal128"),
        col("chrono.date32"),
        col("chrono.timestamp"),
        col("chrono.timestamp_ntz")
    )));
    let filter = RowGroupFilter::new(metadata.metadata().row_group(0), &columns);

    assert_eq!(filter.get_rowcount_stat(), Some(5i64.into()));

    // Only the BOOL column has any nulls
    assert_eq!(
        filter.get_nullcount_stat(&column_name!("bool")),
        Some(3i64.into())
    );

    // No nulls -> exact zero count (arrow-rs#9451).
    assert_eq!(
        filter.get_nullcount_stat(&column_name!("varlen.utf8")),
        Some(0i64.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("varlen.utf8"), &DataType::STRING),
        Some("a".into())
    );

    // CHEAT: Interpret the decimal128 column's fixed-length binary as a string
    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::STRING
        ),
        Some("\0\0\0\0\0\0\0\0\0\0\0\0+x".into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.ints.int64"), &DataType::LONG),
        Some(1000000000i64.into())
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.ints.int32"), &DataType::LONG),
        Some(1000000i64.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.ints.int32"), &DataType::INTEGER),
        Some(1000000i32.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.ints.int16"), &DataType::SHORT),
        Some(1000i16.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.ints.int8"), &DataType::BYTE),
        Some(0i8.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.floats.float64"), &DataType::DOUBLE),
        Some(1147f64.into())
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.floats.float32"), &DataType::DOUBLE),
        Some(139f64.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("numeric.floats.float32"), &DataType::FLOAT),
        Some(139f32.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("bool"), &DataType::BOOLEAN),
        Some(false.into())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("varlen.binary"), &DataType::BINARY),
        Some([].as_slice().into())
    );

    // CHEAT: Interpret the decimal128 column's fixed-len array as binary
    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::BINARY
        ),
        Some(
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x2b, 0x78]
                .as_slice()
                .into()
        )
    );

    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(8, 3).unwrap()
        ),
        Some(Scalar::decimal(11032, 8, 3).unwrap())
    );

    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal64"),
            &DataType::decimal(16, 3).unwrap()
        ),
        Some(Scalar::decimal(11064, 16, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(16, 3).unwrap()
        ),
        Some(Scalar::decimal(11032, 16, 3).unwrap())
    );

    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(11128, 32, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal64"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(11064, 32, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(11032, 32, 3).unwrap())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("chrono.date32"), &DataType::DATE),
        Some(PrimitiveType::Date.parse_scalar("1971-01-01").unwrap())
    );

    assert_eq!(
        filter.get_min_stat(&column_name!("chrono.timestamp"), &DataType::TIMESTAMP),
        None // Timestamp defaults to 96-bit, which doesn't get stats
    );

    // Read a random column as Variant. The actual read does not need to be performed, as stats on
    // Variant should always return None.
    assert_eq!(
        filter.get_min_stat(
            &column_name!("chrono.date32"),
            &DataType::unshredded_variant()
        ),
        None
    );

    // CHEAT: Interpret the timestamp_ntz column as a normal timestamp
    assert_eq!(
        filter.get_min_stat(&column_name!("chrono.timestamp_ntz"), &DataType::TIMESTAMP),
        Some(
            PrimitiveType::Timestamp
                .parse_scalar("1970-01-02 00:00:00.000000")
                .unwrap()
        )
    );

    assert_eq!(
        filter.get_min_stat(
            &column_name!("chrono.timestamp_ntz"),
            &DataType::TIMESTAMP_NTZ
        ),
        Some(
            PrimitiveType::TimestampNtz
                .parse_scalar("1970-01-02 00:00:00.000000")
                .unwrap()
        )
    );

    // type widening!
    assert_eq!(
        filter.get_min_stat(&column_name!("chrono.date32"), &DataType::TIMESTAMP_NTZ),
        Some(
            PrimitiveType::TimestampNtz
                .parse_scalar("1971-01-01 00:00:00.000000")
                .unwrap()
        )
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("varlen.utf8"), &DataType::STRING),
        Some("e".into())
    );

    // CHEAT: Interpret the decimal128 column's fixed-length binary as a string
    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::STRING
        ),
        Some("\0\0\0\0\0\0\0\0\0\0\0\0;\u{18}".into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.ints.int64"), &DataType::LONG),
        Some(1000000004i64.into())
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.ints.int32"), &DataType::LONG),
        Some(1000004i64.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.ints.int32"), &DataType::INTEGER),
        Some(1000004.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.ints.int16"), &DataType::SHORT),
        Some(1004i16.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.ints.int8"), &DataType::BYTE),
        Some(4i8.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.floats.float64"), &DataType::DOUBLE),
        Some(1125899906842747f64.into())
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.floats.float32"), &DataType::DOUBLE),
        Some(1048699f64.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("numeric.floats.float32"), &DataType::FLOAT),
        Some(1048699f32.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("bool"), &DataType::BOOLEAN),
        Some(true.into())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("varlen.binary"), &DataType::BINARY),
        Some([0, 0, 0, 0].as_slice().into())
    );

    // CHEAT: Interpret the decimal128 columns' fixed-len array as binary
    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::BINARY
        ),
        Some(
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x3b, 0x18]
                .as_slice()
                .into()
        )
    );

    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(8, 3).unwrap()
        ),
        Some(Scalar::decimal(15032, 8, 3).unwrap())
    );

    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal64"),
            &DataType::decimal(16, 3).unwrap()
        ),
        Some(Scalar::decimal(15064, 16, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(16, 3).unwrap()
        ),
        Some(Scalar::decimal(15032, 16, 3).unwrap())
    );

    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal128"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(15128, 32, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal64"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(15064, 32, 3).unwrap())
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(
            &column_name!("numeric.decimals.decimal32"),
            &DataType::decimal(32, 3).unwrap()
        ),
        Some(Scalar::decimal(15032, 32, 3).unwrap())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("chrono.date32"), &DataType::DATE),
        Some(PrimitiveType::Date.parse_scalar("1971-01-05").unwrap())
    );

    assert_eq!(
        filter.get_max_stat(&column_name!("chrono.timestamp"), &DataType::TIMESTAMP),
        None // Timestamp defaults to 96-bit, which doesn't get stats
    );

    // Read a random column as Variant. The actual read does not need to be performed, as stats on
    // Variant should always return None.
    assert_eq!(
        filter.get_max_stat(
            &column_name!("chrono.date32"),
            &DataType::unshredded_variant()
        ),
        None
    );

    // CHEAT: Interpret the timestamp_ntz column as a normal timestamp
    assert_eq!(
        filter.get_max_stat(&column_name!("chrono.timestamp_ntz"), &DataType::TIMESTAMP),
        Some(
            PrimitiveType::Timestamp
                .parse_scalar("1970-01-02 00:04:00.000000")
                .unwrap()
        )
    );

    assert_eq!(
        filter.get_max_stat(
            &column_name!("chrono.timestamp_ntz"),
            &DataType::TIMESTAMP_NTZ
        ),
        Some(
            PrimitiveType::TimestampNtz
                .parse_scalar("1970-01-02 00:04:00.000000")
                .unwrap()
        )
    );

    // type widening!
    assert_eq!(
        filter.get_max_stat(&column_name!("chrono.date32"), &DataType::TIMESTAMP_NTZ),
        Some(
            PrimitiveType::TimestampNtz
                .parse_scalar("1971-01-05 00:00:00.000000")
                .unwrap()
        )
    );
}

#[rstest]
#[case::string(
    DataType::STRING,
    Statistics::byte_array(None, None, None, Some(2), false)
)]
#[case::fixed_string(
    DataType::STRING,
    Statistics::fixed_len_byte_array(None, None, None, Some(2), false)
)]
#[case::long(DataType::LONG, Statistics::int64(None, None, None, Some(2), false))]
#[case::widened_integer(DataType::LONG, Statistics::int32(None, None, None, Some(2), false))]
#[case::integer(DataType::INTEGER, Statistics::int32(None, None, None, Some(2), false))]
#[case::short(DataType::SHORT, Statistics::int32(None, None, None, Some(2), false))]
#[case::byte(DataType::BYTE, Statistics::int32(None, None, None, Some(2), false))]
#[case::float(DataType::FLOAT, Statistics::float(None, None, None, Some(2), false))]
#[case::double(DataType::DOUBLE, Statistics::double(None, None, None, Some(2), false))]
#[case::widened_float(DataType::DOUBLE, Statistics::float(None, None, None, Some(2), false))]
#[case::boolean(
    DataType::BOOLEAN,
    Statistics::boolean(None, None, None, Some(2), false)
)]
#[case::binary(
    DataType::BINARY,
    Statistics::byte_array(None, None, None, Some(2), false)
)]
#[case::fixed_binary(
    DataType::BINARY,
    Statistics::fixed_len_byte_array(None, None, None, Some(2), false)
)]
#[case::date(DataType::DATE, Statistics::int32(None, None, None, Some(2), false))]
#[case::timestamp(
    DataType::TIMESTAMP,
    Statistics::int64(None, None, None, Some(2), false)
)]
#[case::timestamp_ntz(
    DataType::TIMESTAMP_NTZ,
    Statistics::int64(None, None, None, Some(2), false)
)]
#[case::date_as_timestamp_ntz(
    DataType::TIMESTAMP_NTZ,
    Statistics::int32(None, None, None, Some(2), false)
)]
fn missing_footer_bounds_yield_no_scalar(#[case] data_type: DataType, #[case] stats: Statistics) {
    let column = annotated_chunk(
        stats.physical_type(),
        None,
        ConvertedType::NONE,
        None,
        stats,
    );
    assert_eq!(extract_min_scalar(&data_type, &column), None);
    assert_eq!(extract_max_scalar(&data_type, &column), None);
}

#[rstest]
#[case::string("bool", DataType::STRING)]
#[case::long("bool", DataType::LONG)]
#[case::integer("bool", DataType::INTEGER)]
#[case::short("bool", DataType::SHORT)]
#[case::byte("bool", DataType::BYTE)]
#[case::float("bool", DataType::FLOAT)]
#[case::double("bool", DataType::DOUBLE)]
#[case::boolean("numeric.ints.int32", DataType::BOOLEAN)]
#[case::binary("bool", DataType::BINARY)]
#[case::date("bool", DataType::DATE)]
#[case::timestamp("bool", DataType::TIMESTAMP)]
#[case::timestamp_ntz("bool", DataType::TIMESTAMP_NTZ)]
#[case::void("bool", DataType::VOID)]
fn incompatible_footer_types_yield_no_scalar(#[case] column: &str, #[case] data_type: DataType) {
    let file = File::open("./tests/data/parquet_row_group_skipping/part-00000-b92e017a-50ba-4676-8322-48fc371c2b59-c000.snappy.parquet").unwrap();
    let metadata = ArrowReaderMetadata::load(&file, reader_options()).unwrap();
    let column = ColumnName::from_naive_str_split(column);
    let predicate = Predicate::from_expr(Expression::column(column.clone()));
    let filter = RowGroupFilter::new(metadata.metadata().row_group(0), &predicate);
    assert_eq!(filter.get_min_stat(&column, &data_type), None);
    assert_eq!(filter.get_max_stat(&column, &data_type), None);
}

#[rstest]
fn invalid_utf8_footer_bounds_yield_no_string(#[values(false, true)] fixed_len: bool) {
    let bytes = [0xff; 16];
    let stats = byte_array_stats(fixed_len, Some(&bytes[..]), Some(&bytes[..]), false);
    let column = annotated_chunk(
        stats.physical_type(),
        None,
        ConvertedType::NONE,
        None,
        stats,
    );
    assert_eq!(extract_min_scalar(&DataType::STRING, &column), None);
    assert_eq!(extract_max_scalar(&DataType::STRING, &column), None);
}

#[rstest]
#[case::both_bounds(Some("ab"), Some("ac"))]
#[case::min_only(Some("ab"), None)]
#[case::max_only(None, Some("ac"))]
#[case::single_value(Some("ab"), Some("ab"))]
fn byte_array_footer_bounds_yield_scalars_only_when_not_legacy(
    #[case] min: Option<&str>,
    #[case] max: Option<&str>,
    #[values(false, true)] deprecated: bool,
    #[values(DataType::STRING, DataType::BINARY)] data_type: DataType,
    #[values(false, true)] fixed_len: bool,
) {
    let stats = byte_array_stats(
        fixed_len,
        min.map(str::as_bytes),
        max.map(str::as_bytes),
        deprecated,
    );
    let column = annotated_chunk(
        stats.physical_type(),
        None,
        ConvertedType::NONE,
        None,
        stats,
    );
    let expected = |value: Option<&str>| -> Option<Scalar> {
        let value = value.filter(|_| !deprecated)?;
        Some(if data_type == DataType::STRING {
            value.into()
        } else {
            value.as_bytes().into()
        })
    };
    assert_eq!(extract_min_scalar(&data_type, &column), expected(min));
    assert_eq!(extract_max_scalar(&data_type, &column), expected(max));
}

#[rstest]
fn legacy_string_footer_bounds_do_not_prune_matching_groups(
    #[values(false, true)] deprecated: bool,
) {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "ab", "a\u{e9}"]));
    let builder = parquet_reader(write_row_groups(&["s"], [values]));
    let row_group = builder.metadata().row_group(0);
    let predicate = Predicate::gt(col!("s"), lit("ac"));
    assert_eq!(
        extract_max_scalar(&DataType::STRING, row_group.column(0)),
        Some("a\u{e9}".into())
    );
    assert!(RowGroupFilter::apply(row_group, &predicate));

    // Signed byte comparison ranks 0xC3 below 0x62, so a legacy writer records `ab` as the max.
    // Trusted as written, those bounds prune the group and lose the `a\u{e9}` row; marked legacy,
    // they are ignored and the group survives.
    let stats = byte_array_stats(false, Some(&b"a"[..]), Some(&b"ab"[..]), deprecated);
    let column = ColumnChunkMetaData::builder(row_group.column(0).column_descr_ptr())
        .set_num_values(3)
        .set_statistics(stats)
        .build()
        .unwrap();
    let row_group = row_group
        .clone()
        .into_builder()
        .set_column_metadata(vec![column])
        .build()
        .unwrap();
    assert_eq!(RowGroupFilter::apply(&row_group, &predicate), deprecated);
}

#[rstest]
#[case::decimal32("numeric.decimals.decimal32", 10, 5, Some((1_103_200, 1_503_200)))]
#[case::decimal64("numeric.decimals.decimal64", 20, 5, Some((1_106_400, 1_506_400)))]
#[case::decimal128("numeric.decimals.decimal128", 38, 5, Some((1_112_800, 1_512_800)))]
#[case::narrower_scale("numeric.decimals.decimal32", 8, 2, None)]
#[case::insufficient_precision("numeric.decimals.decimal32", 6, 5, None)]
#[case::int8("numeric.ints.int8", 5, 2, Some((0, 400)))]
#[case::int16("numeric.ints.int16", 7, 2, Some((100_000, 100_400)))]
#[case::int32("numeric.ints.int32", 12, 2, Some((100_000_000, 100_000_400)))]
#[case::int64("numeric.ints.int64", 22, 2, Some((100_000_000_000, 100_000_000_400)))]
#[case::date("chrono.date32", 10, 0, None)]
fn decimal_stat_values(
    #[case] column: &str,
    #[case] precision: u8,
    #[case] scale: u8,
    #[case] expected: Option<(i128, i128)>,
) {
    let file = File::open("./tests/data/parquet_row_group_skipping/part-00000-b92e017a-50ba-4676-8322-48fc371c2b59-c000.snappy.parquet").unwrap();
    let metadata = ArrowReaderMetadata::load(&file, reader_options()).unwrap();
    let column = ColumnName::from_naive_str_split(column);
    let predicate = Predicate::from_expr(Expression::column(column.clone()));
    let filter = RowGroupFilter::new(metadata.metadata().row_group(0), &predicate);
    let data_type = DataType::decimal(precision, scale).unwrap();
    let scalar = |bits| Scalar::decimal(bits, precision, scale).unwrap();
    assert_eq!(
        filter.get_min_stat(&column, &data_type),
        expected.map(|(min, _)| scalar(min))
    );
    assert_eq!(
        filter.get_max_stat(&column, &data_type),
        expected.map(|(_, max)| scalar(max))
    );
}

#[rstest]
#[case::greater_positive(Predicate::gt, 1_500_000, 2)]
#[case::less_positive(Predicate::lt, 1_500_000, 5)]
#[case::greater_negative(Predicate::gt, -1_500_000, 5)]
#[case::less_negative(Predicate::lt, -1_500_000, 2)]
#[case::equal_positive(Predicate::eq, 1_500_000, 2)]
#[case::equal_negative(Predicate::eq, -1_500_000, 2)]
fn timestamp_row_group_skipping_rescales_footer_units(
    #[case] comparison: fn(Expression, Expression) -> Predicate,
    #[case] bound: i64,
    #[case] expected_rows: usize,
    #[values(
        ArrowTimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond
    )]
    unit: ArrowTimeUnit,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let values = [-1_999_000, -1_001_000, 0, 1_001_000, 1_999_000]
        .map(|micros| micros_to_unit(micros, unit));
    let col_path = ["add", "partitionValues_parsed", "ts"];
    let bytes = write_timestamp_parquet(
        unit,
        timezone,
        &col_path,
        &[&values[..2], &values[2..3], &values[3..]],
    );
    let (_, scalar) = timestamp_kind(timezone);
    assert_partition_filters_keep(
        bytes,
        &col_path,
        comparison,
        lit(scalar(bound)),
        expected_rows,
    );
}

/// Scale-2 row groups: `[-40.00, -30.00]`, `[10.50, 20.00]`, `[30.00, 40.00]`.
const DECIMAL_ROW_GROUPS: &[&[i128]] = &[&[-4_000, -3_000], &[1_050, 2_000], &[3_000, 4_000]];

#[rstest]
#[case::greater_positive(Predicate::gt, 150_000, 4)]
#[case::less_positive(Predicate::lt, 150_000, 4)]
#[case::greater_negative(Predicate::gt, -350_000, 6)]
#[case::less_negative(Predicate::lt, -350_000, 2)]
#[case::equal_positive(Predicate::eq, 200_000, 2)]
#[case::equal_negative(Predicate::eq, -300_000, 2)]
#[case::equal_absent(Predicate::eq, 500_000, 0)]
fn decimal_row_group_skipping_rescales_footer_scale(
    #[case] comparison: fn(Expression, Expression) -> Predicate,
    #[case] bound: i128,
    #[case] expected_rows: usize,
    #[values(
        (9, PhysicalType::INT32),
        (18, PhysicalType::INT64),
        (20, PhysicalType::FIXED_LEN_BYTE_ARRAY)
    )]
    storage: (u8, PhysicalType),
) {
    let (precision, physical_type) = storage;
    let col_path = ["add", "partitionValues_parsed", "d"];
    let bytes = write_decimal_parquet(precision, 2, &col_path, DECIMAL_ROW_GROUPS);
    assert_eq!(
        parquet_reader(bytes.clone())
            .metadata()
            .row_group(0)
            .column(0)
            .column_type(),
        physical_type
    );
    let bound = lit(Scalar::decimal(bound, 22, 4).unwrap());
    assert_partition_filters_keep(bytes, &col_path, comparison, bound, expected_rows);
}

#[rstest]
fn decimal_row_group_skipping_keeps_groups_for_narrower_literal_scale(
    #[values(9, 18, 20)] precision: u8,
) {
    let col_path = ["d"];
    let bytes = write_decimal_parquet(precision, 2, &col_path, DECIMAL_ROW_GROUPS);
    // Scale-2 footer bounds cannot be widened to the literal's scale 1, so they are unknown and
    // even the group whose rows all exceed 15.0 must survive.
    let predicate = Predicate::lt(
        Expression::column(col_path),
        lit(Scalar::decimal(150, 10, 1).unwrap()),
    );
    let rows = count_rows(parquet_reader(bytes).with_row_group_filter(&predicate, None));
    assert_eq!(rows, 6);
}

#[rstest]
#[case::millis(ArrowTimeUnit::Millisecond, 1_580_544_550_000, 1_580_544_550_000_000)]
#[case::negative_millis(ArrowTimeUnit::Millisecond, -1, -1_000)]
#[case::micros_max(ArrowTimeUnit::Microsecond, i64::MAX, i64::MAX)]
#[case::micros_min(ArrowTimeUnit::Microsecond, i64::MIN, i64::MIN)]
#[case::nanos(ArrowTimeUnit::Nanosecond, 1_999, 1)]
#[case::negative_nanos(ArrowTimeUnit::Nanosecond, -1_999, -1)]
#[case::sub_microsecond(ArrowTimeUnit::Nanosecond, 999, 0)]
#[case::negative_sub_microsecond(ArrowTimeUnit::Nanosecond, -999, 0)]
fn timestamp_footer_stats_match_arrow_microsecond_cast(
    #[case] unit: ArrowTimeUnit,
    #[case] raw: i64,
    #[case] expected: i64,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(unit, timezone, &["ts"], &[&[raw]]);
    let builder = parquet_reader(bytes);
    let predicate = column_pred!("ts");
    let filter = RowGroupFilter::new(builder.metadata().row_group(0), &predicate);
    let (data_type, scalar) = timestamp_kind(timezone);
    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &data_type),
        Some(scalar(expected))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &data_type),
        Some(scalar(expected))
    );

    let batch = builder.build().unwrap().next().unwrap().unwrap();
    let micros_type =
        ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, timezone.map(Into::into));
    let micros = cast(batch.column(0), &micros_type).unwrap();
    assert_eq!(
        micros.as_primitive::<TimestampMicrosecondType>().value(0),
        expected
    );
}

#[rstest]
#[case::max_overflow(&[-1, i64::MAX / 1_000 + 1], Some(-1_000), None)]
#[case::min_underflow(&[i64::MIN / 1_000 - 1, 1], None, Some(1_000))]
fn timestamp_footer_stat_overflow_keeps_row_group(
    #[case] raw: &[i64],
    #[case] expected_min: Option<i64>,
    #[case] expected_max: Option<i64>,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(ArrowTimeUnit::Millisecond, timezone, &["ts"], &[raw]);
    let builder = parquet_reader(bytes);
    let row_group = builder.metadata().row_group(0);
    let predicate = column_pred!("ts");
    let filter = RowGroupFilter::new(row_group, &predicate);
    let (data_type, scalar) = timestamp_kind(timezone);
    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &data_type),
        expected_min.map(scalar)
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &data_type),
        expected_max.map(scalar)
    );

    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(col("ts") < lit(scalar(0))))
    ));
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(col("ts") > lit(scalar(0))))
    ));
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(col("ts") == lit(scalar(0))))
    ));
    if let Some(min) = expected_min {
        assert!(!RowGroupFilter::apply(
            row_group,
            &Predicate::from_expr(expr!(col("ts") < lit(scalar(min))))
        ));
    }
    if let Some(max) = expected_max {
        assert!(!RowGroupFilter::apply(
            row_group,
            &Predicate::from_expr(expr!(col("ts") > lit(scalar(max))))
        ));
    }
}

#[rstest]
#[case::missing_statistics(false, false, false)]
#[case::missing_bounds(true, false, false)]
#[case::min_only(true, true, false)]
#[case::max_only(true, false, true)]
fn timestamp_row_group_skipping_uses_only_available_bounds(
    #[case] has_statistics: bool,
    #[case] has_min: bool,
    #[case] has_max: bool,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(
        ArrowTimeUnit::Millisecond,
        timezone,
        &["ts"],
        &[&[1_000, 2_000]],
    );
    let builder = parquet_reader(bytes);
    let row_group = builder.metadata().row_group(0);
    let mut column =
        ColumnChunkMetaData::builder(row_group.column(0).column_descr_ptr()).set_num_values(2);
    if has_statistics {
        column = column.set_statistics(Statistics::int64(
            has_min.then_some(1_000),
            has_max.then_some(2_000),
            None,
            Some(0),
            false,
        ));
    }
    let row_group = row_group
        .clone()
        .into_builder()
        .set_column_metadata(vec![column.build().unwrap()])
        .build()
        .unwrap();
    let predicate = column_pred!("ts");
    let filter = RowGroupFilter::new(&row_group, &predicate);
    let (data_type, scalar) = timestamp_kind(timezone);

    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &data_type),
        has_min.then(|| scalar(1_000_000))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &data_type),
        has_max.then(|| scalar(2_000_000))
    );
    assert!(RowGroupFilter::apply(
        &row_group,
        &Predicate::from_expr(expr!(col("ts") == lit(scalar(1_000_000))))
    ));
    assert_eq!(
        RowGroupFilter::apply(
            &row_group,
            &Predicate::from_expr(expr!(col("ts") < lit(scalar(1_000_000))))
        ),
        !has_min
    );
    assert_eq!(
        RowGroupFilter::apply(
            &row_group,
            &Predicate::from_expr(expr!(col("ts") > lit(scalar(2_000_000))))
        ),
        !has_max
    );
}

#[rstest]
#[case::unannotated(None, ConvertedType::NONE, Some(1_000))]
#[case::legacy_millis(None, ConvertedType::TIMESTAMP_MILLIS, Some(1_000_000))]
#[case::legacy_micros(None, ConvertedType::TIMESTAMP_MICROS, Some(1_000))]
#[case::legacy_time(None, ConvertedType::TIME_MICROS, None)]
#[case::legacy_signed_integer(None, ConvertedType::INT_64, None)]
#[case::legacy_unsigned_integer(None, ConvertedType::UINT_64, None)]
#[case::legacy_decimal(None, ConvertedType::DECIMAL, None)]
#[case::logical_time(
    Some(LogicalType::time(true, TimeUnit::MICROS)),
    ConvertedType::TIME_MICROS,
    None
)]
#[case::logical_nanos_time(
    Some(LogicalType::time(true, TimeUnit::NANOS)),
    ConvertedType::NONE,
    None
)]
#[case::logical_signed_integer(Some(LogicalType::integer(64, true)), ConvertedType::INT_64, None)]
#[case::logical_unsigned_integer(
    Some(LogicalType::integer(64, false)),
    ConvertedType::UINT_64,
    None
)]
#[case::logical_decimal(Some(LogicalType::decimal(2, 10)), ConvertedType::DECIMAL, None)]
fn timestamp_footer_stats_respect_annotations(
    #[case] logical_type: Option<LogicalType>,
    #[case] converted_type: ConvertedType,
    #[case] expected: Option<i64>,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let decimal = (converted_type == ConvertedType::DECIMAL).then_some((10, 2));
    let stats = Statistics::int64(Some(1_000), Some(1_000), None, Some(0), false);
    let column = annotated_chunk(
        PhysicalType::INT64,
        logical_type,
        converted_type,
        decimal,
        stats,
    );
    let (data_type, scalar) = timestamp_kind(timezone);
    let expected = expected.map(scalar);
    assert_eq!(extract_min_scalar(&data_type, &column), expected.clone());
    assert_eq!(extract_max_scalar(&data_type, &column), expected);
}

#[cfg(feature = "nanosecond-timestamps")]
#[rstest]
#[case::greater_positive(Predicate::gt, 1_500_000_000, 2)]
#[case::less_positive(Predicate::lt, 1_500_000_000, 5)]
#[case::greater_negative(Predicate::gt, -1_500_000_000, 5)]
#[case::less_negative(Predicate::lt, -1_500_000_000, 2)]
#[case::equal_positive(Predicate::eq, 1_500_000_000, 2)]
#[case::equal_negative(Predicate::eq, -1_500_000_000, 2)]
fn timestamp_nanos_row_group_skipping_rescales_footer_units(
    #[case] comparison: fn(Expression, Expression) -> Predicate,
    #[case] bound: i64,
    #[case] expected_rows: usize,
    #[values(
        ArrowTimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond
    )]
    unit: ArrowTimeUnit,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let values = [-1_999_000, -1_001_000, 0, 1_001_000, 1_999_000]
        .map(|micros| micros_to_unit(micros, unit));
    let col_path = ["add", "partitionValues_parsed", "ts"];
    let bytes = write_timestamp_parquet(
        unit,
        timezone,
        &col_path,
        &[&values[..2], &values[2..3], &values[3..]],
    );
    let (_, scalar) = timestamp_nanos_kind(timezone);
    let bound = lit(scalar(bound));
    let count_rows = |builder: ParquetRecordBatchReaderBuilder<Bytes>| -> usize {
        builder
            .build()
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum()
    };
    let builder = || parquet_reader(bytes.clone());

    let predicate = comparison(Expression::column(col_path), bound.clone());
    assert_eq!(
        count_rows(builder().with_row_group_filter(&predicate, None)),
        expected_rows
    );

    let predicate = comparison(col!("ts"), bound);
    let partition_columns = HashSet::from(["ts".into()]);
    assert_eq!(
        count_rows(builder().with_checkpoint_row_group_filter(
            &predicate,
            &partition_columns,
            None
        )),
        expected_rows
    );
}

#[cfg(feature = "nanosecond-timestamps")]
#[rstest]
#[case::millis(
    ArrowTimeUnit::Millisecond,
    1_580_544_550_123,
    1_580_544_550_123_000_000
)]
#[case::negative_millis(ArrowTimeUnit::Millisecond, -1, -1_000_000)]
#[case::micros(
    ArrowTimeUnit::Microsecond,
    1_580_544_550_123_456,
    1_580_544_550_123_456_000
)]
#[case::negative_micros(ArrowTimeUnit::Microsecond, -1, -1_000)]
#[case::nanos_max(ArrowTimeUnit::Nanosecond, i64::MAX, i64::MAX)]
#[case::nanos_min(ArrowTimeUnit::Nanosecond, i64::MIN, i64::MIN)]
fn timestamp_nanos_footer_stats_match_arrow_nanosecond_cast(
    #[case] unit: ArrowTimeUnit,
    #[case] raw: i64,
    #[case] expected: i64,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(unit, timezone, &["ts"], &[&[raw]]);
    let builder = parquet_reader(bytes);
    let predicate = column_pred!("ts");
    let filter = RowGroupFilter::new(builder.metadata().row_group(0), &predicate);
    let (data_type, scalar) = timestamp_nanos_kind(timezone);
    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &data_type),
        Some(scalar(expected))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &data_type),
        Some(scalar(expected))
    );

    let batch = builder.build().unwrap().next().unwrap().unwrap();
    let nanos_type = ArrowDataType::Timestamp(ArrowTimeUnit::Nanosecond, timezone.map(Into::into));
    let nanos = cast(batch.column(0), &nanos_type).unwrap();
    assert_eq!(
        nanos.as_primitive::<TimestampNanosecondType>().value(0),
        expected
    );
}

#[cfg(feature = "nanosecond-timestamps")]
#[rstest]
#[case::millis_max_overflow(ArrowTimeUnit::Millisecond, &[-1, i64::MAX / 1_000_000 + 1], Some(-1_000_000), None)]
#[case::millis_min_underflow(ArrowTimeUnit::Millisecond, &[i64::MIN / 1_000_000 - 1, 1], None, Some(1_000_000))]
#[case::micros_max_overflow(ArrowTimeUnit::Microsecond, &[-1, i64::MAX / 1_000 + 1], Some(-1_000), None)]
#[case::micros_min_underflow(ArrowTimeUnit::Microsecond, &[i64::MIN / 1_000 - 1, 1], None, Some(1_000))]
fn timestamp_nanos_footer_stat_overflow_keeps_row_group(
    #[case] unit: ArrowTimeUnit,
    #[case] raw: &[i64],
    #[case] expected_min: Option<i64>,
    #[case] expected_max: Option<i64>,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(unit, timezone, &["ts"], &[raw]);
    let builder = parquet_reader(bytes);
    let row_group = builder.metadata().row_group(0);
    let predicate = column_pred!("ts");
    let filter = RowGroupFilter::new(row_group, &predicate);
    let (data_type, scalar) = timestamp_nanos_kind(timezone);
    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &data_type),
        expected_min.map(scalar)
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &data_type),
        expected_max.map(scalar)
    );
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(col("ts") < lit(scalar(0))))
    ));
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(col("ts") > lit(scalar(0))))
    ));
}

#[cfg(feature = "nanosecond-timestamps")]
#[rstest]
#[case::nanos(
    Some(LogicalType::timestamp(true, TimeUnit::NANOS)),
    ConvertedType::NONE,
    Some(1_000)
)]
#[case::micros(
    Some(LogicalType::timestamp(true, TimeUnit::MICROS)),
    ConvertedType::NONE,
    Some(1_000_000)
)]
#[case::legacy_millis(None, ConvertedType::TIMESTAMP_MILLIS, Some(1_000_000_000))]
#[case::legacy_micros(None, ConvertedType::TIMESTAMP_MICROS, Some(1_000_000))]
#[case::unannotated(None, ConvertedType::NONE, None)]
#[case::legacy_time(None, ConvertedType::TIME_MICROS, None)]
#[case::logical_signed_integer(Some(LogicalType::integer(64, true)), ConvertedType::INT_64, None)]
fn timestamp_nanos_footer_stats_respect_annotations(
    #[case] logical_type: Option<LogicalType>,
    #[case] converted_type: ConvertedType,
    #[case] expected: Option<i64>,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let column = Type::primitive_type_builder("ts", PhysicalType::INT64)
        .with_logical_type(logical_type)
        .with_converted_type(converted_type)
        .build()
        .unwrap();
    let column = ColumnDescriptor::new(Arc::new(column), 0, 0, ColumnPath::from("ts"));
    let stats = Statistics::int64(Some(1_000), Some(1_000), None, Some(0), false);
    let column = ColumnChunkMetaData::builder(Arc::new(column))
        .set_statistics(stats)
        .build()
        .unwrap();
    let (data_type, scalar) = timestamp_nanos_kind(timezone);
    let expected = expected.map(scalar);
    assert_eq!(extract_min_scalar(&data_type, &column), expected.clone());
    assert_eq!(extract_max_scalar(&data_type, &column), expected);
}

#[rstest]
#[case::logical_decimal(
    Some(LogicalType::decimal(2, 9)),
    ConvertedType::DECIMAL,
    1_050,
    Some(105_000)
)]
#[case::legacy_decimal(None, ConvertedType::DECIMAL, 1_050, Some(105_000))]
#[case::unannotated(None, ConvertedType::NONE, 1_050, Some(10_500_000))]
#[case::logical_signed_integer(
    Some(LogicalType::integer(8, true)),
    ConvertedType::INT_8,
    105,
    Some(1_050_000)
)]
#[case::negative_logical_signed_integer(
    Some(LogicalType::integer(8, true)),
    ConvertedType::INT_8,
    -105,
    Some(-1_050_000)
)]
#[case::legacy_signed_integer(None, ConvertedType::INT_16, 1_050, Some(10_500_000))]
#[case::logical_unsigned_integer(
    Some(LogicalType::integer(32, false)),
    ConvertedType::UINT_32,
    1_050,
    None
)]
#[case::legacy_unsigned_integer(None, ConvertedType::UINT_32, 1_050, None)]
#[case::logical_date(Some(LogicalType::Date), ConvertedType::DATE, 1_050, None)]
#[case::legacy_date(None, ConvertedType::DATE, 1_050, None)]
fn decimal_footer_stats_respect_annotations(
    #[case] logical_type: Option<LogicalType>,
    #[case] converted_type: ConvertedType,
    #[case] value: i32,
    #[case] expected: Option<i128>,
) {
    let decimal = (converted_type == ConvertedType::DECIMAL).then_some((9, 2));
    let stats = Statistics::int32(Some(value), Some(value), None, Some(0), false);
    let column = annotated_chunk(
        PhysicalType::INT32,
        logical_type,
        converted_type,
        decimal,
        stats,
    );
    let data_type = DataType::decimal(14, 4).unwrap();
    let expected = expected.map(|bits| Scalar::decimal(bits, 14, 4).unwrap());
    assert_eq!(extract_min_scalar(&data_type, &column), expected.clone());
    assert_eq!(extract_max_scalar(&data_type, &column), expected);
}

#[rstest]
#[case::decimal(
    Some(LogicalType::decimal(2, 20)),
    ConvertedType::DECIMAL,
    16,
    false,
    Some(105_000)
)]
#[case::deprecated_bounds(
    Some(LogicalType::decimal(2, 20)),
    ConvertedType::DECIMAL,
    16,
    true,
    None
)]
#[case::truncated_bounds(
    Some(LogicalType::decimal(2, 20)),
    ConvertedType::DECIMAL,
    8,
    false,
    None
)]
#[case::unannotated(None, ConvertedType::NONE, 16, false, None)]
fn decimal_fixed_len_byte_array_footer_stats_respect_annotations(
    #[case] logical_type: Option<LogicalType>,
    #[case] converted_type: ConvertedType,
    #[case] width: usize,
    #[case] deprecated: bool,
    #[case] expected: Option<i128>,
) {
    let bytes = FixedLenByteArray::from(1_050i128.to_be_bytes()[16 - width..].to_vec());
    let stats = Statistics::fixed_len_byte_array(
        Some(bytes.clone()),
        Some(bytes),
        None,
        Some(0),
        deprecated,
    );
    let decimal = (converted_type == ConvertedType::DECIMAL).then_some((20, 2));
    let column = annotated_chunk(
        PhysicalType::FIXED_LEN_BYTE_ARRAY,
        logical_type,
        converted_type,
        decimal,
        stats,
    );
    let data_type = DataType::decimal(22, 4).unwrap();
    let expected = expected.map(|bits| Scalar::decimal(bits, 22, 4).unwrap());
    assert_eq!(extract_min_scalar(&data_type, &column), expected.clone());
    assert_eq!(extract_max_scalar(&data_type, &column), expected);
}

#[test]
fn byte_array_decimal_footer_stats_yield_no_bound() {
    let bytes = ByteArray::from(1_050i128.to_be_bytes().to_vec());
    let stats = Statistics::byte_array(Some(bytes.clone()), Some(bytes), None, Some(0), false);
    let column = annotated_chunk(
        PhysicalType::BYTE_ARRAY,
        Some(LogicalType::decimal(2, 20)),
        ConvertedType::DECIMAL,
        Some((20, 2)),
        stats,
    );
    let data_type = DataType::decimal(22, 4).unwrap();
    assert_eq!(extract_min_scalar(&data_type, &column), None);
    assert_eq!(extract_max_scalar(&data_type, &column), None);
}

#[rstest]
#[case::zero(0, Some(0))]
#[case::fits(1, Some(10i128.pow(37)))]
#[case::exceeds_precision(10, None)]
#[case::rescale_overflow(i128::MAX, None)]
#[case::negative_rescale_overflow(i128::MIN, None)]
fn decimal_footer_stats_reject_values_that_do_not_fit_target(
    #[case] value: i128,
    #[case] expected: Option<i128>,
) {
    let bytes = FixedLenByteArray::from(value.to_be_bytes().to_vec());
    let stats =
        Statistics::fixed_len_byte_array(Some(bytes.clone()), Some(bytes), None, Some(0), false);
    let column = annotated_chunk(
        PhysicalType::FIXED_LEN_BYTE_ARRAY,
        Some(LogicalType::decimal(0, 1)),
        ConvertedType::DECIMAL,
        Some((1, 0)),
        stats,
    );
    let data_type = DataType::decimal(38, 37).unwrap();
    let expected = expected.map(|bits| Scalar::decimal(bits, 38, 37).unwrap());
    assert_eq!(extract_min_scalar(&data_type, &column), expected.clone());
    assert_eq!(extract_max_scalar(&data_type, &column), expected);
}

#[rstest]
fn decimal_footer_stats_match_reader_cast(
    #[values(
        ArrowDataType::Int8,
        ArrowDataType::Int16,
        ArrowDataType::Int32,
        ArrowDataType::Int64,
        ArrowDataType::Decimal128(9, 2),
        ArrowDataType::Decimal128(18, 2),
        ArrowDataType::Decimal128(20, 2),
        ArrowDataType::Decimal256(40, 2)
    )]
    source_type: ArrowDataType,
    #[values(4, 5, 10, 12, 14, 20, 22, 38)] precision: u8,
    #[values(0, 1, 2, 4)] scale: u8,
) {
    let source = cast(&Int64Array::from(vec![-105, 105]), &source_type).unwrap();
    let builder = parquet_reader(write_row_groups(&["d"], [source.clone()]));
    let column = builder.metadata().row_group(0).column(0);
    let target = DataType::decimal(precision, scale).unwrap();
    let expected = match ensure_data_types(&target, &source_type, ValidationMode::TypesOnly) {
        Ok(_) => {
            let opts = CastOptions {
                safe: false,
                ..Default::default()
            };
            let widened = cast_with_options(
                &source,
                &ArrowDataType::Decimal128(precision, scale as i8),
                &opts,
            )
            .unwrap();
            let widened = widened.as_primitive::<Decimal128Type>();
            let bound = |i| Some(Scalar::decimal(widened.value(i), precision, scale).unwrap());
            (bound(0), bound(1))
        }
        Err(_) => (None, None),
    };
    assert_eq!(extract_min_scalar(&target, column), expected.0);
    assert_eq!(extract_max_scalar(&target, column), expected.1);
}

#[rstest]
#[case::no_statistics(false, false, false)]
#[case::no_bounds(true, false, false)]
#[case::min_only(true, true, false)]
#[case::max_only(true, false, true)]
#[case::both_bounds(true, true, true)]
fn decimal_missing_bounds_do_not_prune_matching_groups(
    #[case] has_statistics: bool,
    #[case] has_min: bool,
    #[case] has_max: bool,
    #[values(9, 18, 20)] precision: u8,
) {
    let bytes = write_decimal_parquet(precision, 2, &["d"], &[&[1_050, 2_000]]);
    let builder = parquet_reader(bytes);
    let row_group = builder.metadata().row_group(0);
    let descriptor = row_group.column(0).column_descr_ptr();
    let mut column = ColumnChunkMetaData::builder(descriptor.clone()).set_num_values(2);
    if has_statistics {
        let stats = match descriptor.physical_type() {
            PhysicalType::INT32 => Statistics::int32(
                has_min.then_some(1_050),
                has_max.then_some(2_000),
                None,
                Some(0),
                false,
            ),
            PhysicalType::INT64 => Statistics::int64(
                has_min.then_some(1_050),
                has_max.then_some(2_000),
                None,
                Some(0),
                false,
            ),
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                let width = descriptor.type_length() as usize;
                let bytes = |value: i128| {
                    FixedLenByteArray::from(value.to_be_bytes()[16 - width..].to_vec())
                };
                Statistics::fixed_len_byte_array(
                    has_min.then(|| bytes(1_050)),
                    has_max.then(|| bytes(2_000)),
                    None,
                    Some(0),
                    false,
                )
            }
            physical_type => panic!("Unexpected decimal physical type: {physical_type:?}"),
        };
        column = column.set_statistics(stats);
    }
    let row_group = row_group
        .clone()
        .into_builder()
        .set_column_metadata(vec![column.build().unwrap()])
        .build()
        .unwrap();
    let predicate = column_pred!("d");
    let filter = RowGroupFilter::new(&row_group, &predicate);
    let target = DataType::decimal(22, 4).unwrap();
    let scalar = |value| Scalar::decimal(value, 22, 4).unwrap();
    assert_eq!(
        filter.get_min_stat(&column_name!("d"), &target),
        has_min.then(|| scalar(105_000))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("d"), &target),
        has_max.then(|| scalar(200_000))
    );
    assert!(RowGroupFilter::apply(
        &row_group,
        &Predicate::eq(col!("d"), lit(scalar(105_000)))
    ));
    assert_eq!(
        RowGroupFilter::apply(&row_group, &Predicate::lt(col!("d"), lit(scalar(105_000)))),
        !has_min
    );
    assert_eq!(
        RowGroupFilter::apply(&row_group, &Predicate::gt(col!("d"), lit(scalar(200_000)))),
        !has_max
    );
}

#[test]
fn test_decimal_bits_from_bytes_sign_extends_negative_stats() {
    // FIXED_LEN_BYTE_ARRAY decimal statistics are `type_length`-wide big-endian two's-complement
    // byte arrays, so a negative value usually occupies fewer than 16 bytes. Decoding must
    // sign-extend the high bytes; zero-padding turns a negative stat into a large positive one,
    // which makes row-group skipping prune groups that actually contain matching rows.

    // -1 unscaled, one byte: 0xFF.
    assert_eq!(decimal_bits_from_bytes(&[0xFF]), Some(-1));

    // -256 unscaled, two bytes: 0xFF00.
    assert_eq!(decimal_bits_from_bytes(&[0xFF, 0x00]), Some(-256));

    // Positive values must stay correct.
    assert_eq!(decimal_bits_from_bytes(&[0x01]), Some(1));

    // Empty slice: no most-significant byte, treated as non-negative, decodes to 0.
    assert_eq!(decimal_bits_from_bytes(&[]), Some(0));

    // Full 16-byte negative value: every byte is copied, so the fill is unused.
    assert_eq!(decimal_bits_from_bytes(&(-1i128).to_be_bytes()), Some(-1));

    // Wider than i128: the reader decodes such columns as Decimal256, which Kernel cannot read.
    assert_eq!(decimal_bits_from_bytes(&[0x00; 17]), None);
}

#[rstest]
fn timestamp_checkpoint_stats_rescale_before_widening(
    #[values(
        ArrowTimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond
    )]
    unit: ArrowTimeUnit,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
    #[values(MIN_VALUES, MAX_VALUES)] stat: &str,
) {
    let bytes = write_timestamp_parquet(
        unit,
        timezone,
        &["add", "stats_parsed", stat, "ts"],
        &[&[micros_to_unit(1_001_000, unit)]],
    );
    let builder = parquet_reader(bytes);
    let predicate = column_pred!("ts");
    let filter =
        CheckpointRowGroupFilter::new(builder.metadata().row_group(0), &predicate, &NO_PARTITIONS);
    let (data_type, scalar) = timestamp_kind(timezone);
    let (actual, expected) = if stat == MIN_VALUES {
        (
            filter.get_min_stat(&column_name!("ts"), &data_type),
            1_001_000,
        )
    } else {
        (
            filter.get_max_stat(&column_name!("ts"), &data_type),
            1_001_999,
        )
    };
    assert_eq!(actual, Some(scalar(expected)));
}

// Checkpoint max stats are widened by 999_999ns to account for millisecond truncation in
// JSON-serialized stats, after rescaling from the footer unit, saturating at i64::MAX.
#[cfg(feature = "nanosecond-timestamps")]
#[rstest]
#[case::mid_range(1_001_000, 1_001_000_000, 1_001_999_999)]
// 2262-04-11T23:47:16.854Z: adding 999_999ns exceeds i64::MAX (2262-04-11T23:47:16.854775807Z)
// and must clamp to i64::MAX rather than overflow.
#[case::near_i64_max_clamps(9_223_372_036_854_000, 9_223_372_036_854_000_000, i64::MAX)]
fn timestamp_nanos_checkpoint_stats_rescale_before_widening(
    #[case] micros: i64,
    #[case] expected_min: i64,
    #[case] expected_max: i64,
    #[values(
        ArrowTimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond
    )]
    unit: ArrowTimeUnit,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
    #[values(MIN_VALUES, MAX_VALUES)] stat: &str,
) {
    let bytes = write_timestamp_parquet(
        unit,
        timezone,
        &["add", "stats_parsed", stat, "ts"],
        &[&[micros_to_unit(micros, unit)]],
    );
    let builder = parquet_reader(bytes);
    let predicate = column_pred!("ts");
    let filter =
        CheckpointRowGroupFilter::new(builder.metadata().row_group(0), &predicate, &NO_PARTITIONS);
    let (data_type, scalar) = timestamp_nanos_kind(timezone);
    let (actual, expected) = if stat == MIN_VALUES {
        (
            filter.get_min_stat(&column_name!("ts"), &data_type),
            expected_min,
        )
    } else {
        (
            filter.get_max_stat(&column_name!("ts"), &data_type),
            expected_max,
        )
    };
    assert_eq!(actual, Some(scalar(expected)));
}

#[rstest]
fn decimal_checkpoint_stats_rescale_footer_scale(
    #[values(9, 18, 20)] precision: u8,
    #[values(MIN_VALUES, MAX_VALUES)] stat: &str,
) {
    let col_path = ["add", "stats_parsed", stat, "d"];
    let bytes = write_decimal_parquet(precision, 2, &col_path, &[&[6_789]]);
    let builder = parquet_reader(bytes);
    let predicate = column_pred!("d");
    let filter =
        CheckpointRowGroupFilter::new(builder.metadata().row_group(0), &predicate, &NO_PARTITIONS);
    let data_type = DataType::decimal(23, 5).unwrap();
    let actual = if stat == MIN_VALUES {
        filter.get_min_stat(&column_name!("d"), &data_type)
    } else {
        filter.get_max_stat(&column_name!("d"), &data_type)
    };
    assert_eq!(actual, Some(Scalar::decimal(6_789_000, 23, 5).unwrap()));
}

#[rstest]
fn timestamp_checkpoint_meta_predicate_preserves_truncated_max(
    #[values(
        ArrowTimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond
    )]
    unit: ArrowTimeUnit,
    #[values(None, Some("UTC"))] timezone: Option<&str>,
) {
    let bytes = write_timestamp_parquet(
        unit,
        timezone,
        &["stats_parsed", MAX_VALUES, "ts"],
        &[
            &[micros_to_unit(1_000_000, unit)],
            &[micros_to_unit(1_001_000, unit)],
        ],
    );
    let (_, scalar) = timestamp_kind(timezone);
    let predicate = as_checkpoint_skipping_predicate(
        &Predicate::from_expr(expr!(col("ts") > lit(scalar(1_001_500)))),
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::from([column_name!("ts")]),
    )
    .unwrap();
    let rows = count_rows(parquet_reader(bytes).with_row_group_filter(&predicate, None));
    assert_eq!(rows, 1);
}

fn parquet_reader<T: ChunkReader + 'static>(data: T) -> ParquetRecordBatchReaderBuilder<T> {
    ParquetRecordBatchReaderBuilder::try_new_with_options(data, reader_options()).unwrap()
}

fn count_rows(builder: ParquetRecordBatchReaderBuilder<Bytes>) -> usize {
    builder
        .build()
        .unwrap()
        .map(|batch| batch.unwrap().num_rows())
        .sum()
}

/// Asserts that the data filter on `col_path` (nested under `add.partitionValues_parsed`) and the
/// checkpoint filter on its leaf as a partition column both keep `expected_rows` rows.
fn assert_partition_filters_keep(
    bytes: Bytes,
    col_path: &[&str],
    comparison: fn(Expression, Expression) -> Predicate,
    bound: Expression,
    expected_rows: usize,
) {
    let predicate = comparison(Expression::column(col_path.iter().copied()), bound.clone());
    assert_eq!(
        count_rows(parquet_reader(bytes.clone()).with_row_group_filter(&predicate, None)),
        expected_rows
    );

    let leaf = *col_path.last().unwrap();
    let predicate = comparison(Expression::column([leaf]), bound);
    let partition_columns = HashSet::from([leaf.into()]);
    assert_eq!(
        count_rows(parquet_reader(bytes).with_checkpoint_row_group_filter(
            &predicate,
            &partition_columns,
            None
        )),
        expected_rows
    );
}

fn write_timestamp_parquet(
    unit: ArrowTimeUnit,
    timezone: Option<&str>,
    col_path: &[&str],
    row_groups: &[&[i64]],
) -> Bytes {
    let data_type = ArrowDataType::Timestamp(unit, timezone.map(Into::into));
    let arrays = row_groups
        .iter()
        .map(|&values| cast(&Int64Array::from(values.to_vec()), &data_type).unwrap());
    write_row_groups(col_path, arrays)
}

fn write_decimal_parquet(
    precision: u8,
    scale: i8,
    col_path: &[&str],
    row_groups: &[&[i128]],
) -> Bytes {
    let arrays = row_groups.iter().map(|&values| -> ArrayRef {
        let array = Decimal128Array::from(values.to_vec())
            .with_precision_and_scale(precision, scale)
            .unwrap();
        Arc::new(array)
    });
    write_row_groups(col_path, arrays)
}

/// Writes one row group per array, each stored as the leaf column at `col_path`.
fn write_row_groups(col_path: &[&str], row_groups: impl IntoIterator<Item = ArrayRef>) -> Bytes {
    let mut writer = None;
    for array in row_groups {
        let (field, array) = wrap_in_nested_struct(col_path, array);
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        let writer =
            writer.get_or_insert_with(|| ArrowWriter::try_new(Vec::new(), schema, None).unwrap());
        writer.write(&batch).unwrap();
        // Flush each supplied group so the tests control its footer bounds.
        writer.flush().unwrap();
    }
    writer.unwrap().into_inner().unwrap().into()
}

/// `deprecated` marks the bounds as legacy `min`/`max` footer fields.
fn byte_array_stats(
    fixed_len: bool,
    min: Option<&[u8]>,
    max: Option<&[u8]>,
    deprecated: bool,
) -> Statistics {
    let min = min.map(ByteArray::from);
    let max = max.map(ByteArray::from);
    if fixed_len {
        Statistics::fixed_len_byte_array(
            min.map(Into::into),
            max.map(Into::into),
            None,
            Some(0),
            deprecated,
        )
    } else {
        Statistics::byte_array(min, max, None, Some(0), deprecated)
    }
}

/// `decimal` is the legacy `(precision, scale)` pair; FIXED_LEN_BYTE_ARRAY columns are 16 bytes
/// wide.
fn annotated_chunk(
    physical_type: PhysicalType,
    logical_type: Option<LogicalType>,
    converted_type: ConvertedType,
    decimal: Option<(i32, i32)>,
    stats: Statistics,
) -> ColumnChunkMetaData {
    let mut builder = Type::primitive_type_builder("c", physical_type)
        .with_logical_type(logical_type.clone())
        .with_converted_type(converted_type)
        .with_length(16);
    if let Some((precision, scale)) = decimal {
        builder = builder.with_precision(precision).with_scale(scale);
    }
    let column = ColumnDescriptor::new(
        Arc::new(builder.build().unwrap()),
        0,
        0,
        ColumnPath::from("c"),
    );
    assert_eq!(column.logical_type_ref(), logical_type.as_ref());
    ColumnChunkMetaData::builder(Arc::new(column))
        .set_statistics(stats)
        .build()
        .unwrap()
}

fn timestamp_kind(timezone: Option<&str>) -> (DataType, fn(i64) -> Scalar) {
    match timezone {
        Some(_) => (DataType::TIMESTAMP, Scalar::Timestamp),
        None => (DataType::TIMESTAMP_NTZ, Scalar::TimestampNtz),
    }
}

#[cfg(feature = "nanosecond-timestamps")]
fn timestamp_nanos_kind(timezone: Option<&str>) -> (DataType, fn(i64) -> Scalar) {
    match timezone {
        Some(_) => (DataType::TIMESTAMP_NANOS, Scalar::TimestampNanos),
        None => (DataType::TIMESTAMP_NANOS_NTZ, Scalar::TimestampNanosNtz),
    }
}

fn micros_to_unit(micros: i64, unit: ArrowTimeUnit) -> i64 {
    match unit {
        ArrowTimeUnit::Millisecond => micros / 1_000,
        ArrowTimeUnit::Microsecond => micros,
        ArrowTimeUnit::Nanosecond => micros * 1_000,
        ArrowTimeUnit::Second => unreachable!(),
    }
}

// A missing footer null count decodes to `None`; an exact zero is preserved as `Some(0)`. Parquet
// Supported parquet versions distinguish the two (arrow-rs#9451).
#[test]
fn test_extract_nullcount_distinguishes_missing_from_zero() {
    let stats = |null_count| Statistics::int64(Some(1), Some(2), None, null_count, false);
    assert_eq!(extract_nullcount(None), None);
    assert_eq!(extract_nullcount(Some(&stats(None))), None);
    assert_eq!(extract_nullcount(Some(&stats(Some(0)))), Some(0));
    assert_eq!(extract_nullcount(Some(&stats(Some(3)))), Some(3));
}

// A zero null count lets IS NULL prune a column with no nulls; a positive count keeps it. The
// fixture's `varlen.utf8` has 0 nulls, `bool` has 3.
#[test]
fn test_row_group_filter_is_null_prunes_when_nullcount_is_zero() {
    let file = File::open("./tests/data/parquet_row_group_skipping/part-00000-b92e017a-50ba-4676-8322-48fc371c2b59-c000.snappy.parquet").unwrap();
    let metadata = ArrowReaderMetadata::load(&file, reader_options()).unwrap();
    let row_group = metadata.metadata().row_group(0);

    assert!(!RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(is_null(col("varlen.utf8"))))
    ));
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::from_expr(expr!(is_null(col("bool"))))
    ));
}

#[cfg(feature = "nanosecond-timestamps")]
#[test]
fn test_row_group_filter_reads_timestamp_nanos_footer_stats() {
    use crate::arrow::array::TimestampNanosecondArray;
    use crate::arrow::datatypes::TimeUnit;

    let values = vec![1_000_000_001i64, 1_000_000_500, 1_000_000_999];
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "ts_ntz",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampNanosecondArray::from(values.clone()).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(values)),
        ],
    )
    .unwrap();
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let mut writer =
        ArrowWriter::try_new(tmp.as_file().try_clone().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let metadata = ArrowReaderMetadata::load(tmp.as_file(), Default::default()).unwrap();
    let row_group = metadata.metadata().row_group(0);

    // Parquet stats for nanosecond timestamp columns are read at full precision,
    // not widened like checkpoint stats.
    let columns = Predicate::and_from(vec![column_pred!("ts"), column_pred!("ts_ntz")]);
    let filter = RowGroupFilter::new(row_group, &columns);
    assert_eq!(
        filter.get_min_stat(&column_name!("ts"), &DataType::TIMESTAMP_NANOS),
        Some(Scalar::TimestampNanos(1_000_000_001))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts"), &DataType::TIMESTAMP_NANOS),
        Some(Scalar::TimestampNanos(1_000_000_999))
    );
    assert_eq!(
        filter.get_min_stat(&column_name!("ts_ntz"), &DataType::TIMESTAMP_NANOS_NTZ),
        Some(Scalar::TimestampNanosNtz(1_000_000_001))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("ts_ntz"), &DataType::TIMESTAMP_NANOS_NTZ),
        Some(Scalar::TimestampNanosNtz(1_000_000_999))
    );

    assert!(!RowGroupFilter::apply(
        row_group,
        &Predicate::gt(col!("ts"), lit(Scalar::TimestampNanos(1_000_000_999)))
    ));
    assert!(!RowGroupFilter::apply(
        row_group,
        &Predicate::lt(
            col!("ts_ntz"),
            lit(Scalar::TimestampNanosNtz(1_000_000_001))
        )
    ));
    assert!(RowGroupFilter::apply(
        row_group,
        &Predicate::gt(col!("ts"), lit(Scalar::TimestampNanos(1_000_000_500)))
    ));
}

// Intervals are unsupported for skipping under any footer encoding, so extraction returns None.
#[test]
fn test_interval_skipping_unsupported_for_any_footer_stats() {
    let interval_flba = FixedLenByteArray::from(ByteArray::from(vec![0u8; 12]));
    let variants = [
        Statistics::int32(Some(0), Some(1), None, Some(0), false),
        Statistics::int64(Some(0), Some(1), None, Some(0), false),
        Statistics::fixed_len_byte_array(
            Some(interval_flba.clone()),
            Some(interval_flba),
            None,
            Some(0),
            false,
        ),
    ];
    for stats in variants {
        let builder = Type::primitive_type_builder("x", stats.physical_type());
        let builder = if stats.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY {
            builder.with_length(12)
        } else {
            builder
        };
        let column = ColumnDescriptor::new(
            Arc::new(builder.build().unwrap()),
            0,
            0,
            ColumnPath::from("x"),
        );
        let column = ColumnChunkMetaData::builder(Arc::new(column))
            .set_statistics(stats)
            .build()
            .unwrap();
        for dt in [DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME] {
            // Call the extractor directly: the fixture has no interval column for get_min_stat
            assert_eq!(extract_min_scalar(&dt, &column), None);
            assert_eq!(extract_max_scalar(&dt, &column), None);
        }
    }
}

/// Wraps a leaf array in nested StructArrays matching the given column path.
///
/// For `col_path = &["a", "b"]` and an Int64 leaf array `[10, 20]`, produces the Arrow structure:
///   `a: Struct { b: Int64 }` with values `[{b: 10}, {b: 20}]`.
///
/// Returns the outermost `(field, array)` pair for embedding in a parent struct.
fn wrap_in_nested_struct(col_path: &[&str], values: ArrayRef) -> (Arc<Field>, ArrayRef) {
    assert!(!col_path.is_empty());
    let mut field = Arc::new(Field::new(
        *col_path.last().unwrap(),
        values.data_type().clone(),
        true,
    ));
    let mut array: ArrayRef = values;
    for &name in col_path[..col_path.len() - 1].iter().rev() {
        let struct_array = StructArray::from(vec![(field.clone(), array)]);
        field = Arc::new(Field::new(
            name,
            ArrowDataType::Struct(Fields::from(vec![field])),
            true,
        ));
        array = Arc::new(struct_array);
    }
    (field, array)
}

/// Builds a `(field, array)` pair for a single stat type (e.g. `minValues.<col_path>`).
fn build_stat_column(
    stat_name: &str,
    col_path: &[&str],
    values: Arc<Int64Array>,
) -> (Arc<Field>, Arc<dyn crate::arrow::array::Array>) {
    let (col_field, col_array) = wrap_in_nested_struct(col_path, values);
    let stat_struct = StructArray::from(vec![(col_field.clone(), col_array)]);
    let stat_field = Arc::new(Field::new(
        stat_name,
        ArrowDataType::Struct(Fields::from(vec![col_field])),
        true,
    ));
    (stat_field, Arc::new(stat_struct))
}

/// Writes a checkpoint-like parquet file with the given per-file statistics.
///
/// Schema: `add.stats_parsed.{minValues,maxValues,nullCount}.<col_path>` (INT64)
///         + optionally `add.partitionValues_parsed.part_col` (STRING)
///
/// `col_path` supports nested columns (e.g. `&["a", "b"]` produces `...minValues.a.b`).
/// Each array index represents one data file row. Use `None` to simulate missing statistics.
/// When `part_values` is `Some`, a `partitionValues_parsed.part_col` column is included.
fn write_checkpoint_parquet(
    min_values: &[Option<i64>],
    max_values: &[Option<i64>],
    null_counts: &[Option<i64>],
    col_path: &[&str],
    part_values: Option<&[Option<&str>]>,
) -> tempfile::NamedTempFile {
    let (min_f, min_a) = build_stat_column(
        MIN_VALUES,
        col_path,
        Arc::new(Int64Array::from(min_values.to_vec())),
    );
    let (max_f, max_a) = build_stat_column(
        MAX_VALUES,
        col_path,
        Arc::new(Int64Array::from(max_values.to_vec())),
    );
    let (nc_f, nc_a) = build_stat_column(
        NULL_COUNT,
        col_path,
        Arc::new(Int64Array::from(null_counts.to_vec())),
    );

    let stats_struct = StructArray::from(vec![
        (min_f.clone(), min_a),
        (max_f.clone(), max_a),
        (nc_f.clone(), nc_a),
    ]);
    let stats_parsed_field = Arc::new(Field::new(
        "stats_parsed",
        ArrowDataType::Struct(Fields::from(vec![min_f, max_f, nc_f])),
        true,
    ));

    let mut add_children: Vec<(Arc<Field>, Arc<dyn crate::arrow::array::Array>)> =
        vec![(stats_parsed_field, Arc::new(stats_struct))];

    if let Some(part_values) = part_values {
        let part_col_field = Arc::new(Field::new("part_col", ArrowDataType::Utf8, true));
        let pv_parsed_field = Arc::new(Field::new(
            "partitionValues_parsed",
            ArrowDataType::Struct(Fields::from(vec![part_col_field.clone()])),
            true,
        ));
        let part_col = Arc::new(StringArray::from(part_values.to_vec()));
        let pv_struct = StructArray::from(vec![(part_col_field.clone(), part_col as _)]);
        add_children.push((pv_parsed_field, Arc::new(pv_struct)));
    }

    let add_struct = StructArray::from(add_children.clone());
    let add_fields: Fields = add_children.iter().map(|(f, _)| f.clone()).collect();
    let add_field = Arc::new(Field::new("add", ArrowDataType::Struct(add_fields), true));
    let schema = Arc::new(ArrowSchema::new(vec![add_field]));

    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(add_struct)]).unwrap();

    let tmp = tempfile::NamedTempFile::new().unwrap();
    let file = tmp.as_file().try_clone().unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    tmp
}

fn checkpoint_row_group_metadata(
    tmp: &tempfile::NamedTempFile,
) -> crate::parquet::file::metadata::ParquetMetaData {
    let file = File::open(tmp.path()).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    reader.metadata().clone()
}

#[test]
fn checkpoint_filter_returns_stats_when_no_nulls_in_stat_columns() {
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(2), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(col("x") > 50i64));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    // All stat columns are non-null, so stats should be available.
    // min(minValues.x) across rows = 10, max(maxValues.x) = 200
    assert_eq!(
        filter.get_min_stat(&column_name!("x"), &DataType::LONG),
        Some(10i64.into())
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("x"), &DataType::LONG),
        Some(200i64.into())
    );
    // max(nullCount.x) = 2 (conservative: at least one file has nulls)
    assert_eq!(
        filter.get_nullcount_stat(&column_name!("x")),
        Some(2i64.into())
    );
    // Row count is None for checkpoint files (footer rowcount is not meaningful)
    assert_eq!(filter.get_rowcount_stat(), None);
}

#[test]
fn checkpoint_filter_returns_none_when_stat_column_has_nulls() {
    // Row 1 has null stats (file missing statistics)
    let tmp = write_checkpoint_parquet(
        &[Some(10), None, Some(20)],
        &[Some(100), None, Some(200)],
        &[Some(2), None, Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(col("x") > 50i64));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    // Stat columns have nulls (row 1), so footer aggregates are unreliable.
    assert_eq!(
        filter.get_min_stat(&column_name!("x"), &DataType::LONG),
        None
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("x"), &DataType::LONG),
        None
    );
    assert_eq!(filter.get_nullcount_stat(&column_name!("x")), None);
}

#[test]
fn checkpoint_filter_partition_columns_always_available() {
    // Row 1 has null stats, but partition values are always present.
    let tmp = write_checkpoint_parquet(
        &[Some(10), None],
        &[Some(100), None],
        &[Some(2), None],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let partition_columns: HashSet<String> = ["part_col".to_string()].into();
    let predicate = Predicate::from_expr(expr!(and(col("x") > 50i64, col("part_col") == "a")));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &partition_columns);

    // Partition column stats should always be available (not null-guarded).
    assert_eq!(
        filter.get_min_stat(&column_name!("part_col"), &DataType::STRING),
        Some("a".into())
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("part_col"), &DataType::STRING),
        Some("b".into())
    );

    // Data column stats should still be None (stat columns have nulls).
    assert_eq!(
        filter.get_min_stat(&column_name!("x"), &DataType::LONG),
        None
    );
}

#[test]
fn checkpoint_filter_apply_keeps_row_group_with_missing_stats() {
    // Row 1 has null stats -- row group must NOT be pruned even though
    // the non-null footer max is 100 < 500.
    let tmp = write_checkpoint_parquet(
        &[Some(10), None],
        &[Some(100), None],
        &[Some(0), None],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(col("x") > 500i64));
    // Without null guarding, footer max=100 < 500 would falsely prune this row group.
    assert!(CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}

#[test]
fn checkpoint_filter_apply_prunes_row_group_with_all_stats_present() {
    // All stats present, max=200 < 500, so row group can be pruned.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(col("x") > 500i64));
    assert!(!CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}

#[test]
fn checkpoint_filter_is_null_with_all_stats_present() {
    // All nullCount values present. max(nullCount.x) = 5 > 0, so IS NULL should keep.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(5), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    // IS NULL(x): at least one file has nullCount > 0, so keep the row group.
    let predicate = Predicate::from_expr(expr!(is_null(col("x"))));
    assert!(CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}

#[test]
fn checkpoint_filter_is_null_all_zero_nullcounts() {
    // All nullCount values are 0, so max(nullCount) = 0. The data skipping evaluator checks
    // nullcount != 0 for IS NULL. Since nullcount == 0, no files have nulls and IS NULL prunes.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(is_null(col("x"))));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    // All nullCount entries are present (no nulls in the stat column), so the null guard
    // passes. max(nullCount.x) = 0, meaning no files have nulls for x.
    // The data skipping evaluator checks nullcount != 0 for IS NULL. Since nullcount == 0,
    // it means no files have nulls, so IS NULL can prune.
    let result = filter.eval_sql_where(&predicate);
    // eval_sql_where returns Some(false) -> can skip. Semantics: no file has null values for x.
    assert_eq!(result, Some(false));
}

#[test]
fn checkpoint_filter_is_not_null_never_prunes() {
    // IS NOT NULL can never prune checkpoint row groups because get_rowcount_stat() returns None.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(5), Some(3)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = Predicate::from_expr(expr!(is_not_null(col("x"))));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    // IS NOT NULL checks nullcount != rowcount. Since rowcount is None, the evaluator
    // short-circuits and returns None (can't decide), which always keeps the row group.
    let result = filter.eval_sql_where(&predicate);
    assert_eq!(result, None);
}

#[test]
fn checkpoint_filter_timestamp_max_widened() {
    // Timestamp max stats are widened by 999us to account for millisecond truncation
    // in JSON-serialized stats (which stats_parsed inherits).
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let predicate = column_pred!("x");
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    // max(maxValues.x) = 200, widened to 200 + 999 = 1199
    assert_eq!(
        filter.get_max_stat(&column_name!("x"), &DataType::TIMESTAMP),
        Some(Scalar::Timestamp(1199))
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("x"), &DataType::TIMESTAMP_NTZ),
        Some(Scalar::TimestampNtz(1199))
    );

    // Non-timestamp types are not widened.
    assert_eq!(
        filter.get_max_stat(&column_name!("x"), &DataType::LONG),
        Some(200i64.into())
    );
}

#[test]
fn checkpoint_filter_unknown_column_returns_none() {
    let tmp = write_checkpoint_parquet(
        &[Some(10)],
        &[Some(100)],
        &[Some(0)],
        &["x"],
        Some(&[Some("a")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    // Predicate references column "y" which doesn't exist in the checkpoint.
    let predicate = Predicate::from_expr(expr!(col("y") > 50i64));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    assert_eq!(
        filter.get_min_stat(&column_name!("y"), &DataType::LONG),
        None
    );
    assert_eq!(
        filter.get_max_stat(&column_name!("y"), &DataType::LONG),
        None
    );
    assert_eq!(filter.get_nullcount_stat(&column_name!("y")), None);
}

#[test]
fn checkpoint_filter_mixed_partition_and_data_predicate() {
    // Row 1 has null data stats but valid partition values.
    // Predicate: part_col = "a" AND x > 500
    // The partition predicate should still work, but the data predicate can't prune.
    let tmp = write_checkpoint_parquet(
        &[Some(10), None],
        &[Some(100), None],
        &[Some(0), None],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let partition_columns: HashSet<String> = ["part_col".to_string()].into();

    // x > 500: data stats have nulls, can't prune. Overall AND can't prune.
    let predicate = Predicate::from_expr(expr!(and(col("part_col") == "a", col("x") > 500i64)));
    assert!(CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &partition_columns
    ));

    // part_col = "c": partition stats show min="a", max="b", so "c" is out of range.
    // But x stats are unreliable. AND("c" not in [a,b], x unknown) -- the partition arm
    // is false, so the AND is false -> can prune!
    let predicate = Predicate::from_expr(expr!(and(col("part_col") == "c", col("x") > 5i64)));
    assert!(!CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &partition_columns,
    ));
}

/// An opaque "less than" predicate op that supports data skipping. Used to verify that
/// `CheckpointRowGroupFilter` correctly delegates opaque predicates through the
/// `ParquetStatsProvider` trait, where null guarding is applied by the provider.
#[derive(Debug, PartialEq)]
struct OpaqueLessThanOp;

impl OpaquePredicateOp for OpaqueLessThanOp {
    fn name(&self) -> &str {
        "less_than"
    }

    fn eval_pred_scalar(
        &self,
        _eval_expr: &ScalarExpressionEvaluator<'_>,
        _evaluator: &DirectPredicateEvaluator<'_>,
        _exprs: &[Expression],
        _inverted: bool,
    ) -> KernelResult<Option<bool>> {
        unimplemented!("not needed for data skipping tests")
    }

    fn eval_as_data_skipping_predicate(
        &self,
        evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> Option<bool> {
        let (col, val, ord) = match exprs {
            [Expression::Column(col), Expression::Literal(val)] => (col, val, Ordering::Less),
            [Expression::Literal(val), Expression::Column(col)] => (col, val, Ordering::Greater),
            _ => return None,
        };
        evaluator.partial_cmp_min_stat(col, val, ord, inverted)
    }

    fn as_data_skipping_predicate(
        &self,
        _evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        _exprs: &[Expression],
        _inverted: bool,
    ) -> Option<Predicate> {
        unimplemented!("not needed for data skipping tests")
    }
}

#[test]
fn checkpoint_filter_opaque_predicate_with_null_guarded_stats() {
    // All stats present: opaque predicate should participate in skipping.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    // OpaqueLessThanOp(x, 5) -> "x < 5". Data skipping checks min(x) < 5.
    // min(x) = 10, so 10 < 5 is false -> can skip the row group.
    let predicate = Predicate::opaque(OpaqueLessThanOp, vec![col!("x"), lit(5i64)]);
    assert!(!CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));

    // OpaqueLessThanOp(x, 50) -> "x < 50". min(x) = 10, so 10 < 50 is true -> keep.
    let predicate = Predicate::opaque(OpaqueLessThanOp, vec![col!("x"), lit(50i64)]);
    assert!(CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}

#[test]
fn checkpoint_filter_opaque_predicate_with_missing_stats() {
    // Row 1 has null stats: opaque predicate must not cause false pruning.
    let tmp = write_checkpoint_parquet(
        &[Some(10), None],
        &[Some(100), None],
        &[Some(0), None],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    // OpaqueLessThanOp(x, 5) -> "x < 5". The stat column has nulls, so the null-guarded
    // provider returns None for min(x). The opaque op gets None and returns None,
    // which means the row group cannot be pruned. This is the safe behavior.
    let predicate = Predicate::opaque(OpaqueLessThanOp, vec![col!("x"), lit(5i64)]);
    assert!(CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}

#[test]
fn checkpoint_filter_partition_is_null_prunes_when_all_values_present() {
    // All partition values non-null -> exact zero null count, so IS NULL matches nothing and
    // prunes.
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["x"],
        Some(&[Some("a"), Some("b")]),
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let partition_columns: HashSet<String> = ["part_col".to_string()].into();
    let predicate = Predicate::from_expr(expr!(is_null(col("part_col"))));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &partition_columns);

    assert_eq!(
        filter.get_nullcount_stat(&column_name!("part_col")),
        Some(0i64.into())
    );
    assert_eq!(filter.eval_sql_where(&predicate), Some(false));
}

#[test]
fn checkpoint_filter_multi_row_group_skipping() {
    // Build schema: add.stats_parsed.{minValues,maxValues,nullCount}.x (INT64)
    let col_field = Arc::new(Field::new("x", ArrowDataType::Int64, true));
    let min_field = Arc::new(Field::new(
        MIN_VALUES,
        ArrowDataType::Struct(Fields::from(vec![col_field.clone()])),
        true,
    ));
    let max_field = Arc::new(Field::new(
        MAX_VALUES,
        ArrowDataType::Struct(Fields::from(vec![col_field.clone()])),
        true,
    ));
    let nc_field = Arc::new(Field::new(
        NULL_COUNT,
        ArrowDataType::Struct(Fields::from(vec![col_field.clone()])),
        true,
    ));
    let stats_field = Arc::new(Field::new(
        "stats_parsed",
        ArrowDataType::Struct(Fields::from(vec![
            min_field.clone(),
            max_field.clone(),
            nc_field.clone(),
        ])),
        true,
    ));
    let add_field = Arc::new(Field::new(
        "add",
        ArrowDataType::Struct(Fields::from(vec![stats_field.clone()])),
        true,
    ));
    let schema = Arc::new(ArrowSchema::new(vec![add_field]));

    let make_batch = |mins: &[i64], maxs: &[i64], ncs: &[i64]| {
        let min_arr = Arc::new(Int64Array::from(mins.to_vec()));
        let max_arr = Arc::new(Int64Array::from(maxs.to_vec()));
        let nc_arr = Arc::new(Int64Array::from(ncs.to_vec()));
        let min_s = StructArray::from(vec![(col_field.clone(), min_arr as _)]);
        let max_s = StructArray::from(vec![(col_field.clone(), max_arr as _)]);
        let nc_s = StructArray::from(vec![(col_field.clone(), nc_arr as _)]);
        let stats_s = StructArray::from(vec![
            (min_field.clone(), Arc::new(min_s) as _),
            (max_field.clone(), Arc::new(max_s) as _),
            (nc_field.clone(), Arc::new(nc_s) as _),
        ]);
        let add_s = StructArray::from(vec![(stats_field.clone(), Arc::new(stats_s) as _)]);
        RecordBatch::try_new(schema.clone(), vec![Arc::new(add_s)]).unwrap()
    };

    // RG0: x in [10, 100] -> pruned by "x > 500"
    // RG1: x in [400, 600] -> kept by "x > 500"
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let file = tmp.as_file().try_clone().unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
    writer
        .write(&make_batch(&[10, 20], &[50, 100], &[0, 0]))
        .unwrap();
    writer
        .write(&make_batch(&[400, 450], &[500, 600], &[0, 0]))
        .unwrap();
    writer.close().unwrap();

    let file = File::open(tmp.path()).unwrap();
    let builder = parquet_reader(file);
    assert_eq!(builder.metadata().num_row_groups(), 2);

    let predicate = Predicate::from_expr(expr!(col("x") > 500i64));
    let builder = builder.with_checkpoint_row_group_filter(&predicate, &NO_PARTITIONS, None);

    // Only RG1 (x in [400, 600]) survives: max(x) = 600 > 500.
    let reader = builder.build().unwrap();
    let batches: Vec<_> = reader.into_iter().collect::<KernelResult<_, _>>().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 2);
}

#[test]
fn checkpoint_filter_nested_struct_column_stats() {
    // Per-file statistics mirror the data schema structure (Delta protocol spec, "Per-file
    // Statistics" section). For a nested column `a.b`, stats are stored as:
    //   add.stats_parsed.{minValues,maxValues,nullCount}.a.b (INT64)
    let tmp = write_checkpoint_parquet(
        &[Some(10), Some(20)],
        &[Some(100), Some(200)],
        &[Some(0), Some(0)],
        &["a", "b"],
        None,
    );
    let metadata = checkpoint_row_group_metadata(&tmp);
    let row_group = metadata.row_group(0);

    let column = column_name!("a.b");
    let predicate = Predicate::from_expr(expr!(col("a.b") > 500i64));
    let filter = CheckpointRowGroupFilter::new(row_group, &predicate, &NO_PARTITIONS);

    assert_eq!(
        filter.get_min_stat(&column, &DataType::LONG),
        Some(10i64.into())
    );
    assert_eq!(
        filter.get_max_stat(&column, &DataType::LONG),
        Some(200i64.into())
    );
    // max(x) = 200 < 500 -> can prune.
    assert!(!CheckpointRowGroupFilter::apply(
        row_group,
        &predicate,
        &NO_PARTITIONS
    ));
}
