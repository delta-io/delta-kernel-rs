//! This module contains logic to compute the expected schema for file statistics

mod column_filter;

use std::borrow::Cow;

use column_filter::StatsColumnFilter;
pub(crate) use column_filter::StatsConfig;

use crate::KernelResult;
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS, TIGHT_BOUNDS};
use crate::schema::{
    ArrayType, ColumnName, DataType, MapType, PrimitiveType, Schema, StructField, StructType,
    file_sub_field_has_min_max,
};
use crate::transforms::{SchemaTransform, transform_output_type};

/// Generates the expected schema for file statistics.
///
/// The base stats schema is dependent on the current table configuration and derived via:
/// - only fields present in data files are included (use physical names, no partition columns)
/// - if the table property `delta.dataSkippingStatsColumns` is set, include only those columns.
///   Column names may refer to struct or `file` fields in which case all child fields are included.
/// - otherwise the first `dataSkippingNumIndexedCols` (default 32) leaf fields are included. Each
///   sub-field of a `file` column is a leaf.
/// - all fields are made nullable.
///
/// The `nullCount` struct field is a nested structure mirroring the table's column hierarchy.
/// It tracks the count of null values for each column. All leaf fields from the base schema
/// are converted to LONG type (since null counts are always integers).
///
/// A `file` column appears as a plain struct of its sub-fields. All six are in `nullCount`, and
/// all but `checksum` and `inline` are in `minValues`/`maxValues`.
///
/// Note: Array and Map types are included in `nullCount` (null counts are meaningful for these
/// types) but excluded from `minValues`/`maxValues` (not eligible for data skipping). Variant is
/// treated the same by default; [`StatsConfig::variant_min_max`] opts it into `minValues`/
/// `maxValues`.
#[cfg_attr(
    feature = "geo-type-in-dev",
    doc = "[`StatsConfig::geometry_min_max`] requests Geometry bounds."
)]
#[cfg_attr(
    not(feature = "geo-type-in-dev"),
    doc = "The Geometry bounds option requires `geo-type-in-dev`."
)]
/// All of them count as leaf columns against the indexed column limit. The `nullCount` schema also
/// includes primitive types that aren't eligible for min/max (e.g., Boolean, Binary) since null
/// counts are still meaningful for those types.
///
/// The `minValues`/`maxValues` struct fields are also nested structures mirroring the table's
/// column hierarchy. Scalar fields are filtered via [`is_skipping_eligible_datatype`] (excluding
/// e.g. Boolean and Binary). Variant and Geometry are governed by their separate options above;
/// including their statistics does not make them eligible for scalar min/max pruning.
///
/// ## Stats value rules
///
/// Statistics returned to kernel must follow these rules:
///
/// - `numRecords`: the total number of rows in the file.
/// - `nullCount`: the number of null values in the column. Always present for included columns.
/// - Scalar `minValues`/`maxValues`: the smallest/largest non-null value in the column. When a
///   column contains only null values, there are no non-null values to aggregate, so the column has
///   no entry in `minValues`/`maxValues`. The `nullCount` entry is still present and equals
///   `numRecords`.
/// - FLOAT and DOUBLE bounds use Delta ordering: all NaNs compare equal and above every non-NaN
///   value, regardless of sign or payload. Apply this ordering before reducing values;
///   serialization canonicalizes every NaN to the JSON string `"NaN"`.
/// - Geometry `minValues`/`maxValues`: the lower-left `(min_x, min_y)` and upper-right `(max_x,
///   max_y)` corner points, respectively, of the column's axis-aligned 2D bounding rectangle for
///   the file, expressed in the column's CRS. These coordinate bounds do not define scalar ordering
///   for Geometry values.
/// - String min/max values must be truncated to a prefix no longer than 32 characters. For min
///   values, simple prefix truncation is valid (the truncated value is always <= the original). For
///   max values, a tie-breaker character must be appended after truncation to ensure the result is
///   greater than or equal to all actual values: ASCII DEL (0x7F) when the truncated character is
///   ASCII, or U+10FFFF otherwise. If a valid truncation point cannot be found within 64
///   characters, the max value is omitted (returning `None`).
/// - Binary min/max values are not collected (Binary is not eligible for data skipping).
/// - Boolean values are not eligible for min/max statistics but do have `nullCount`.
///
/// The `tightBounds` field is a boolean indicating whether the min/max statistics are "tight"
/// (accurate) or "wide" (potentially outdated). When `tightBounds` is `true`, the statistics
/// accurately reflect the data in the file. When `false`, the file may have deletion vectors
/// and the statistics haven't been recomputed to exclude deleted rows.
///
/// See the Delta protocol for more details on statistics:
/// <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics>
///
/// The overall schema is then:
/// ```ignored
/// {
///    numRecords: long,
///    nullCount: <derived null count schema>,
///    minValues: <derived min/max schema>,
///    maxValues: <derived min/max schema>,
///    tightBounds: boolean,
/// }
/// ```
///
/// For a table with physical schema:
///
/// ```ignore
/// {
///    id: long,
///    user: {
///      name: string,
///      age: integer,
///    },
/// }
/// ```
///
/// the expected stats schema would be:
/// ```ignore
/// {
///   numRecords: long,
///   nullCount: {
///     id: long,
///     user: {
///       name: long,
///       age: long,
///     },
///   },
///   minValues: {
///     id: long,
///     user: {
///       name: string,
///       age: integer,
///     },
///   },
///   maxValues: {
///     id: long,
///     user: {
///       name: string,
///       age: integer,
///     },
///   },
///   tightBounds: boolean,
/// }
/// ```
/// Generates the expected schema for file statistics.
///
/// All inputs (schema, config, and column names) must use the same column naming
/// mode -- either all physical or all logical. The output uses the same naming mode.
///
/// # Parameters
///
/// - `data_schema`: The table's data schema (partition columns excluded).
/// - `config`: Stats configuration controlling which columns are included.
/// - `required_columns`: Columns that must always be included in statistics (write path). Per the
///   Delta protocol, clustering columns must have statistics regardless of table property settings.
/// - `requested_columns`: Filter output to only these columns (read path). If specified, only
///   columns that also pass the `config` filtering will be included.
#[allow(unused)]
pub(crate) fn expected_stats_schema(
    data_schema: &Schema,
    config: &StatsConfig<'_>,
    required_columns: Option<&[ColumnName]>,
    requested_columns: Option<&[ColumnName]>,
) -> KernelResult<Schema> {
    let mut fields = Vec::with_capacity(5);
    fields.push(StructField::nullable(NUM_RECORDS, DataType::LONG));

    // generate the base stats schema:
    // - make all fields nullable
    // - include fields according to table properties (num_indexed_cols, stats_columns, ...)
    // - always include required columns (e.g. clustering columns, per Delta protocol)
    // - optionally filter output to only requested columns
    let mut base_transform = BaseStatsTransform::new(config, required_columns, requested_columns);
    if let Some(base_schema) = base_transform.transform_struct(data_schema) {
        let base_schema = base_schema.into_owned();

        // convert all leaf fields to data type LONG for null count
        let mut null_count_transform = NullCountStatsTransform;
        let null_count_schema = null_count_transform.transform_struct(&base_schema);
        fields.push(StructField::nullable(
            NULL_COUNT,
            null_count_schema.into_owned(),
        ));

        // include only min/max skipping eligible fields (data types)
        let mut min_max_transform = MinMaxStatsTransform {
            variant_min_max: config.variant_min_max,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: config.geometry_min_max,
        };
        if let Some(min_max_schema) = min_max_transform.transform_struct(&base_schema) {
            let min_max_schema = min_max_schema.into_owned();
            fields.push(StructField::nullable(MIN_VALUES, min_max_schema.clone()));
            fields.push(StructField::nullable(MAX_VALUES, min_max_schema));
        }
    }

    // tightBounds indicates whether min/max statistics are accurate (true) or potentially
    // outdated due to deletion vectors (false)
    fields.push(StructField::nullable(TIGHT_BOUNDS, DataType::BOOLEAN));

    StructType::try_new(fields)
}

/// Selects nullable physical STRING fields outside arrays, maps, and file columns.
/// `indexed_columns`, when supplied, filters the projection without changing column counting.
pub(crate) fn collation_bounds_schema(
    schema: &StructType,
    indexed_columns: Option<&[ColumnName]>,
) -> Option<StructType> {
    let strings = StringBoundsTransform.transform_struct(schema)?.into_owned();
    let Some(indexed_columns) = indexed_columns else {
        return Some(strings);
    };
    let config = StatsConfig {
        data_skipping_stats_columns: Some(indexed_columns),
        ..Default::default()
    };
    BaseStatsTransform::new(&config, None, None)
        .transform_struct(&strings)
        .map(Cow::into_owned)
}

/// Returns the column names that should have statistics collected.
///
/// This extracts just the column names without building the full stats schema,
/// making it more efficient when only the column list is needed.
///
/// Per the Delta protocol, required columns (e.g. clustering columns) are always included in
/// statistics, regardless of the `delta.dataSkippingStatsColumns` or
/// `delta.dataSkippingNumIndexedCols` settings.
#[allow(unused)]
pub(crate) fn stats_column_names(
    data_schema: &Schema,
    config: &StatsConfig<'_>,
    required_columns: Option<&[ColumnName]>,
) -> Vec<ColumnName> {
    let mut filter = StatsColumnFilter::new(config, required_columns, None);
    let mut columns = Vec::new();
    filter.collect_columns(data_schema, &mut columns);
    columns
}

/// Strips field metadata from every field in a schema, at all levels of nesting (nested
/// sub-fields are stripped too, not just top-level fields). Field types, names, and nullability
/// are preserved; only the metadata map is cleared.
///
/// Used wherever a derived schema should carry no field metadata. For example, stats schemas must
/// strip it to avoid possible schema mismatches when reading `stats_parsed` from older data, since
/// that metadata (which describes the logical table column, not the stats values) could have
/// changed.
pub(crate) struct StripFieldMetadataTransform;
impl<'a> SchemaTransform<'a> for StripFieldMetadataTransform {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        match self.transform(&field.data_type) {
            Cow::Borrowed(_) if field.metadata.is_empty() => Cow::Borrowed(field),
            data_type => Cow::Owned(StructField {
                name: field.name.clone(),
                data_type: data_type.into_owned(),
                nullable: field.is_nullable(),
                metadata: Default::default(),
            }),
        }
    }
}

/// Make all fields of a schema nullable.
/// Used for stats schemas where stats may not be available for all columns.
pub(crate) fn schema_with_all_fields_nullable(schema: &Schema) -> Schema {
    NullableStatsTransform.transform_struct(schema).into_owned()
}

/// Transforms a schema to make all fields nullable.
/// Used for stats schemas where stats may not be available for all columns.
pub(crate) struct NullableStatsTransform;
impl<'a> SchemaTransform<'a> for NullableStatsTransform {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        let data_type = self.transform(&field.data_type);
        make_nullable_field(field, data_type)
    }
}

// helper used by both NullableStatsTransform and BaseStatsTransform
fn make_nullable_field<'a>(
    field: &'a StructField,
    data_type: Cow<'a, DataType>,
) -> Cow<'a, StructField> {
    match data_type {
        Cow::Borrowed(_) if field.is_nullable() => Cow::Borrowed(field),
        data_type => Cow::Owned(StructField {
            name: field.name.clone(),
            data_type: data_type.into_owned(),
            nullable: true,
            metadata: field.metadata.clone(),
        }),
    }
}

/// Converts a stats schema into a nullCount schema where all leaf fields become LONG.
///
/// The nullCount struct field tracks the number of null values for each column.
/// All leaf fields (primitives, arrays, maps, variants) are converted to LONG type
/// since null counts are always integers, while struct fields are recursed into
/// to preserve the nested structure. A `file` column becomes a plain struct of its sub-fields.
/// Field metadata (including column mapping info) is preserved for all fields.
pub(crate) struct NullCountStatsTransform;
impl<'a> SchemaTransform<'a> for NullCountStatsTransform {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        // Recurse into struct and `file` fields; convert all other types (leaf fields) to LONG
        match &field.data_type {
            DataType::Struct(_) => self.recurse_into_struct_field(field),
            // A `file` column's null counts form a struct with one LONG field per sub-field.
            DataType::File(file_fields) => make_nullable_field(
                field,
                Cow::Owned(self.transform_struct(file_fields).into_owned().into()),
            ),
            _ => Cow::Owned(StructField {
                name: field.name.clone(),
                data_type: DataType::LONG,
                nullable: true,
                metadata: field.metadata.clone(),
            }),
        }
    }
}

/// Transforms a table schema into a base stats schema.
///
/// Base stats schema in this case refers the subsets of fields in the table schema
/// that may be considered for stats collection. Depending on the type of stats -
/// min/max/nullcount/... - additional transformations may be applied.
///
/// All fields in the output are nullable. Clustering columns are always included per
/// the Delta protocol.
#[allow(unused)]
struct BaseStatsTransform<'col> {
    filter: StatsColumnFilter<'col>,
}

impl<'col> BaseStatsTransform<'col> {
    #[allow(unused)]
    fn new(
        config: &StatsConfig<'col>,
        required_columns: Option<&'col [ColumnName]>,
        requested_columns: Option<&'col [ColumnName]>,
    ) -> Self {
        Self {
            filter: StatsColumnFilter::new(config, required_columns, requested_columns),
        }
    }

    /// Checks whether a leaf column (primitive, array, map, or variant) should be included in the
    /// stats schema and records it against the column limit if so. The column limit is based on
    /// schema order, so we count all leaf columns that pass the table filter, but only generate
    /// stats for requested columns.
    fn include_leaf(&mut self) -> bool {
        if !self.filter.should_include_for_table() {
            return false;
        }
        self.filter.record_included();
        self.filter.should_include_for_requested()
    }
}

impl<'a> SchemaTransform<'a> for BaseStatsTransform<'_> {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    // Always traverse struct and `file` fields. All other leaf types count against the column
    // limit, including each `file` sub-field.
    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        self.filter.enter_field(field.name());
        let data_type = self.transform(&field.data_type);
        self.filter.exit_field();
        Some(make_nullable_field(field, data_type?))
    }

    fn transform_primitive(&mut self, ptype: &'a PrimitiveType) -> Option<Cow<'a, PrimitiveType>> {
        self.include_leaf().then_some(Cow::Borrowed(ptype))
    }

    fn transform_array(&mut self, atype: &'a ArrayType) -> Option<Cow<'a, ArrayType>> {
        self.include_leaf().then_some(Cow::Borrowed(atype))
    }

    fn transform_map(&mut self, mtype: &'a MapType) -> Option<Cow<'a, MapType>> {
        self.include_leaf().then_some(Cow::Borrowed(mtype))
    }

    fn transform_variant(&mut self, vtype: &'a StructType) -> Option<Cow<'a, StructType>> {
        self.include_leaf().then_some(Cow::Borrowed(vtype))
    }
}

// removes all fields with non eligible data types
//
// should only be applied to schema processed via `BaseStatsTransform`.
struct MinMaxStatsTransform {
    variant_min_max: bool,
    #[cfg(feature = "geo-type-in-dev")]
    geometry_min_max: bool,
}

impl<'a> SchemaTransform<'a> for MinMaxStatsTransform {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    /// A `file` column's bounds are a plain struct of the sub-fields that have min/max statistics.
    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        let DataType::File(file_fields) = &field.data_type else {
            return self.recurse_into_struct_field(field);
        };
        let sub_fields: Vec<_> = file_fields
            .fields()
            .filter(|f| file_sub_field_has_min_max(f.name()))
            .filter_map(|f| self.transform_struct_field(f))
            .map(Cow::into_owned)
            .collect();
        (!sub_fields.is_empty()).then(|| {
            let data_type = StructType::new_unchecked(sub_fields).into();
            make_nullable_field(field, Cow::Owned(data_type))
        })
    }

    // Array and Map fields pass through BaseStatsTransform (for nullCount) but must be excluded
    // from min/max stats.
    fn transform_array(&mut self, _: &'a ArrayType) -> Option<Cow<'a, ArrayType>> {
        None
    }
    fn transform_map(&mut self, _: &'a MapType) -> Option<Cow<'a, MapType>> {
        None
    }

    /// Not recursed into: the `metadata` and `value` binaries are the statistic's own encoding, not
    /// columns that carry statistics of their own.
    fn transform_variant(&mut self, stype: &'a StructType) -> Option<Cow<'a, StructType>> {
        self.variant_min_max.then_some(Cow::Borrowed(stype))
    }

    fn transform_primitive(&mut self, ptype: &'a PrimitiveType) -> Option<Cow<'a, PrimitiveType>> {
        #[cfg(feature = "geo-type-in-dev")]
        if matches!(ptype, PrimitiveType::Geometry(_)) {
            return self.geometry_min_max.then_some(Cow::Borrowed(ptype));
        }
        is_skipping_eligible_datatype(ptype).then_some(Cow::Borrowed(ptype))
    }
}

/// Checks if a data type is eligible for min/max file skipping.
///
/// This is also used to validate clustering column types, since clustering requires
/// per-file statistics on clustering columns.
///
/// Note: Boolean, Binary, and Interval are intentionally excluded as min/max statistics provide
/// minimal skipping benefit or do not have stable protocol-level ordering semantics.
///
/// Void is also excluded: void columns are never materialized to Parquet, so min/max are not
/// meaningful. When `nullCount` stats are present for a void column, `eval_pred_is_null` can
/// use them for `IS NULL` / `IS NOT NULL` file skipping.
///
/// See: <https://github.com/delta-io/delta/blob/143ab3337121248d2ca6a7d5bc31deae7c8fe4be/kernel/kernel-api/src/main/java/io/delta/kernel/internal/skipping/StatsSchemaHelper.java#L61>
pub(crate) fn is_skipping_eligible_datatype(data_type: &PrimitiveType) -> bool {
    matches!(
        data_type,
        &PrimitiveType::Byte
            | &PrimitiveType::Short
            | &PrimitiveType::Integer
            | &PrimitiveType::Long
            | &PrimitiveType::Float
            | &PrimitiveType::Double
            | &PrimitiveType::Date
            | &PrimitiveType::Timestamp
            | &PrimitiveType::TimestampNtz
            | &PrimitiveType::String
            | PrimitiveType::Decimal(_)
    )
}

struct StringBoundsTransform;

impl<'a> SchemaTransform<'a> for StringBoundsTransform {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        let data_type = match field.data_type() {
            DataType::Struct(child) => DataType::from(self.transform_struct(child)?.into_owned()),
            data_type if data_type == &DataType::STRING => DataType::STRING,
            _ => return None,
        };
        Some(Cow::Owned(StructField::nullable(field.name(), data_type)))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "geo-type-in-dev")]
    use rstest::rstest;

    use super::*;
    use crate::expressions::column_name;
    use crate::schema::schema;
    #[cfg(feature = "geo-type-in-dev")]
    use crate::schema::{EdgeInterpolationAlgorithm, GeographyType, GeometryType};
    use crate::table_properties::TableProperties;

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    #[case(PrimitiveType::Geometry(Box::new(GeometryType::try_new("EPSG:4326").unwrap())))]
    #[case(PrimitiveType::Geography(Box::new(
        GeographyType::try_new("EPSG:4326", EdgeInterpolationAlgorithm::Spherical).unwrap()
    )))]
    fn test_geo_types_are_not_skipping_eligible(#[case] ptype: PrimitiveType) {
        assert!(!is_skipping_eligible_datatype(&ptype));
    }

    fn stats_config_from_table_properties(properties: &TableProperties) -> StatsConfig<'_> {
        StatsConfig {
            data_skipping_stats_columns: properties.data_skipping_stats_columns.as_deref(),
            data_skipping_num_indexed_cols: properties.data_skipping_num_indexed_cols,
            ..Default::default()
        }
    }

    /// Builds an expected stats schema from the given null count and min/max nested schemas.
    fn expected_stats(null_count: StructType, min_max: StructType) -> StructType {
        schema! {
            nullable NUM_RECORDS: LONG,
            nullable NULL_COUNT: (null_count),
            nullable MIN_VALUES: (min_max.clone()),
            nullable MAX_VALUES: (min_max),
            nullable TIGHT_BOUNDS: BOOLEAN,
        }
    }

    #[test]
    fn test_stats_schema_simple() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! { nullable "id": LONG };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();
        let expected = expected_stats(file_schema.clone(), file_schema);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_nested() {
        let properties: TableProperties = [("key", "value")].into();

        let file_schema = schema! {
            not_null "id": LONG,
            not_null "user": {
                not_null "name": STRING,
                nullable "age": INTEGER,
            },
        };
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // Expected result: The stats schema should maintain the nested structure
        // but make all fields nullable
        let expected_min_max = NullableStatsTransform
            .transform_struct(&file_schema)
            .into_owned();
        let null_count = NullCountStatsTransform
            .transform_struct(&expected_min_max)
            .into_owned();

        let expected = expected_stats(null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_with_non_eligible_field() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a nested logical schema with:
        // - top-level field "id" (LONG) - eligible for data skipping
        // - nested struct "metadata" containing:
        //   - "name" (STRING) - eligible for data skipping
        //   - "tags" (ARRAY) - NOT eligible for data skipping
        //   - "score" (DOUBLE) - eligible for data skipping

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "metadata": {
                nullable "name": STRING,
                nullable "tags": [ not_null STRING ],
                nullable "score": DOUBLE,
            },
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // nullCount includes array fields (tags) as leaf columns
        let expected_null = schema! {
            nullable "id": LONG,
            nullable "metadata": {
                nullable "name": LONG,
                nullable "tags": LONG,
                nullable "score": LONG,
            },
        };

        let expected_fields = schema! {
            nullable "id": LONG,
            nullable "metadata": {
                nullable "name": STRING,
                nullable "score": DOUBLE,
            },
        };

        let expected = expected_stats(expected_null, expected_fields);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_col_names() {
        let properties: TableProperties = [(
            "delta.dataSkippingStatsColumns".to_string(),
            "`user.info`.name".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user.info": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        let expected_fields = schema! {
            nullable "user.info": {
                nullable "name": STRING,
            },
        };
        let null_count = NullCountStatsTransform
            .transform_struct(&expected_fields)
            .into_owned();

        let expected = expected_stats(null_count, expected_fields);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_stats_columns_with_complex_types() {
        // When dataSkippingStatsColumns explicitly names a complex type column, only that
        // column (plus any other named columns) should appear in the stats schema.
        let properties: TableProperties = [(
            "delta.dataSkippingStatsColumns".to_string(),
            "id,tags".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "tags": [ not_null STRING ],
            nullable "metadata": { STRING => nullable STRING },
            nullable "name": STRING,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // nullCount: only id and tags (explicitly requested)
        let expected_null_count = schema! {
            nullable "id": LONG,
            nullable "tags": LONG,
        };

        // minValues/maxValues: only id (tags excluded by MinMaxStatsTransform)
        let expected_min_max = schema! { nullable "id": LONG };

        let expected = expected_stats(expected_null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_n_cols() {
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "1".to_string(),
        )]
        .into();

        let logical_schema = schema! {
            nullable "name": STRING,
            nullable "age": INTEGER,
        };

        let stats_schema = expected_stats_schema(
            &logical_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        let expected_fields = schema! { nullable "name": STRING };
        let null_count = NullCountStatsTransform
            .transform_struct(&expected_fields)
            .into_owned();

        let expected = expected_stats(null_count, expected_fields);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_different_fields_in_null_vs_minmax() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a schema with fields that have different eligibility for min/max vs null count
        // - "id" (LONG) - eligible for both null count and min/max
        // - "is_active" (BOOLEAN) - eligible for null count but NOT for min/max
        // - "metadata" (BINARY) - eligible for null count but NOT for min/max
        // - "duration" (INTERVAL_DAY_TIME) - eligible for null count but NOT for min/max
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "is_active": BOOLEAN,
            nullable "metadata": BINARY,
            nullable "duration": INTERVAL_DAY_TIME,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // Expected nullCount schema: all fields converted to LONG
        let expected_null_count = schema! {
            nullable "id": LONG,
            nullable "is_active": LONG,
            nullable "metadata": LONG,
            nullable "duration": LONG,
        };

        // Expected minValues/maxValues schema: only eligible fields
        let expected_min_max = schema! { nullable "id": LONG };

        let expected = expected_stats(expected_null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_nested_different_fields_in_null_vs_minmax() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a nested schema where some nested fields are eligible for min/max and others
        // aren't
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "is_admin": BOOLEAN,
                nullable "age": INTEGER,
                nullable "profile_pic": BINARY,
            },
            nullable "is_deleted": BOOLEAN,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // Expected nullCount schema: all fields converted to LONG, maintaining structure
        let expected_null_count = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": LONG,
                nullable "is_admin": LONG,
                nullable "age": LONG,
                nullable "profile_pic": LONG,
            },
            nullable "is_deleted": LONG,
        };

        // Expected minValues/maxValues schema: only eligible fields
        let expected_min_max = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
        };

        let expected = expected_stats(expected_null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_only_non_eligible_fields() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a schema with only fields that are NOT eligible for min/max skipping
        let file_schema = schema! {
            nullable "is_active": BOOLEAN,
            nullable "metadata": BINARY,
            nullable "duration": INTERVAL_DAY_TIME,
            nullable "tags": [ not_null STRING ],
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // nullCount includes all selected non-struct fields
        let expected_null_count = schema! {
            nullable "is_active": LONG,
            nullable "metadata": LONG,
            nullable "duration": LONG,
            nullable "tags": LONG,
        };

        // minValues/maxValues: no fields are eligible
        let expected = schema! {
            nullable NUM_RECORDS: LONG,
            nullable NULL_COUNT: (expected_null_count),
            nullable TIGHT_BOUNDS: BOOLEAN,
        };

        assert_eq!(&expected, &stats_schema);
    }

    #[rstest::rstest]
    #[case::num_indexed_cols("delta.dataSkippingNumIndexedCols", "1")]
    #[case::stats_columns("delta.dataSkippingStatsColumns", "iv")]
    fn test_interval_stats_respect_column_selection(
        #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] interval: DataType,
        #[case] property_name: &str,
        #[case] property_value: &str,
    ) {
        let properties: TableProperties = [(property_name, property_value)].into();
        let file_schema = schema! {
            nullable "iv": (interval),
            nullable "value": LONG,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        let expected = schema! {
            nullable NUM_RECORDS: LONG,
            nullable NULL_COUNT: {
                nullable "iv": LONG,
            },
            nullable TIGHT_BOUNDS: BOOLEAN,
        };
        assert_eq!(expected, stats_schema);
    }

    #[test]
    fn test_stats_schema_complex_types_count_against_limit() {
        // Array, Map, and Variant are leaf columns that count against the column limit,
        // matching Spark's truncateSchema which counts all non-struct fields.
        // With a limit of 3, if we have: array, map, variant, col1, col2
        // We should get nullCount for the 3 complex types (the first 3 leaf columns),
        // and col1/col2 are excluded by the limit.
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "3".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "tags": [ not_null STRING ],
            nullable "metadata": { STRING => nullable STRING },
            nullable "v": unshredded_variant(),
            nullable "col1": LONG,
            nullable "col2": STRING,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // nullCount includes array, map, and variant (the first 3 leaf columns).
        // col1/col2 are excluded by the limit.
        let expected_null_count = schema! {
            nullable "tags": LONG,
            nullable "metadata": LONG,
            nullable "v": LONG,
        };

        // minValues/maxValues: all 3 complex types are excluded by MinMaxStatsTransform,
        // and col1/col2 are past the limit, so no min/max fields at all.
        let expected = schema! {
            nullable NUM_RECORDS: LONG,
            nullable NULL_COUNT: (expected_null_count),
            nullable TIGHT_BOUNDS: BOOLEAN,
        };

        assert_eq!(&expected, &stats_schema);
    }

    /// `nullCount` stays a scalar LONG whether or not variant min/max is enabled.
    #[test]
    fn test_stats_schema_variant_min_max_is_opt_in() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "v": unshredded_variant(),
        };
        let stats_schema = |variant_min_max| {
            let config = StatsConfig {
                variant_min_max,
                ..stats_config_from_table_properties(&properties)
            };
            expected_stats_schema(&file_schema, &config, None, None).unwrap()
        };
        let expected_null_count = schema! {
            nullable "id": LONG,
            nullable "v": LONG,
        };

        assert_eq!(
            stats_schema(false),
            expected_stats(expected_null_count.clone(), schema! { nullable "id": LONG },),
        );
        assert_eq!(
            stats_schema(true),
            expected_stats(
                expected_null_count,
                schema! {
                    nullable "id": LONG,
                    nullable "v": unshredded_variant(),
                },
            ),
        );
    }

    fn stats_schema_for(schema: &StructType, properties: &[(&str, &str)]) -> StructType {
        let properties: TableProperties = properties.iter().copied().into();
        expected_stats_schema(
            schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap()
    }

    /// A `file` column's statistics are a plain struct of its sub-fields: `nullCount` covers all
    /// six, and min/max cover all but `checksum` and `inline`.
    #[test]
    fn test_stats_schema_file_column() {
        let schema = StructType::new_unchecked([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("f", DataType::file_type()),
        ]);
        let null_count = schema! {
            nullable "id": LONG,
            nullable "f": {
                nullable "uri": LONG,
                nullable "offset": LONG,
                nullable "size": LONG,
                nullable "content_type": LONG,
                nullable "checksum": LONG,
                nullable "inline": LONG,
            },
        };
        let min_max = schema! {
            nullable "id": LONG,
            nullable "f": {
                nullable "uri": STRING,
                nullable "offset": LONG,
                nullable "size": LONG,
                nullable "content_type": STRING,
            },
        };
        assert_eq!(
            stats_schema_for(&schema, &[]),
            expected_stats(null_count, min_max)
        );
    }

    /// Each `file` sub-field counts as one leaf against `dataSkippingNumIndexedCols`, as a struct
    /// field does.
    #[test]
    fn test_stats_schema_file_sub_fields_count_against_limit() {
        let schema = StructType::new_unchecked([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("f", DataType::file_type()),
            StructField::nullable("name", DataType::STRING),
        ]);
        let stats = stats_schema_for(&schema, &[("delta.dataSkippingNumIndexedCols", "3")]);
        assert_eq!(
            stats,
            expected_stats(
                schema! {
                    nullable "id": LONG,
                    nullable "f": { nullable "uri": LONG, nullable "offset": LONG },
                },
                schema! {
                    nullable "id": LONG,
                    nullable "f": { nullable "uri": STRING, nullable "offset": LONG },
                },
            )
        );
    }

    /// A `file` in an array or a map does not expand: the array or map takes one slot against
    /// `dataSkippingNumIndexedCols`, like any array or map.
    #[test]
    fn test_stats_schema_file_in_array_or_map_takes_one_slot() {
        let schema = StructType::new_unchecked([
            StructField::nullable("a", ArrayType::new(DataType::file_type(), true)),
            StructField::nullable(
                "m",
                MapType::new(DataType::STRING, DataType::file_type(), true),
            ),
            StructField::nullable("x", DataType::LONG),
            StructField::nullable("y", DataType::LONG),
        ]);
        let stats = stats_schema_for(&schema, &[("delta.dataSkippingNumIndexedCols", "3")]);
        assert_eq!(
            stats,
            expected_stats(
                schema! { nullable "a": LONG, nullable "m": LONG, nullable "x": LONG },
                schema! { nullable "x": LONG },
            )
        );
    }

    /// `dataSkippingStatsColumns` selects a whole `file` column or single sub-fields. A
    /// sub-field without min/max gets only `nullCount`.
    #[test]
    fn test_stats_schema_file_sub_fields_by_stats_columns() {
        let schema = StructType::new_unchecked([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("f", DataType::file_type()),
        ]);
        let stats = stats_schema_for(
            &schema,
            &[("delta.dataSkippingStatsColumns", "f.size,f.checksum")],
        );
        assert_eq!(
            stats,
            expected_stats(
                schema! { nullable "f": { nullable "size": LONG, nullable "checksum": LONG } },
                schema! { nullable "f": { nullable "size": LONG } },
            )
        );

        let stats = stats_schema_for(&schema, &[("delta.dataSkippingStatsColumns", "f.inline")]);
        assert_eq!(
            stats,
            schema! {
                nullable NUM_RECORDS: LONG,
                nullable NULL_COUNT: (schema! { nullable "f": { nullable "inline": LONG } }),
                nullable TIGHT_BOUNDS: BOOLEAN,
            }
        );
    }

    /// A `file` nested in a struct gets statistics like a top-level one. One in an array or map
    /// is a single leaf with only `nullCount`, like any array or map.
    #[test]
    fn test_stats_schema_nested_file_columns() {
        let schema = StructType::new_unchecked([
            StructField::nullable(
                "s",
                StructType::new_unchecked([StructField::nullable("f", DataType::file_type())]),
            ),
            StructField::nullable("a", ArrayType::new(DataType::file_type(), true)),
        ]);
        let stats = stats_schema_for(&schema, &[("delta.dataSkippingStatsColumns", "s.f.size,a")]);
        assert_eq!(
            stats,
            expected_stats(
                schema! {
                    nullable "s": { nullable "f": { nullable "size": LONG } },
                    nullable "a": LONG,
                },
                schema! { nullable "s": { nullable "f": { nullable "size": LONG } } },
            )
        );
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    fn geometry_and_variant_bounds_are_independent_of_scalar_eligibility(
        #[values(false, true)] geometry_min_max: bool,
        #[values(false, true)] variant_min_max: bool,
    ) {
        let geometry = DataType::from(GeometryType::try_new("EPSG:4326").unwrap());
        let nested_geometry = DataType::from(GeometryType::try_new("EPSG:3857").unwrap());
        let file_schema = schema! {
            not_null "id": LONG,
            not_null "g": (geometry.clone()),
            nullable "v": unshredded_variant(),
            not_null "nested": {
                not_null "g": (nested_geometry.clone()),
            },
        };
        let config = StatsConfig {
            geometry_min_max,
            variant_min_max,
            ..Default::default()
        };
        let actual = expected_stats_schema(&file_schema, &config, None, None).unwrap();
        let null_count = schema! {
            nullable "id": LONG,
            nullable "g": LONG,
            nullable "v": LONG,
            nullable "nested": {
                nullable "g": LONG,
            },
        };
        let mut min_max = vec![StructField::nullable("id", DataType::LONG)];
        if geometry_min_max {
            min_max.push(StructField::nullable("g", geometry));
        }
        if variant_min_max {
            min_max.push(StructField::nullable("v", DataType::unshredded_variant()));
        }
        if geometry_min_max {
            min_max.push(StructField::nullable(
                "nested",
                schema! { nullable "g": (nested_geometry) },
            ));
        }
        assert_eq!(
            actual,
            expected_stats(null_count, StructType::try_new(min_max).unwrap())
        );
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest]
    fn geometry_min_max_does_not_produce_geography_stat(
        #[values(false, true)] geometry_min_max: bool,
        #[values(false, true)] variant_min_max: bool,
    ) {
        let geography =
            GeographyType::try_new("EPSG:4326", EdgeInterpolationAlgorithm::Spherical).unwrap();
        let file_schema = schema! {
            nullable "geography": (geography.clone()),
            nullable "nested": { nullable "geography": (geography) },
        };
        let config = StatsConfig {
            geometry_min_max,
            variant_min_max,
            ..Default::default()
        };
        let actual = expected_stats_schema(&file_schema, &config, None, None).unwrap();
        assert_eq!(
            actual,
            schema! {
                nullable NUM_RECORDS: LONG,
                nullable NULL_COUNT: {
                    nullable "geography": LONG,
                    nullable "nested": { nullable "geography": LONG },
                },
                nullable TIGHT_BOUNDS: BOOLEAN,
            }
        );
    }

    #[test]
    fn test_stats_schema_complex_type_consumes_slot_before_primitive() {
        // Validates that a complex type consuming a slot causes a subsequent primitive to
        // be excluded. With limit=2: id (long), tags (array), name (string), only id and
        // tags get stats, name is excluded.
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "2".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "tags": [ not_null STRING ],
            nullable "name": STRING,
        };

        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // nullCount: id and tags (first 2 leaf columns). name is excluded.
        let expected_null_count = schema! {
            nullable "id": LONG,
            nullable "tags": LONG,
        };

        // minValues/maxValues: only id (tags excluded by MinMaxStatsTransform, name past limit)
        let expected_min_max = schema! { nullable "id": LONG };

        let expected = expected_stats(expected_null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    // ==================== stats_column_names tests ====================

    #[test]
    fn test_stats_column_names_default() {
        let properties: TableProperties = [("key", "value")].into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
        };

        let config = stats_config_from_table_properties(&properties);
        let columns = stats_column_names(&file_schema, &config, None);

        // With default settings, all leaf columns should be included
        assert_eq!(
            columns,
            vec![
                column_name!("id"),
                column_name!("user.name"),
                column_name!("user.age"),
            ]
        );
    }

    #[test]
    fn test_stats_column_names_with_num_indexed_cols() {
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "2".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "a": LONG,
            nullable "b": STRING,
            nullable "c": INTEGER,
            nullable "d": DOUBLE,
        };

        let config = stats_config_from_table_properties(&properties);
        let columns = stats_column_names(&file_schema, &config, None);

        // Only first 2 columns should be included
        assert_eq!(columns, vec![column_name!("a"), column_name!("b"),]);
    }

    #[test]
    fn test_stats_column_names_with_stats_columns() {
        let properties: TableProperties = [(
            "delta.dataSkippingStatsColumns".to_string(),
            "id,user.age".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
            nullable "extra": STRING,
        };

        let config = stats_config_from_table_properties(&properties);
        let columns = stats_column_names(&file_schema, &config, None);

        // Only specified columns should be included (user.name and extra excluded)
        assert_eq!(columns, vec![column_name!("id"), column_name!("user.age"),]);
    }

    #[test]
    fn test_stats_column_names_includes_complex_types() {
        let properties: TableProperties = [("key", "value")].into();

        let file_schema = schema! {
            nullable "id": LONG,
            nullable "tags": [ not_null STRING ],
            nullable "metadata": { STRING => nullable STRING },
            nullable "v": unshredded_variant(),
            nullable "name": STRING,
        };

        let config = stats_config_from_table_properties(&properties);
        let columns = stats_column_names(&file_schema, &config, None);

        // Array, Map, and Variant are leaf columns and included in the stats column list
        assert_eq!(
            columns,
            vec![
                column_name!("id"),
                column_name!("tags"),
                column_name!("metadata"),
                column_name!("v"),
                column_name!("name"),
            ]
        );
    }

    // ==================== clustering column tests ====================

    #[test]
    fn test_stats_schema_with_clustering_past_limit() {
        // Test that clustering columns are included in stats schema even when past the limit
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "1".to_string(),
        )]
        .into();

        let file_schema = schema! {
            nullable "a": LONG,
            nullable "b": STRING,
            nullable "c": INTEGER,
        };

        // "c" is a clustering column, should be included even though limit is 1
        let clustering_columns = vec![column_name!("c")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            Some(&clustering_columns),
            None,
        )
        .unwrap();

        // Only "a" (first column) and "c" (clustering) should be included
        let expected_null_count = schema! {
            nullable "a": LONG,
            nullable "c": LONG,
        };
        let expected_min_max = schema! {
            nullable "a": LONG,
            nullable "c": INTEGER,
        };

        let expected = expected_stats(expected_null_count, expected_min_max);

        assert_eq!(&expected, &stats_schema);
    }

    // ==================== requested_columns filtering tests ====================

    #[test]
    fn test_requested_filters_to_single_column() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
            nullable "value": INTEGER,
        };

        let columns = [column_name!("id")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        let expected_nested = schema! { nullable "id": LONG };

        let expected = expected_stats(expected_nested.clone(), expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_none_requested_returns_full_schema() {
        // None for requested_columns means no output filtering — include all columns
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
        };

        let with_none = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        // Should include both columns
        let min_values = with_none.field(MIN_VALUES).expect("should have minValues");
        if let DataType::Struct(inner) = min_values.data_type() {
            assert!(inner.field("id").is_some());
            assert!(inner.field("name").is_some());
        } else {
            panic!("minValues should be a struct");
        }
    }

    #[test]
    fn test_requested_column_outside_limit_excluded() {
        // requested_columns alone does NOT bypass the column limit — only required_columns does
        let properties: TableProperties = [("delta.dataSkippingNumIndexedCols", "1")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
        };

        // "name" is outside the limit (limit is 1), and is only requested, not required
        let columns = [column_name!("name")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        // No data columns pass both filters, so only numRecords + tightBounds
        let expected = schema! {
            nullable NUM_RECORDS: LONG,
            nullable TIGHT_BOUNDS: BOOLEAN,
        };

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_required_bypasses_limit_with_requested_filter() {
        // When a column is both required AND requested, it bypasses the limit and
        // appears in the output. This is the pattern used by the read path.
        let properties: TableProperties = [("delta.dataSkippingNumIndexedCols", "1")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
        };

        let columns = [column_name!("name")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            Some(&columns),
            Some(&columns),
        )
        .unwrap();

        let expected_nested = schema! { nullable "name": STRING };
        let expected_null = schema! { nullable "name": LONG };

        let expected = expected_stats(expected_null, expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_requested_does_not_affect_column_counting() {
        // With num_indexed_cols=2, "id" and "name" are within the limit.
        // requested_columns=["name"] filters the output to just "name",
        // but "id" still counts toward the limit (so "value" stays excluded).
        let properties: TableProperties = [("delta.dataSkippingNumIndexedCols", "2")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
            nullable "value": INTEGER,
        };

        let columns = [column_name!("name")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        // Only "name" appears in the output (filtered), even though "id" counted toward the limit
        let expected_nested = schema! { nullable "name": STRING };
        let expected_null = schema! { nullable "name": LONG };

        let expected = expected_stats(expected_null, expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_multiple_requested_columns() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
            nullable "value": INTEGER,
        };

        let columns = [column_name!("id"), column_name!("name")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        let expected_nested = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
        };
        let expected_null = schema! {
            nullable "id": LONG,
            nullable "name": LONG,
        };

        let expected = expected_stats(expected_null, expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_nested_requested_column() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
        };

        let columns = [column_name!("user.name")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        let expected_nested = schema! {
            nullable "user": {
                nullable "name": STRING,
            },
        };
        let expected_null = schema! {
            nullable "user": {
                nullable "name": LONG,
            },
        };

        let expected = expected_stats(expected_null, expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_empty_requested_columns() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "name": STRING,
        };

        // Empty columns list should return the full schema (same as None)
        let columns: [ColumnName; 0] = [];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();
        let full_stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            None,
        )
        .unwrap();

        assert_eq!(&full_stats_schema, &stats_schema);
    }

    #[test]
    fn test_mixed_nested_and_top_requested() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "name": STRING,
                nullable "age": INTEGER,
            },
            nullable "value": DOUBLE,
        };

        let columns = [column_name!("id"), column_name!("user.age")];
        let stats_schema = expected_stats_schema(
            &file_schema,
            &stats_config_from_table_properties(&properties),
            None,
            Some(&columns),
        )
        .unwrap();

        let expected_nested = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "age": INTEGER,
            },
        };

        let expected_null = schema! {
            nullable "id": LONG,
            nullable "user": {
                nullable "age": LONG,
            },
        };

        let expected = expected_stats(expected_null, expected_nested);

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn collation_bounds_exclude_file_fields_and_preserve_ordinary_structs() {
        // GIVEN: a file column and ordinary STRING fields with matching subfield names.
        let source = schema! {
            nullable "asset": (DataType::file_type()),
            nullable "ordinary": { nullable "uri": STRING, nullable "content_type": STRING },
            nullable "items": [nullable STRING],
        };
        let expected = schema! {
            nullable "ordinary": { nullable "uri": STRING, nullable "content_type": STRING },
        };

        // WHEN: checkpoint writing requests all bounds and transactions request indexed bounds.
        assert_eq!(
            collation_bounds_schema(&source, None),
            Some(expected.clone())
        );
        let indexed = [column_name!("asset.uri"), column_name!("ordinary.uri")];
        let selected = collation_bounds_schema(&source, Some(&indexed));

        // THEN: source file fields are excluded while an ordinary same-named STRING is retained.
        assert_eq!(
            selected,
            Some(schema! { nullable "ordinary": { nullable "uri": STRING } })
        );
        assert_eq!(collation_bounds_schema(&source, Some(&indexed[..1])), None);
        assert_eq!(collation_bounds_schema(&source, Some(&[])), None);
    }
}
