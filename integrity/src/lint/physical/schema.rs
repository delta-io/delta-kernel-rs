//! Physical schema comparisons over canonical Kernel and Parquet types.

use delta_kernel::arrow::datatypes::{DataType as ArrowType, Field, TimeUnit};
use delta_kernel::schema::{
    ColumnMetadataKey, DataType, MetadataValue, PrimitiveType as P, StructField,
};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::basic::Type as PhysicalType;
use parquet::schema::types::Type;

use crate::lint::visit::typed::Diagnostics;
use delta_kernel::schema::StructType;
use parquet::file::metadata::ParquetMetaData;

/// Compares original physical metadata with its qualified historical Kernel schema.
pub(in crate::lint) fn check(
    expected: &StructType,
    physical: &ParquetMetaData,
    mapped: bool,
    partitions: &[String],
    d: &mut Diagnostics<'_, '_>,
) {
    let mut comparison = Comparison {
        physical,
        mapped,
        d,
    };
    let arrow = match parquet_to_arrow_schema(physical.file_metadata().schema_descr(), None) {
        Ok(schema) => schema,
        Err(error) => {
            comparison.block(format!(
                "physical schema conversion is unavailable: {error}"
            ));
            return;
        }
    };
    let fields = physical
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    for field in expected.fields() {
        let Some(name) = comparison.physical_name(field) else {
            continue;
        };
        let candidates: Vec<_> = fields
            .iter()
            .filter(|actual| actual.name() == name)
            .collect();
        let actual = arrow.fields().iter().find(|actual| actual.name() == name);
        if candidates.len() > 1 {
            comparison.block(format!("physical field {name:?} is duplicated"));
            continue;
        }
        let (Some(actual), Some(raw)) = (actual, candidates.first()) else {
            if !partitions.iter().any(|partition| partition == field.name()) {
                comparison.missing(field);
            }
            continue;
        };
        comparison.field(field, actual, Some(raw), &format!("{name:?}"));
    }
}

struct Comparison<'a, 'b, 'c, 'd> {
    physical: &'a ParquetMetaData,
    mapped: bool,
    d: &'b mut Diagnostics<'c, 'd>,
}

impl Comparison<'_, '_, '_, '_> {
    fn field(&mut self, expected: &StructField, actual: &Field, raw: Option<&Type>, path: &str) {
        if self.mapped {
            let actual_id = raw
                .and_then(|raw| {
                    let basic = raw.get_basic_info();
                    basic.has_id().then(|| i64::from(basic.id()))
                })
                .or_else(|| {
                    actual
                        .metadata()
                        .get("PARQUET:field_id")
                        .and_then(|id| id.parse::<i64>().ok())
                });
            if let Some(expected_id) = expected.column_mapping_id() {
                if actual_id != Some(expected_id) {
                    self.mismatch(
                        "physical field ID matches its mapped column",
                        format!("field {path}: expected ID {expected_id}, observed {actual_id:?}"),
                    );
                }
            } else {
                self.block(format!("mapped ID for {path} is unavailable"));
            }
        }
        if raw
            .is_some_and(|raw| raw.is_primitive() && raw.get_physical_type() == PhysicalType::INT96)
            && matches!(
                expected.data_type(),
                DataType::Primitive(P::Timestamp | P::TimestampNtz)
            )
        {
            self.block(format!(
                "INT96 timezone and calendar association for {path} is unavailable"
            ));
            return;
        }
        self.data_type(expected.data_type(), actual.data_type(), path, raw);
    }

    fn data_type(
        &mut self,
        expected: &DataType,
        actual: &ArrowType,
        path: &str,
        raw: Option<&Type>,
    ) {
        let compatible = match (expected, actual) {
            (DataType::Primitive(P::Boolean), ArrowType::Boolean)
            | (DataType::Primitive(P::Byte), ArrowType::Int8)
            | (DataType::Primitive(P::Short), ArrowType::Int8 | ArrowType::Int16)
            | (
                DataType::Primitive(P::Integer),
                ArrowType::Int8 | ArrowType::Int16 | ArrowType::Int32,
            )
            | (
                DataType::Primitive(P::Long),
                ArrowType::Int8 | ArrowType::Int16 | ArrowType::Int32 | ArrowType::Int64,
            )
            | (DataType::Primitive(P::Float), ArrowType::Float32)
            | (DataType::Primitive(P::Double), ArrowType::Float32 | ArrowType::Float64)
            | (
                DataType::Primitive(P::String),
                ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View,
            )
            | (DataType::Primitive(P::Binary), ArrowType::Binary | ArrowType::LargeBinary)
            | (DataType::Primitive(P::Date), ArrowType::Date32) => Some(true),
            (
                DataType::Primitive(P::Timestamp | P::TimestampNtz),
                ArrowType::Timestamp(TimeUnit::Nanosecond, None),
            ) if raw.is_none() => None,
            (DataType::Primitive(P::Timestamp), ArrowType::Timestamp(_, Some(_)))
            | (DataType::Primitive(P::TimestampNtz), ArrowType::Timestamp(_, None)) => Some(true),
            (DataType::Primitive(P::Decimal(decimal)), ArrowType::Decimal128(p, s)) => {
                Some(decimal.precision() == *p && decimal.scale() as i8 == *s)
            }
            (DataType::Array(array), ArrowType::List(item) | ArrowType::LargeList(item)) => {
                self.data_type(
                    array.element_type(),
                    item.data_type(),
                    &format!("{path}[]"),
                    None,
                );
                Some(true)
            }
            (DataType::Map(map), ArrowType::Map(entries, _)) => {
                if let ArrowType::Struct(fields) = entries.data_type()
                    && fields.len() == 2
                {
                    self.data_type(
                        map.key_type(),
                        fields[0].data_type(),
                        &format!("{path}.key"),
                        None,
                    );
                    self.data_type(
                        map.value_type(),
                        fields[1].data_type(),
                        &format!("{path}.value"),
                        None,
                    );
                    return;
                }
                None
            }
            (DataType::Struct(expected), ArrowType::Struct(actual)) => {
                if raw.is_some_and(|raw| raw.get_basic_info().logical_type_ref().is_some()) {
                    self.block(format!(
                        "annotated physical group {path} has unresolved struct semantics"
                    ));
                } else {
                    for field in expected.fields() {
                        let Some(name) = self.physical_name(field) else {
                            continue;
                        };
                        let candidates: Vec<_> =
                            actual.iter().filter(|f| f.name() == name).collect();
                        if candidates.len() > 1 {
                            self.block(format!("physical field {path}.{name:?} is duplicated"));
                        } else if let Some(actual) = candidates.first() {
                            let child = raw.filter(|raw| raw.is_group()).and_then(|raw| {
                                raw.get_fields().iter().find(|field| field.name() == name)
                            });
                            self.field(
                                field,
                                actual,
                                child.map(|child| child.as_ref()),
                                &format!("{path}.{name:?}"),
                            );
                        } else {
                            self.missing(field);
                        }
                    }
                }
                Some(true)
            }
            (DataType::Primitive(P::Byte | P::Short), ArrowType::Int32)
            | (DataType::Primitive(P::Void | P::IntervalDayTime(_) | P::IntervalYearMonth(_)), _)
            | (DataType::Variant(_), _)
            | (DataType::File(_), _) => None,
            _ => Some(false),
        };
        match compatible {
            Some(true) => {}
            Some(false) => self.mismatch(
                "compatible physical and logical field types",
                format!(
                    "field {path}: original table type {expected}, physical Arrow type {actual:?}"
                ),
            ),
            None => self.block(format!(
                "physical type comparison for {path} requires unresolved type semantics"
            )),
        }
    }

    fn physical_name<'a>(&mut self, field: &'a StructField) -> Option<&'a str> {
        if !self.mapped {
            return Some(field.name());
        }
        match field.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName) {
            Some(MetadataValue::String(name)) => Some(name),
            _ => {
                self.block(format!(
                    "physical name for {:?} is unavailable",
                    field.name()
                ));
                None
            }
        }
    }

    fn missing(&mut self, field: &StructField) {
        if !field.is_nullable() && self.physical.file_metadata().num_rows() > 0 {
            self.block(format!(
                concat!(
                    "absent nonnullable physical column {:?} requires ",
                    "qualified default and live-row evidence"
                ),
                field.name()
            ));
        }
    }

    fn mismatch(&mut self, expected: &str, observed: String) {
        self.d.violation_here(expected, observed);
    }

    fn block(&mut self, reason: String) {
        self.d.gap_here(&reason);
    }
}
