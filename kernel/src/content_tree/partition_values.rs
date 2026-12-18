//! Partition values of the entries of an adaptiveMetadata (AMT) content tree.
//!
//! This reads the partition tuple. Each content-tree entry carries a `partition` field (Parquet
//! field ID 102) holding one child per partition column, in partition-column order. A child is
//! named by the column's logical name, has the column's type, and has the Iceberg partition field
//! ID `1000 + ordinal`. Readers match children by field ID. [`PartitionRead`] turns the tuple into
//! `Add.partitionValues`: a map from each column's physical name to the value serialized by the
//! Delta partition value rules. A null tuple gives an empty map for a `DataManifest` entry, which
//! has no partition values. For a `Data` entry it is an error, because a data file of a partitioned
//! table always carries a tuple.
//!
//! Note: this reads the partition tuple that current writers produce. delta-io/delta#8558 proposes
//! deriving partition values from content stats instead (see delta-io/delta-kernel-rs#4587).

use crate::actions::CheckpointAction;
use crate::content_tree::PARTITION;
use crate::content_tree::reader::partition_values_map_type;
use crate::content_tree::stats::field_with_id;
use crate::expressions::{Expression, Scalar};
use crate::schema::{DataType, StructField, StructType};
use crate::table_features::column_mapping_mode;
use crate::table_properties::COLUMN_MAPPING_MODE;
use crate::{KernelError, KernelResult, Result};

/// The Parquet field ID of the entry's `partition` field.
const PARTITION_FIELD_ID: i32 = 102;

/// Iceberg assigns partition-field IDs from 1000, in partition-spec order.
const PARTITION_FIELD_ID_START: i32 = 1000;

/// The partition columns of an AMT checkpoint's table, planned for reading each entry's `partition`
/// struct.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PartitionRead {
    /// The type of the entry's `partition` struct: one field per partition column, named by
    /// logical name and given the Iceberg field ID `1000 + ordinal`.
    struct_type: StructType,
    /// The physical name of each partition column, in partition-column order. These are the keys
    /// of `Add.partitionValues`.
    physical_names: Vec<String>,
}

impl PartitionRead {
    /// Plans reading the partition values of `checkpoint`'s content tree. Returns `None` for an
    /// unpartitioned table.
    ///
    /// # Errors
    /// Returns an error if a partition column is missing from the table schema, or if this build
    /// lacks the Arrow expression evaluator needed to build `partitionValues` maps.
    pub(crate) fn try_new(checkpoint: &CheckpointAction) -> Result<Option<Self>> {
        let partition_columns = checkpoint.metadata().partition_columns();
        if partition_columns.is_empty() {
            return Ok(None);
        }
        Self::plan(checkpoint).map(Some)
    }

    /// Plans the read of a partitioned table's partition values. See [`Self::try_new`].
    #[cfg(not(feature = "arrow-expression"))]
    fn plan(checkpoint: &CheckpointAction) -> Result<Self> {
        // `partitionValues` is built by the Arrow expression evaluator (see `PartitionValuesOp`).
        Err(KernelError::unsupported(format!(
            "reading adds from a partitioned adaptiveMetadata checkpoint action needs the \
             `arrow-expression` feature; partition columns: {:?}",
            checkpoint.metadata().partition_columns()
        ))
        .into())
    }

    /// Plans the read of a partitioned table's partition values. See [`Self::try_new`].
    #[cfg(feature = "arrow-expression")]
    fn plan(checkpoint: &CheckpointAction) -> Result<Self> {
        let metadata = checkpoint.metadata();
        let configured_mode = metadata
            .configuration()
            .get(COLUMN_MAPPING_MODE)
            .and_then(|value| value.parse().ok());
        let mode = column_mapping_mode(checkpoint.protocol(), configured_mode);
        let schema = metadata.parse_schema()?;
        let partition_columns = metadata.partition_columns();
        let mut fields = Vec::with_capacity(partition_columns.len());
        let mut physical_names = Vec::with_capacity(partition_columns.len());
        for (ordinal, name) in partition_columns.iter().enumerate() {
            let field = schema.field(name).ok_or_else(|| {
                KernelError::generic(format!(
                    "partition column `{name}` is not in the table schema"
                ))
            })?;
            let field_id = PARTITION_FIELD_ID_START + ordinal as i32;
            fields.push(field_with_id(
                field.name(),
                field.data_type().clone(),
                true,
                field_id,
            ));
            physical_names.push(field.physical_name(mode).to_string());
        }
        Ok(Self {
            struct_type: StructType::new_unchecked(fields),
            physical_names,
        })
    }

    /// The `partition` field of the manifest read schema, read by Parquet field ID 102.
    pub(crate) fn schema_field(&self) -> StructField {
        field_with_id(
            PARTITION,
            self.struct_type.clone().into(),
            true,
            PARTITION_FIELD_ID,
        )
    }

    /// The expression producing `Add.partitionValues` from an entry row's `partition` field.
    ///
    /// # Errors
    /// Returns an error if this build lacks the Arrow expression evaluator. [`Self::try_new`]
    /// rejects such builds first, so callers should not see it.
    #[cfg(feature = "arrow-expression")]
    pub(crate) fn partition_values_expression(&self) -> KernelResult<Expression> {
        use crate::engine::arrow_expression::opaque::ArrowOpaqueExpression as _;

        Ok(Expression::arrow_opaque(
            PartitionValuesOp {
                physical_names: self.physical_names.clone(),
            },
            [
                Expression::column([PARTITION]),
                Expression::column([crate::content_tree::CONTENT_TYPE]),
            ],
        ))
    }

    /// Without the Arrow expression evaluator, [`Self::try_new`] never builds a `PartitionRead`.
    #[cfg(not(feature = "arrow-expression"))]
    pub(crate) fn partition_values_expression(&self) -> KernelResult<Expression> {
        Err(KernelError::unsupported(
            "building partitionValues needs the `arrow-expression` feature",
        ))
    }
}

/// Builds `Add.partitionValues` for a batch of entries from their `partition` struct column.
///
/// Takes two arguments: the `partition` struct column and the `contentType` column. Each child of
/// the struct is one partition column, in the order of `physical_names`. For each row, the op emits
/// one map entry per column, keyed by the column's physical name, with the value serialized by
/// [`serialize_partition_value`]. A null child gives a null value. A null struct gives an empty map
/// for a `DataManifest` row, and is an error for a `Data` row.
///
/// [`serialize_partition_value`]: crate::partition::serialization::serialize_partition_value
#[cfg(feature = "arrow-expression")]
#[derive(Debug, PartialEq)]
struct PartitionValuesOp {
    /// The physical name of each partition column, in struct-child order.
    physical_names: Vec<String>,
}

#[cfg(feature = "arrow-expression")]
impl crate::engine::arrow_expression::opaque::ArrowOpaqueExpressionOp for PartitionValuesOp {
    fn name(&self) -> &str {
        "amtPartitionValues"
    }

    fn eval_expr(
        &self,
        args: &[Expression],
        batch: &crate::arrow::array::RecordBatch,
        _result_type: Option<&DataType>,
    ) -> KernelResult<crate::arrow::array::ArrayRef> {
        use std::sync::Arc;

        use crate::arrow::array::{
            Array as _, ArrayRef, Int32Array, MapArray, StringBuilder, StructArray,
        };
        use crate::arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use crate::arrow::datatypes::DataType as ArrowDataType;
        use crate::engine::arrow_conversion::TryFromKernel as _;
        use crate::engine::arrow_conversion::scalar::extract_primitive_scalar;
        use crate::engine::arrow_expression::evaluate_expression::evaluate_expression;
        use crate::partition::serialization::serialize_partition_value;

        let [partition, content_type] = args else {
            return Err(KernelError::generic(
                "amtPartitionValues takes a partition and a content type argument",
            ));
        };
        let partition = evaluate_expression(partition, batch, None)?;
        let content_type = evaluate_expression(content_type, batch, None)?;
        let content_type = content_type
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| KernelError::generic("amtPartitionValues expects int32 contentType"))?;
        let partition = partition
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                KernelError::generic("amtPartitionValues expects a struct `partition` column")
            })?;
        if partition.num_columns() != self.physical_names.len() {
            return Err(KernelError::generic(format!(
                "amtPartitionValues expects {} partition fields, got {}",
                self.physical_names.len(),
                partition.num_columns()
            )));
        }

        // The Arrow type of `Add.partitionValues`, so the built map matches the action schema.
        let entries_field = match ArrowDataType::try_from_kernel(&DataType::Map(Box::new(
            partition_values_map_type()?,
        )))? {
            ArrowDataType::Map(entries_field, _) => entries_field,
            other => {
                return Err(KernelError::generic(format!(
                    "partitionValues has Arrow type {other:?}, not a map"
                )));
            }
        };
        let ArrowDataType::Struct(entries_fields) = entries_field.data_type() else {
            return Err(KernelError::generic(
                "partitionValues entries are not a struct",
            ));
        };

        let mut keys = StringBuilder::new();
        let mut values = StringBuilder::new();
        let mut offsets: Vec<i32> = Vec::with_capacity(partition.len() + 1);
        let mut entry_count: usize = 0;
        offsets.push(0);
        for row in 0..partition.len() {
            if partition.is_null(row) {
                // Only a data file must carry a tuple: a DataManifest entry legitimately has none.
                if content_type.value(row) == crate::content_tree::DataContentType::Data as i32 {
                    return Err(KernelError::generic(format!(
                        "adaptiveMetadata data entry at row {row} of a partitioned table has no \
                         partition tuple"
                    )));
                }
            } else {
                for (column, physical_name) in self.physical_names.iter().enumerate() {
                    let scalar = extract_primitive_scalar(partition.column(column).as_ref(), row)?;
                    keys.append_value(physical_name);
                    values.append_option(serialize_partition_value(&scalar)?);
                    entry_count += 1;
                }
            }
            offsets.push(i32::try_from(entry_count).map_err(|_| {
                KernelError::generic("partitionValues has too many entries in one batch")
            })?);
        }
        let entries = StructArray::try_new(
            entries_fields.clone(),
            vec![
                Arc::new(keys.finish()) as ArrayRef,
                Arc::new(values.finish()) as ArrayRef,
            ],
            None,
        )?;
        let map = MapArray::try_new(
            entries_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            None,
            false,
        )?;
        Ok(Arc::new(map))
    }

    fn eval_expr_scalar(
        &self,
        _eval_expr: &crate::expressions::ScalarExpressionEvaluator<'_>,
        _exprs: &[Expression],
    ) -> KernelResult<Scalar> {
        Err(KernelError::generic(
            "amtPartitionValues has no scalar evaluation",
        ))
    }
}

#[cfg(all(test, feature = "arrow-expression"))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::arrow::array::{
        Array as _, ArrayRef, Int32Array, Int64Array, MapArray, RecordBatch, StringArray,
        StructArray,
    };
    use crate::arrow::buffer::NullBuffer;
    use crate::arrow::datatypes::{DataType as ArrowDataType, Field, Fields, Schema};
    use crate::engine::arrow_expression::opaque::ArrowOpaqueExpressionOp as _;
    use crate::schema::MetadataValue;
    use crate::unit_test_utils::adaptive_metadata_fixtures::{
        adaptive_metadata_pm, checkpoint_action_with_root,
    };
    use crate::unit_test_utils::test_schema_flat_with_column_mapping;

    /// A checkpoint of the `test_schema_flat_with_column_mapping` table partitioned by
    /// `partitions`.
    fn checkpoint_partitioned_by(partitions: &[&str]) -> CheckpointAction {
        let (_, metadata) =
            adaptive_metadata_pm(test_schema_flat_with_column_mapping(), partitions);
        CheckpointAction {
            metadata,
            ..checkpoint_action_with_root("metadata/root.parquet", 1, 1).unwrap()
        }
    }

    /// Evaluates the op over a `partition` struct column and a `contentType` column.
    fn eval_partition_values(
        op: &PartitionValuesOp,
        partition: StructArray,
        content_types: Vec<i32>,
    ) -> KernelResult<ArrayRef> {
        let content_type: ArrayRef = Arc::new(Int32Array::from(content_types));
        let schema = Arc::new(Schema::new(vec![
            Field::new("partition", partition.data_type().clone(), true),
            Field::new(
                crate::content_tree::CONTENT_TYPE,
                ArrowDataType::Int32,
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(partition), content_type]).unwrap();
        op.eval_expr(
            &[
                Expression::column([PARTITION]),
                Expression::column([crate::content_tree::CONTENT_TYPE]),
            ],
            &batch,
            None,
        )
    }

    /// The `(physical name, value)` entries of one row of the op's map output.
    fn row_entries(map: &MapArray, row: usize) -> Vec<(String, Option<String>)> {
        let entries = map.value(row);
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..keys.len())
            .map(|i| {
                let value = (!values.is_null(i)).then(|| values.value(i).to_string());
                (keys.value(i).to_string(), value)
            })
            .collect()
    }

    /// Two partition columns: an `Int64` date key and a `Utf8` region.
    fn partition_struct(
        date_sk: Vec<Option<i64>>,
        region: Vec<Option<&str>>,
        valid: Vec<bool>,
    ) -> StructArray {
        let children = Fields::from(vec![
            Field::new("ss_sold_date_sk", ArrowDataType::Int64, true),
            Field::new("region", ArrowDataType::Utf8, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(date_sk)),
            Arc::new(StringArray::from(region)),
        ];
        StructArray::try_new(children, columns, Some(NullBuffer::from(valid))).unwrap()
    }

    fn physical_names() -> PartitionValuesOp {
        PartitionValuesOp {
            physical_names: vec!["col-date".to_string(), "col-region".to_string()],
        }
    }

    #[test]
    fn partition_values_op_maps_struct_children_to_physical_names() {
        // Row 0: both values. Row 1: a null struct, a DataManifest entry. Row 2: a null child.
        let partition = partition_struct(
            vec![Some(7), None, Some(9)],
            vec![Some("us"), None, None],
            vec![true, false, true],
        );
        let out = eval_partition_values(&physical_names(), partition, vec![0, 3, 0]).unwrap();
        let map = out.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(
            row_entries(map, 0),
            [
                ("col-date".to_string(), Some("7".to_string())),
                ("col-region".to_string(), Some("us".to_string())),
            ]
        );
        assert!(row_entries(map, 1).is_empty());
        assert_eq!(
            row_entries(map, 2),
            [
                ("col-date".to_string(), Some("9".to_string())),
                ("col-region".to_string(), None),
            ]
        );
    }

    #[test]
    fn partition_values_op_rejects_data_entry_without_partition_tuple() {
        // A `Data` row with a null struct is malformed in a partitioned table: fail closed.
        let partition = partition_struct(vec![Some(7), None], vec![None, None], vec![true, false]);
        let err = eval_partition_values(&physical_names(), partition, vec![0, 0]).unwrap_err();
        assert!(
            err.to_string().contains("row 1") && err.to_string().contains("partition tuple"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn partition_read_plans_physical_names_and_field_ids() {
        let read = PartitionRead::try_new(&checkpoint_partitioned_by(&["id"]))
            .unwrap()
            .unwrap();
        assert_eq!(read.physical_names, ["phys_id"]);
        let field = read.schema_field();
        assert_eq!(field.name(), PARTITION);
        let DataType::Struct(struct_type) = field.data_type() else {
            panic!("expected a struct, got {:?}", field.data_type());
        };
        let child = struct_type
            .field("id")
            .expect("partition field named by logical name");
        assert_eq!(child.data_type(), &DataType::LONG);
        assert!(
            child
                .metadata()
                .values()
                .any(|value| *value == MetadataValue::Number(1000))
        );
    }

    #[test]
    fn unpartitioned_checkpoint_plans_no_partition_read() {
        assert!(
            PartitionRead::try_new(&checkpoint_partitioned_by(&[]))
                .unwrap()
                .is_none()
        );
    }
}
