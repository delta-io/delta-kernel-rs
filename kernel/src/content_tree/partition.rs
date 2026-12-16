//! Partition layout of AMT `partition` tuples.
//!
//! Delta defines partitioning via `partitionColumns` in the table metadata and supports only
//! identity partitioning. When `adaptiveMetadata` is enabled, the `partition` struct (Parquet
//! field ID 102) on each DATA entry derives its schema deterministically from `partitionColumns`:
//! the i-th column (0-based) is assigned partition field ID `1000 + i` and typed as that column's
//! type; see the [Delta Iceberg V4 metadata RFC]. Readers map tuple children back to partition
//! columns by field ID. Delta `partitionValues` keys and Parquet columns use physical column
//! names, so the tuple children are named by physical name.
//!
//! [`PartitionLayout`] derives that assignment from [`Metadata`] and [`Protocol`], so the layout
//! always matches the `partitionColumns` recorded in the table metadata the writer used.
//!
//! [Delta Iceberg V4 metadata RFC]:
//! https://github.com/delta-io/delta/blob/master/protocol_rfcs/iceberg-v4-metadata.md

use std::collections::{HashMap, HashSet};

use crate::actions::{Metadata, Protocol};
use crate::content_tree::PARTITION;
use crate::content_tree::stats::field_with_id;
use crate::schema::{DataType, StructField, StructType};
use crate::table_features::column_mapping_mode;
use crate::{DeltaError, KernelError, KernelResult, Result};

/// Parquet field ID of the `partition` struct on a DATA entry, matching the `#[field_id]` on
/// `ContentTreeNodeEntry::partition`.
pub(crate) const PARTITION_FIELD_ID: i32 = 102;

/// Partition field ID of the first partition column's tuple child: the i-th column (0-based) is
/// assigned `1000 + i`.
const FIRST_TUPLE_FIELD_ID: i64 = 1000;

/// One partition column's assignment within the AMT `partition` tuple.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionColumn {
    /// 0-based position of this column in `metadata.partition_columns()`.
    pub(crate) index: usize,
    /// Logical (table-facing) column name.
    pub(crate) logical_name: String,
    /// Physical column name, the name `partitionValues` keys and Parquet file columns use.
    pub(crate) physical_name: String,
    /// The column's data type, also the tuple child's type.
    pub(crate) data_type: DataType,
    /// Partition tuple field ID of this column's child, `1000 + index`.
    pub(crate) tuple_field_id: i32,
}

/// The assignment between a table's `partitionColumns` and the AMT `partition` tuple children,
/// in `partitionColumns` order.
///
/// Built from table metadata and protocol with [`Self::try_new`]. Unpartitioned tables yield an
/// empty layout: [`Self::is_empty`] is true, [`Self::partition_field`] is `None`, and readers
/// must treat the `partition` struct as null (the spec leaves it optional for unpartitioned
/// files).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionLayout {
    columns: Vec<PartitionColumn>,
}

impl PartitionLayout {
    /// Builds the partition layout of the table described by `metadata` and `protocol`.
    ///
    /// Resolves each entry of `metadata.partition_columns()` against the parsed schema and the
    /// table's column mapping mode, in order: the i-th column is assigned tuple field ID
    /// `1000 + i`.
    pub(crate) fn try_new(metadata: &Metadata, protocol: &Protocol) -> Result<Self> {
        let schema = metadata.parse_schema()?;
        let mode = column_mapping_mode(protocol, &metadata.parse_table_properties());
        let partition_columns = metadata.partition_columns();
        let mut columns = Vec::with_capacity(partition_columns.len());
        let mut seen_logical: HashSet<&str> = HashSet::with_capacity(partition_columns.len());
        let mut physical_owner: HashMap<&str, &str> =
            HashMap::with_capacity(partition_columns.len());
        for (index, logical_name) in partition_columns.iter().enumerate() {
            if !seen_logical.insert(logical_name) {
                return Err(DeltaError::duplicate_partition_column(logical_name, None).into());
            }
            let field = schema.field(logical_name).ok_or_else(|| {
                DeltaError::partition_column_not_found(logical_name, &schema, None)
            })?;
            let physical_name = field.physical_name(mode);
            if let Some(owner) = physical_owner.insert(physical_name, logical_name) {
                let source = KernelError::generic(format!(
                    "partition columns '{owner}' and '{logical_name}' resolve to the same \
                     physical name '{physical_name}'"
                ));
                return Err(DeltaError::duplicate_partition_column(
                    physical_name,
                    Some(Box::new(source)),
                )
                .into());
            }
            let DataType::Primitive(_) = field.data_type() else {
                return Err(DeltaError::invalid_partition_column_type(
                    logical_name,
                    field.data_type(),
                    None,
                )
                .into());
            };
            columns.push(PartitionColumn {
                index,
                logical_name: logical_name.clone(),
                physical_name: physical_name.to_owned(),
                data_type: field.data_type().clone(),
                tuple_field_id: tuple_field_id(index)?,
            });
        }
        Ok(Self { columns })
    }

    /// Whether the table is unpartitioned.
    pub(crate) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// The partition columns in `partitionColumns` order.
    pub(crate) fn columns(&self) -> &[PartitionColumn] {
        &self.columns
    }

    /// The `partition` tuple's child schema: one nullable child per partition column, named by
    /// physical name and carrying partition field ID `1000 + i`. Empty for an unpartitioned
    /// table.
    pub(crate) fn tuple_type(&self) -> StructType {
        // The physical names were validated for uniqueness in `try_new`.
        StructType::new_unchecked(self.columns.iter().map(|column| {
            field_with_id(
                &column.physical_name,
                column.data_type.clone(),
                true,
                column.tuple_field_id,
            )
        }))
    }

    /// The full nullable `partition` struct field (field ID 102), or `None` for an unpartitioned
    /// table, where the spec leaves `partition` null.
    pub(crate) fn partition_field(&self) -> Option<StructField> {
        (!self.is_empty()).then(|| {
            field_with_id(
                PARTITION,
                self.tuple_type().into(),
                true,
                PARTITION_FIELD_ID,
            )
        })
    }

    /// The partition column assigned tuple field ID `field_id`, or `None` if no partition column
    /// has that ID.
    pub(crate) fn column_by_tuple_field_id(&self, field_id: i32) -> Option<&PartitionColumn> {
        self.columns
            .iter()
            .find(|column| column.tuple_field_id == field_id)
    }
}

/// The partition field ID of the `index`-th (0-based) partition column, `1000 + index`, or an
/// error if it does not fit in `i32`.
fn tuple_field_id(index: usize) -> KernelResult<i32> {
    i64::try_from(index)
        .ok()
        .and_then(|index| FIRST_TUPLE_FIELD_ID.checked_add(index))
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| {
            KernelError::schema(format!(
                "Partition field id for partition column index {index} overflows i32"
            ))
        })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::{ColumnMetadataKey, MetadataValue, SchemaRef, schema_ref};
    use crate::table_features::{ColumnMappingMode, TableFeature};
    use crate::table_properties::COLUMN_MAPPING_MODE;
    use crate::unit_test_utils::{
        MockProtocolBuilder, assert_result_error_with_message, test_schema_flat,
        test_schema_flat_with_column_mapping, test_schema_nested,
    };

    /// Protocol and metadata of a table with `schema`, `partition_columns`, and the column
    /// mapping property `mode` (no property and no feature when `mode` is `None`).
    fn pm(
        schema: SchemaRef,
        partition_columns: &[&str],
        mode: Option<ColumnMappingMode>,
    ) -> (Protocol, Metadata) {
        let configuration = mode
            .map(|mode| [(COLUMN_MAPPING_MODE.to_string(), mode.to_string())])
            .unwrap_or_default()
            .into_iter()
            .collect();
        let protocol = match mode {
            Some(_) => MockProtocolBuilder::new()
                .with_features([TableFeature::ColumnMapping])
                .build(),
            None => MockProtocolBuilder::new().build(),
        };
        let metadata = Metadata::try_new(
            None,
            None,
            schema,
            partition_columns.iter().map(|s| s.to_string()).collect(),
            0,
            configuration,
        )
        .unwrap();
        (protocol, metadata)
    }

    /// The Parquet field ID carried in `field`'s metadata, if any.
    fn field_id(field: &StructField) -> Option<i64> {
        match field.get_config_value(&ColumnMetadataKey::ParquetFieldId) {
            Some(MetadataValue::Number(id)) => Some(*id),
            _ => None,
        }
    }

    #[test]
    fn tuple_ids_follow_partition_column_order_not_schema_order() {
        // GIVEN: a table whose schema order differs from its partitionColumns order
        let schema = schema_ref! {
            nullable "id": LONG,
            nullable "name": STRING,
            nullable "city": STRING,
        };
        let (protocol, metadata) = pm(schema, &["city", "id"], None);

        // WHEN: the partition layout is built
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        // THEN: ids follow partitionColumns order: city -> 1000, id -> 1001
        let columns = layout.columns();
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].logical_name, "city");
        assert_eq!(columns[0].index, 0);
        assert_eq!(columns[0].tuple_field_id, 1000);
        assert_eq!(columns[1].logical_name, "id");
        assert_eq!(columns[1].index, 1);
        assert_eq!(columns[1].tuple_field_id, 1001);
    }

    #[rstest]
    // No column mapping: physical names are the logical names.
    #[case::none(test_schema_flat(), None, "id", "name")]
    // Name and id modes: tuple children use the physical names, not the logical names.
    #[case::name(
        test_schema_flat_with_column_mapping(),
        Some(ColumnMappingMode::Name),
        "phys_id",
        "phys_name"
    )]
    #[case::id(
        test_schema_flat_with_column_mapping(),
        Some(ColumnMappingMode::Id),
        "phys_id",
        "phys_name"
    )]
    fn tuple_children_use_physical_names_and_partition_field_ids(
        #[case] schema: SchemaRef,
        #[case] mode: Option<ColumnMappingMode>,
        #[case] id_child_name: &str,
        #[case] name_child_name: &str,
    ) {
        let (protocol, metadata) = pm(schema, &["id", "name"], mode);
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        let tuple = layout.tuple_type();
        let children: Vec<_> = tuple.fields().collect();
        assert_eq!(children.len(), 2);
        assert_eq!(children[0].name(), id_child_name);
        assert_eq!(children[0].data_type(), &DataType::LONG);
        assert_eq!(field_id(children[0]), Some(1000));
        assert_eq!(children[1].name(), name_child_name);
        assert_eq!(children[1].data_type(), &DataType::STRING);
        assert_eq!(field_id(children[1]), Some(1001));

        // The partition field is present and nullable for partitioned tables.
        let partition_field = layout.partition_field().unwrap();
        assert_eq!(partition_field.name(), PARTITION);
        assert!(partition_field.is_nullable());
        assert_eq!(field_id(&partition_field), Some(102));
    }

    #[rstest]
    #[case::name(ColumnMappingMode::Name)]
    #[case::id(ColumnMappingMode::Id)]
    fn renamed_logical_column_keeps_physical_name(#[case] mode: ColumnMappingMode) {
        // GIVEN: a column-mapped table whose logical column 'id' has physical name 'phys_id'
        let (protocol, metadata) = pm(test_schema_flat_with_column_mapping(), &["id"], Some(mode));

        // WHEN: the partition layout is built
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        // THEN: the column keeps logical name 'id' and physical name 'phys_id'
        let column = layout.column_by_tuple_field_id(1000).unwrap();
        assert_eq!(column.logical_name, "id");
        assert_eq!(column.physical_name, "phys_id");
    }

    #[test]
    fn unpartitioned_layout_is_empty_with_no_partition_field() {
        let (protocol, metadata) = pm(test_schema_flat(), &[], None);
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        assert!(layout.is_empty());
        assert!(layout.columns().is_empty());
        assert_eq!(layout.tuple_type().num_fields(), 0);
        assert!(layout.partition_field().is_none());
        assert_eq!(layout.column_by_tuple_field_id(1000), None);
    }

    #[test]
    fn missing_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_flat(), &["dne"], None);
        assert_result_error_with_message(PartitionLayout::try_new(&metadata, &protocol), "dne");
    }

    #[test]
    fn duplicate_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_flat(), &["id", "id"], None);
        assert_result_error_with_message(
            PartitionLayout::try_new(&metadata, &protocol),
            "duplicate column",
        );
    }

    #[test]
    fn non_primitive_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_nested(), &["info"], None);
        assert_result_error_with_message(
            PartitionLayout::try_new(&metadata, &protocol),
            "partition column is not supported",
        );
    }

    #[test]
    fn column_by_tuple_field_id_resolves_partition_columns() {
        let (protocol, metadata) = pm(test_schema_flat(), &["id", "name"], None);
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        let id_column = layout.column_by_tuple_field_id(1000).unwrap();
        assert_eq!(id_column.logical_name, "id");
        assert_eq!(id_column.physical_name, "id");
        assert_eq!(id_column.index, 0);
        assert_eq!(id_column.data_type, DataType::LONG);

        let name_column = layout.column_by_tuple_field_id(1001).unwrap();
        assert_eq!(name_column.logical_name, "name");

        // Ids outside the assigned range resolve to nothing.
        assert_eq!(layout.column_by_tuple_field_id(999), None);
        assert_eq!(layout.column_by_tuple_field_id(1002), None);
    }

    #[test]
    fn partition_children_are_nullable_with_ids_in_metadata() {
        let (protocol, metadata) = pm(test_schema_flat(), &["id", "name"], None);
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        // GIVEN: the partition field and its tuple children
        let partition_field = layout.partition_field().unwrap();
        let DataType::Struct(children_type) = partition_field.data_type() else {
            panic!("partition field must be a struct");
        };
        let children: Vec<_> = children_type.fields().collect();

        // THEN: the parent and every child are nullable and carry their Parquet field IDs
        assert!(partition_field.is_nullable());
        assert_eq!(children.len(), 2);
        for (child, expected_id) in children.iter().zip([1000, 1001]) {
            assert!(child.is_nullable());
            assert_eq!(field_id(child), Some(expected_id));
        }
    }

    #[test]
    fn tuple_field_id_overflow_errors() {
        assert_result_error_with_message(tuple_field_id(usize::MAX), "overflows");
    }
}
