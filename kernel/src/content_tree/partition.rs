//! Partition layout of AMT `partition` tuples.
//!
//! Delta defines partitioning via `partitionColumns` in the table metadata and supports only
//! identity partitioning. When `adaptiveMetadata` is enabled, the `partition` struct (Parquet
//! field ID 102) on each DATA entry derives its schema deterministically from `partitionColumns`:
//! the i-th column (0-based) is assigned partition field ID `1000 + i` and typed as that column's
//! type; see the [Delta Iceberg V4 metadata RFC]. Tuple children are named after the logical
//! columns for informational purposes. Readers must resolve children by field ID, not rely on
//! Parquet name fallback. The layout retains physical names for mapping to Delta `partitionValues`
//! keys.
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
const FIRST_TUPLE_FIELD_ID: i32 = 1000;

/// One partition column's assignment within the AMT `partition` tuple.
///
/// Tuple child names are informational; readers must use `tuple_field_id` to resolve children.
/// `physical_name` maps the resolved value to the corresponding `partitionValues` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionColumn {
    /// Logical (table-facing) column name, also the informational tuple child name.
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
/// files). The default layout is empty, representing an unpartitioned table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
        let mut physical_owner: HashMap<String, &str> =
            HashMap::with_capacity(partition_columns.len());
        for (index, logical_name) in partition_columns.iter().enumerate() {
            if !seen_logical.insert(logical_name) {
                return Err(DeltaError::duplicate_partition_column(logical_name, None).into());
            }
            let field = schema.field(logical_name).ok_or_else(|| {
                DeltaError::partition_column_not_found(logical_name, &schema, None)
            })?;
            let DataType::Primitive(_) = field.data_type() else {
                return Err(DeltaError::invalid_partition_column_type(
                    logical_name,
                    field.data_type(),
                    None,
                )
                .into());
            };
            let physical_name = field.make_physical(mode)?.name().to_owned();
            if let Some(owner) = physical_owner.insert(physical_name.clone(), logical_name) {
                return Err(KernelError::schema(format!(
                    "Duplicate `delta.columnMapping.physicalName` '{physical_name}' \
                     assigned to both '{owner}' and '{logical_name}'"
                ))
                .into());
            }
            columns.push(PartitionColumn {
                logical_name: logical_name.clone(),
                physical_name,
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
    /// logical name and carrying partition field ID `1000 + i`. Names are informational; readers
    /// must resolve children by field ID, not rely on Parquet name fallback. Empty for an
    /// unpartitioned table.
    pub(crate) fn tuple_type(&self) -> StructType {
        // Logical names are validated for uniqueness in `try_new`.
        StructType::new_unchecked(self.columns.iter().map(|column| {
            field_with_id(
                &column.logical_name,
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
        let index = usize::try_from(field_id.checked_sub(FIRST_TUPLE_FIELD_ID)?).ok()?;
        self.columns.get(index)
    }
}

/// The partition field ID of the `index`-th (0-based) partition column, `1000 + index`, or an
/// error if it does not fit in `i32`.
fn tuple_field_id(index: usize) -> KernelResult<i32> {
    i32::try_from(index)
        .ok()
        .and_then(|index| FIRST_TUPLE_FIELD_ID.checked_add(index))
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
    use crate::{DeltaErrorCondition, Error};

    #[track_caller]
    fn assert_delta_condition<T>(result: &Result<T>, condition: DeltaErrorCondition) {
        let Err(Error::Delta(error)) = result else {
            panic!("expected a Delta error");
        };
        assert_eq!(error.condition(), condition);
    }

    /// Protocol and metadata of a table with `schema`, `partition_columns`, and the column
    /// mapping property `mode` (no property and no feature when `mode` is `None`).
    fn pm(
        schema: SchemaRef,
        partition_columns: &[&str],
        mode: Option<ColumnMappingMode>,
    ) -> (Protocol, Metadata) {
        let configuration = mode
            .map(|mode| (COLUMN_MAPPING_MODE.to_string(), mode.to_string()))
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
        assert_eq!(columns[0].tuple_field_id, 1000);
        assert_eq!(columns[1].logical_name, "id");
        assert_eq!(columns[1].tuple_field_id, 1001);
    }

    #[rstest]
    #[case::none(test_schema_flat(), None)]
    #[case::name(test_schema_flat_with_column_mapping(), Some(ColumnMappingMode::Name))]
    #[case::id(test_schema_flat_with_column_mapping(), Some(ColumnMappingMode::Id))]
    fn tuple_children_use_logical_names_and_partition_field_ids(
        #[case] schema: SchemaRef,
        #[case] mode: Option<ColumnMappingMode>,
    ) {
        // GIVEN: a table whose partition column physical names may differ from logical names
        let (protocol, metadata) = pm(schema, &["id", "name"], mode);

        // WHEN: the partition tuple schema is built
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();
        let tuple = layout.tuple_type();

        // THEN: the tuple uses logical names and partition field IDs in partitionColumns order
        let children: Vec<_> = tuple.fields().collect();
        assert_eq!(children.len(), 2);
        assert_eq!(children[0].name(), "id");
        assert_eq!(children[0].data_type(), &DataType::LONG);
        assert_eq!(field_id(children[0]), Some(1000));
        assert_eq!(children[1].name(), "name");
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

        assert_eq!(layout, PartitionLayout::default());
        assert!(layout.is_empty());
        assert!(layout.columns().is_empty());
        assert_eq!(layout.tuple_type().num_fields(), 0);
        assert!(layout.partition_field().is_none());
        assert_eq!(layout.column_by_tuple_field_id(1000), None);
    }

    #[test]
    fn missing_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_flat(), &["dne"], None);
        let result = PartitionLayout::try_new(&metadata, &protocol);
        assert_delta_condition(&result, DeltaErrorCondition::DeltaPartitionColumnNotFound);
        assert_result_error_with_message(result, "dne");
    }

    #[test]
    fn duplicate_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_flat(), &["id", "id"], None);
        let result = PartitionLayout::try_new(&metadata, &protocol);
        assert_delta_condition(
            &result,
            DeltaErrorCondition::DeltaDuplicateColumnsFoundPartitionColumns,
        );
        assert_result_error_with_message(result, "duplicate column");
    }

    #[rstest]
    #[case::name(ColumnMappingMode::Name)]
    #[case::id(ColumnMappingMode::Id)]
    fn missing_or_invalid_physical_name_errors(
        #[case] mode: ColumnMappingMode,
        #[values(false, true)] wrong_type: bool,
    ) {
        // GIVEN: a mapped partition column with a missing or non-string physical name
        let field = StructField::nullable("id", DataType::LONG).with_metadata([(
            ColumnMetadataKey::ColumnMappingId.as_ref(),
            MetadataValue::Number(1),
        )]);
        let field = if wrong_type {
            field.add_metadata([(
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::Number(42),
            )])
        } else {
            field
        };
        let (protocol, metadata) = pm(schema_ref! { (field), }, &["id"], Some(mode));

        // WHEN: resolving the partition layout
        let result = PartitionLayout::try_new(&metadata, &protocol);

        // THEN: invalid annotations are rejected instead of falling back to the logical name
        let message = if wrong_type {
            "delta.columnMapping.physicalName annotation on field 'id' must be a string"
        } else {
            "field 'id' lacks the delta.columnMapping.physicalName annotation"
        };
        assert_result_error_with_message(result, message);
    }

    #[rstest]
    #[case::name(ColumnMappingMode::Name)]
    #[case::id(ColumnMappingMode::Id)]
    fn duplicate_partition_physical_names_error(#[case] mode: ColumnMappingMode) {
        // GIVEN: distinct mapped partition columns sharing a physical name
        let field = |name, id| {
            StructField::nullable(name, DataType::STRING).with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(id),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("shared".into()),
                ),
            ])
        };
        let schema = schema_ref! {
            (field("first", 1)),
            (field("second", 2)),
        };
        let (protocol, metadata) = pm(schema, &["first", "second"], Some(mode));

        // WHEN: resolving the partition layout
        let result = PartitionLayout::try_new(&metadata, &protocol);

        // THEN: the schema error identifies the shared name and both logical columns
        assert!(matches!(
            &result,
            Err(Error::Kernel(error)) if matches!(error.without_backtrace(), KernelError::Schema(_))
        ));
        assert_result_error_with_message(
            result,
            "Duplicate `delta.columnMapping.physicalName` 'shared' assigned to both 'first' \
             and 'second'",
        );
    }

    #[test]
    fn non_primitive_partition_column_errors() {
        let (protocol, metadata) = pm(test_schema_nested(), &["info"], None);
        let result = PartitionLayout::try_new(&metadata, &protocol);
        assert_delta_condition(
            &result,
            DeltaErrorCondition::DeltaInvalidPartitionColumnType,
        );
        assert_result_error_with_message(result, "partition column is not supported");
    }

    #[test]
    fn column_by_tuple_field_id_resolves_partition_columns() {
        let (protocol, metadata) = pm(test_schema_flat(), &["id", "name"], None);
        let layout = PartitionLayout::try_new(&metadata, &protocol).unwrap();

        let id_column = layout.column_by_tuple_field_id(1000).unwrap();
        assert_eq!(id_column.logical_name, "id");
        assert_eq!(id_column.physical_name, "id");
        assert_eq!(id_column.data_type, DataType::LONG);

        let name_column = layout.column_by_tuple_field_id(1001).unwrap();
        assert_eq!(name_column.logical_name, "name");

        // Ids outside the assigned range resolve to nothing.
        assert_eq!(layout.column_by_tuple_field_id(i32::MIN), None);
        assert_eq!(layout.column_by_tuple_field_id(999), None);
        assert_eq!(layout.column_by_tuple_field_id(1002), None);
        assert_eq!(layout.column_by_tuple_field_id(i32::MAX), None);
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
        let max_index = (i32::MAX - FIRST_TUPLE_FIELD_ID) as usize;
        assert_eq!(tuple_field_id(max_index).unwrap(), i32::MAX);
        for index in [max_index + 1, usize::MAX] {
            let result = tuple_field_id(index);
            assert!(matches!(
                &result,
                Err(error) if matches!(error.without_backtrace(), KernelError::Schema(_))
            ));
            assert_result_error_with_message(result, "overflows");
        }
    }
}
