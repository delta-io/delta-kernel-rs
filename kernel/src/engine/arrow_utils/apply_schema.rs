use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use itertools::Itertools;

use super::super::arrow_conversion::{
    LIST_ARRAY_ROOT, MAP_KEY_DEFAULT, MAP_VALUE_DEFAULT, kernel_flat_parquet_id_to_arrow_metadata,
    lookup_nested_field_id, parquet_field_id_metadata,
};
use super::{fix_nested_null_masks, make_arrow_error};
use crate::KernelResult;
#[cfg(test)]
use crate::arrow::array::StringArray as ArrayStringArray;
#[cfg(test)]
use crate::arrow::array::new_empty_array;
use crate::arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, GenericListViewArray, MapArray, OffsetSizeTrait,
    RecordBatch, RecordBatchOptions, StructArray,
};
use crate::arrow::compute::cast;
use crate::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef, Schema as ArrowSchema,
};
use crate::engine::ensure_data_types::{DataTypeCompat, ValidationMode, ensure_data_types};
use crate::error::KernelError;
use crate::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
#[cfg(test)]
use crate::schema::UserDefinedType;
use crate::schema::{
    ArrayType, ColumnMetadataKey, DataType, FILE_FIELDS, MapType, Schema, StructField,
};

/// Applies the struct `schema` to `array` and expands its fields into a record batch.
///
/// Field names, nullability, and metadata follow `schema`. Root NULLs propagate through child
/// structs before the root validity buffer is discarded, since a record batch cannot store it.
/// Existing child NULLs remain NULL, and the row count is preserved even without output fields.
/// For example, expanding `CASE WHEN keep THEN named_struct('value', value, 'keep', keep) END`
/// produces `(NULL, NULL)` for `(keep, value) = (false, 8)` or `(NULL, 9)`.
///
/// # Errors
///
/// Returns an error if `array` or `schema` is not a struct, their types are incompatible, or
/// the resulting columns contain NULLs that violate the target schema's nullability.
pub(crate) fn apply_schema(array: &dyn Array, schema: &DataType) -> KernelResult<RecordBatch> {
    let DataType::Struct(struct_schema) = schema else {
        return Err(KernelError::generic(
            "apply_schema at top-level must be passed a struct schema",
        ));
    };
    let applied = apply_schema_to_struct(array, struct_schema)?;
    let applied = if applied.null_count() > 0 {
        if let Some(field) = struct_schema.fields().find(|field| !field.is_nullable()) {
            return Err(make_arrow_error(format!(
                "Column '{}' is declared as non-nullable but contains null values",
                field.name()
            )));
        }
        fix_nested_null_masks(applied)
    } else {
        applied
    };
    // Zero-column batches still need an explicit row count.
    let num_rows = applied.len();
    let (fields, columns, _nulls) = applied.into_parts();

    Ok(RecordBatch::try_new_with_options(
        Arc::new(ArrowSchema::new(fields)),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )?)
}

// helper to transform an arrow field+col into the specified target type. If `rename` is specified
// the field will be renamed to the contained `str`.
fn new_field_with_metadata(
    field_name: &str,
    data_type: &ArrowDataType,
    nullable: bool,
    metadata: Option<HashMap<String, String>>,
) -> ArrowField {
    let mut field = ArrowField::new(field_name, data_type.clone(), nullable);
    if let Some(metadata) = metadata {
        field.set_metadata(metadata);
    };
    field
}

// A helper that is a wrapper over `transform_field_and_col`. This will take apart the passed struct
// and use that method to transform each column and then put the struct back together. Target types
// and names for each column should be passed in `target_types_and_names`. The number of elements in
// the `target_types_and_names` iterator _must_ be the same as the number of columns in
// `struct_array`. The transformation is ordinal. That is, the order of fields in `target_fields`
// _must_ match the order of the columns in `struct_array`.
fn transform_struct(
    struct_array: &StructArray,
    target_fields: impl Iterator<Item = impl Borrow<StructField>>,
) -> KernelResult<StructArray> {
    let (input_fields, arrow_cols, nulls) = struct_array.clone().into_parts();
    let input_col_count = arrow_cols.len();
    let result_iter = arrow_cols
        .into_iter()
        .zip(input_fields.iter())
        .zip(target_fields)
        .map(|((sa_col, input_field), target_field)| -> KernelResult<_> {
            let target_field = target_field.borrow();
            let transformed_col = apply_schema_to_inner(
                &sa_col,
                target_field.data_type(),
                Some(target_field),
                &target_field.name,
            )?;
            let mut arrow_metadata = kernel_flat_parquet_id_to_arrow_metadata(target_field)?;
            // `ColumnMetadataKey::ColumnMappingNestedIds` is a kernel-side metadata key, not
            // retained in Arrow; its content is processed by `apply_schema_to_list` /
            // `apply_schema_to_map`.
            arrow_metadata.remove(ColumnMetadataKey::ColumnMappingNestedIds.as_ref());
            // If both the input field and the target field carry a field ID they must agree,
            // otherwise we would silently overwrite one field ID with another.
            if let (Some(input_id), Some(target_id)) = (
                input_field.metadata().get(PARQUET_FIELD_ID_META_KEY),
                arrow_metadata.get(PARQUET_FIELD_ID_META_KEY),
            ) && input_id != target_id
            {
                return Err(KernelError::generic(format!(
                    "Field '{}': input field ID {} conflicts with target field ID {}",
                    target_field.name, input_id, target_id
                )));
            }
            let transformed_field = new_field_with_metadata(
                &target_field.name,
                transformed_col.data_type(),
                target_field.nullable,
                Some(arrow_metadata),
            );
            Ok((transformed_field, transformed_col))
        });
    let (transformed_fields, transformed_cols): (Vec<ArrowField>, Vec<ArrayRef>) =
        result_iter.process_results(|iter| iter.unzip())?;
    if transformed_cols.len() != input_col_count {
        return Err(KernelError::internal_error(format!(
            "Passed struct had {input_col_count} columns, but transformed column has {}",
            transformed_cols.len()
        )));
    }
    Ok(StructArray::try_new_with_length(
        transformed_fields.into(),
        transformed_cols,
        nulls,
        struct_array.len(),
    )?)
}

// Transform a struct array. The data is in `array`, and the target fields are in `kernel_fields`.
pub(crate) fn apply_schema_to_struct(
    array: &dyn Array,
    kernel_fields: &Schema,
) -> KernelResult<StructArray> {
    let Some(sa) = array.as_struct_opt() else {
        return Err(make_arrow_error(
            "Arrow claimed to be a struct but isn't a StructArray",
        ));
    };
    transform_struct(sa, kernel_fields.fields())
}

// Apply the kernel element schema while preserving the input's Arrow list representation.
// Kernel's `ArrayType` specifies element type and nullability. The input Arrow type determines
// the list layout and offset width. Rebuild that type to reuse its offsets, sizes, and null buffer.
// See `apply_schema_to_inner` for the recursive field transformation.
fn apply_schema_to_list(
    array: &ArrayRef,
    target_inner_type: &ArrayType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<ArrayRef> {
    let rebuilt: ArrayRef = if let Some(list) = array.as_list_opt::<i32>() {
        Arc::new(apply_schema_to_generic_list(
            list,
            target_inner_type,
            ancestor,
            relative_path,
        )?)
    } else if let Some(list) = array.as_list_opt::<i64>() {
        Arc::new(apply_schema_to_generic_list(
            list,
            target_inner_type,
            ancestor,
            relative_path,
        )?)
    } else if let Some(list_view) = array.as_list_view_opt::<i32>() {
        Arc::new(apply_schema_to_generic_list_view(
            list_view,
            target_inner_type,
            ancestor,
            relative_path,
        )?)
    } else if let Some(list_view) = array.as_list_view_opt::<i64>() {
        Arc::new(apply_schema_to_generic_list_view(
            list_view,
            target_inner_type,
            ancestor,
            relative_path,
        )?)
    } else {
        return Err(make_arrow_error(format!(
            "Expected a variable-length list type, got {}",
            array.data_type()
        )));
    };
    Ok(rebuilt)
}

fn apply_schema_to_generic_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    target_inner_type: &ArrayType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<GenericListArray<O>> {
    let (element_field, offsets, values, nulls) = list.clone().into_parts();
    let (element_field, values) = apply_schema_to_list_element(
        &element_field,
        &values,
        target_inner_type,
        ancestor,
        relative_path,
    )?;
    Ok(GenericListArray::try_new(
        element_field,
        offsets,
        values,
        nulls,
    )?)
}

fn apply_schema_to_generic_list_view<O: OffsetSizeTrait>(
    list_view: &GenericListViewArray<O>,
    target_inner_type: &ArrayType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<GenericListViewArray<O>> {
    let (element_field, offsets, sizes, values, nulls) = list_view.clone().into_parts();
    let (element_field, values) = apply_schema_to_list_element(
        &element_field,
        &values,
        target_inner_type,
        ancestor,
        relative_path,
    )?;
    Ok(GenericListViewArray::try_new(
        element_field,
        offsets,
        sizes,
        values,
        nulls,
    )?)
}

// Rebuild a list's element field and values. The element field's `PARQUET:field_id` (if any) is
// looked up at `<relative_path>.element` on `ancestor`'s nested-ids JSON.
fn apply_schema_to_list_element(
    element_field: &ArrowField,
    values: &ArrayRef,
    target_inner_type: &ArrayType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<(FieldRef, ArrayRef)> {
    let element_path = format!("{relative_path}.{LIST_ARRAY_ROOT}");
    let element_id = ancestor
        .map(|f| lookup_nested_field_id(f, &element_path))
        .transpose()?
        .flatten();
    let transformed_values = apply_schema_to_inner(
        values,
        &target_inner_type.element_type,
        ancestor,
        &element_path,
    )?;

    // Bare element type carries no kernel-side metadata; `PARQUET:field_id` is the only
    // metadata to set, looked up from the ancestor's nested-ids JSON.
    let transformed_field = ArrowField::new(
        element_field.name(),
        transformed_values.data_type().clone(),
        target_inner_type.contains_null,
    )
    .with_metadata(parquet_field_id_metadata(element_id));
    Ok((Arc::new(transformed_field), transformed_values))
}

// Rebuild a [`MapArray`] under the contract of [`apply_schema_to_inner`] (see that fn's doc
// for an example). The inner key and value fields' `PARQUET:field_id` (if any) are looked
// up at `<relative_path>.key` and `<relative_path>.value` on `ancestor`'s nested-ids JSON.
fn apply_schema_to_map(
    array: &dyn Array,
    kernel_map_type: &MapType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<MapArray> {
    let Some(ma) = array.as_map_opt() else {
        return Err(make_arrow_error(
            "Arrow claimed to be a map but isn't a MapArray",
        ));
    };
    // Deconstruct the input MapArray and its inner entries struct.
    let (arrow_map_field, offset_buffer, arrow_map_struct_array, nulls, ordered) =
        ma.clone().into_parts();
    let (arrow_input_fields, mut arrow_cols, arrow_struct_nulls) =
        arrow_map_struct_array.into_parts();
    if arrow_cols.len() != 2 || arrow_input_fields.len() != 2 {
        return Err(KernelError::internal_error(format!(
            "Map entries struct must have exactly 2 columns (key, value), got {}",
            arrow_cols.len()
        )));
    }
    let arrow_value_col = arrow_cols.remove(1);
    let arrow_key_col = arrow_cols.remove(0);
    let arrow_input_key_name = arrow_input_fields[0].name().clone();
    let arrow_input_value_name = arrow_input_fields[1].name().clone();

    // Look up nested field ids for the synthesized key/value fields from the ancestor, and
    //    recurse on each column.
    let key_path = format!("{relative_path}.{MAP_KEY_DEFAULT}");
    let value_path = format!("{relative_path}.{MAP_VALUE_DEFAULT}");
    let key_id = ancestor
        .map(|a| lookup_nested_field_id(a, &key_path))
        .transpose()?
        .flatten();
    let value_id = ancestor
        .map(|a| lookup_nested_field_id(a, &value_path))
        .transpose()?
        .flatten();
    let transformed_arrow_key = apply_schema_to_inner(
        &arrow_key_col,
        &kernel_map_type.key_type,
        ancestor,
        &key_path,
    )?;
    let transformed_arrow_value = apply_schema_to_inner(
        &arrow_value_col,
        &kernel_map_type.value_type,
        ancestor,
        &value_path,
    )?;

    // Bare key/value types carry no kernel-side metadata; `PARQUET:field_id` is the only
    // metadata to set, looked up from the ancestor's nested-ids JSON.
    let arrow_key_field = ArrowField::new(
        arrow_input_key_name,
        transformed_arrow_key.data_type().clone(),
        false,
    )
    .with_metadata(parquet_field_id_metadata(key_id));
    let arrow_value_field = ArrowField::new(
        arrow_input_value_name,
        transformed_arrow_value.data_type().clone(),
        kernel_map_type.value_contains_null,
    )
    .with_metadata(parquet_field_id_metadata(value_id));
    let arrow_entries_struct = StructArray::try_new(
        vec![arrow_key_field.clone(), arrow_value_field.clone()].into(),
        vec![transformed_arrow_key, transformed_arrow_value],
        arrow_struct_nulls,
    )?;
    let arrow_entries_field = ArrowField::new(
        arrow_map_field.name(),
        ArrowDataType::Struct(vec![arrow_key_field, arrow_value_field].into()),
        arrow_map_field.is_nullable(),
    );
    Ok(MapArray::try_new(
        Arc::new(arrow_entries_field),
        offset_buffer,
        arrow_entries_struct,
        nulls,
        ordered,
    )?)
}

// Rebuild a `file` struct with its sub-fields in the kernel's order. A `file`'s sub-fields are
// matched by name, in any order (see [`ensure_data_types`]), whereas [`apply_schema_to_struct`]
// matches by position, so they are first picked by name. As for any struct, the rebuilt fields
// take the kernel's metadata, so sub-field ids a writer put on them are dropped.
fn apply_schema_to_file(array: &ArrayRef) -> KernelResult<StructArray> {
    // Every `file` has the canonical sub-fields, so the canonical type is the kernel schema.
    static KERNEL_FILE_TYPE: LazyLock<DataType> = LazyLock::new(DataType::file_type);
    ensure_data_types(&KERNEL_FILE_TYPE, array.data_type(), ValidationMode::Full)?;
    let Some(struct_array) = array.as_struct_opt() else {
        return Err(make_arrow_error(
            "Arrow claimed to be a struct but isn't a StructArray",
        ));
    };
    let index_by_name: HashMap<&str, usize> = struct_array
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name().as_str(), index))
        .collect();
    let (fields, columns): (Vec<_>, Vec<_>) = FILE_FIELDS
        .fields()
        .map(|kernel_field| {
            let index = *index_by_name
                .get(kernel_field.name().as_str())
                .ok_or_else(|| {
                    make_arrow_error(format!(
                        "File struct is missing field `{}`",
                        kernel_field.name()
                    ))
                })?;
            Ok::<_, KernelError>((
                struct_array.fields()[index].clone(),
                struct_array.column(index).clone(),
            ))
        })
        .process_results(|iter| iter.unzip())?;
    let ordered = StructArray::try_new(fields.into(), columns, struct_array.nulls().cloned())?;
    apply_schema_to_struct(&ordered, &FILE_FIELDS)
}

/// Applies field names, nullability, metadata, and compatible leaf casts from `schema`.
///
/// Incompatible types produce an error. Leaf casts follow the Arrow-based evaluator's
/// [conversion semantics](crate::EvaluationHandler::new_expression_evaluator).
pub(crate) fn apply_schema_to(array: &ArrayRef, schema: &DataType) -> KernelResult<ArrayRef> {
    apply_schema_to_inner(array, schema, None, "")
}

/// Recursive worker for [`apply_schema_to`]. Rebuilds `array` recursively so that its schema is
/// aligned with the kernel-side schema. This will try to change the name, nullability, and
/// metadata of the input `array` to match the kernel-side schema. Compatible leaf types are cast
/// when needed; otherwise data buffers are shared. Specifically:
///
/// - Name: use the kernel-side name when kernel has one (e.g. on a [`StructField`]); retain the
///   input Arrow name when kernel has none (e.g. on a list `element` or map `key`/`value`; kernel's
///   [`ArrayType::element_type`] / [`MapType::key_type`] / [`MapType::value_type`] are bare
///   [`DataType`]s with no name).
/// - Nullability: use the kernel-side nullability.
/// - Metadata: take the kernel side for most keys; translate the few that have an Arrow-native form
///   (e.g. `parquet.field.id` -> `PARQUET:field_id`). Input Arrow metadata is dropped.
///
/// `ancestor` is the nearest ancestor kernel [`StructField`]; its metadata holds the nested-ids
/// JSON map (`None` at the top level). `relative_path` is the dot-chained path rooted at
/// `ancestor`'s name (empty at the top level).
///
/// # Example
///
/// `arr_in_map: map<int, array<int>>`. Kernel side dictates the top-level field's name,
/// nullability, and metadata. Inner field names
/// are producer-defined and pass through unchanged; their nullability comes from the kernel
/// side.
///
/// Kernel [`StructField`]:
///
/// ```json
/// {
///   "name": "arr_in_map",
///   "type": {
///     "type": "map",
///     "keyType": "integer",
///     "valueType": {"type": "array", "elementType": "integer", "containsNull": true},
///     "valueContainsNull": true
///   },
///   "nullable": true,
///   "metadata": {
///     "parquet.field.id": 1,
///     "delta.columnMapping.nested.ids": {
///       "arr_in_map.key": 100,
///       "arr_in_map.value": 101,
///       "arr_in_map.value.element": 102
///     }
///   }
/// }
/// ```
///
/// Input Arrow schema (custom names, mismatched nullability, stale field id):
///
/// ```json
/// {
///   "name": "stale_name", "type": "map", "nullable": false,
///   "metadata": {"PARQUET:field_id": "999"},
///   "entries": {
///     "name": "custom_entries", "type": "struct", "nullable": false,
///     "fields": [
///       {"name": "custom_key", "type": "int32", "nullable": false},
///       {"name": "custom_value", "type": "list", "nullable": false,
///        "element": {"name": "custom_item", "type": "int32", "nullable": false}}
///     ]
///   }
/// }
/// ```
///
/// Rebuilt Arrow schema:
///
/// ```json
/// {
///   "name": "arr_in_map", "type": "map", "nullable": true,
///   "metadata": {"PARQUET:field_id": "1"},
///   "entries": {
///     "name": "custom_entries", "type": "struct", "nullable": false,
///     "fields": [
///       {"name": "custom_key", "type": "int32", "nullable": false,
///        "metadata": {"PARQUET:field_id": "100"}},
///       {"name": "custom_value", "type": "list", "nullable": true,
///        "metadata": {"PARQUET:field_id": "101"},
///        "element": {"name": "custom_item", "type": "int32", "nullable": true,
///                    "metadata": {"PARQUET:field_id": "102"}}}
///     ]
///   }
/// }
/// ```
fn apply_schema_to_inner(
    array: &ArrayRef,
    schema: &DataType,
    ancestor: Option<&StructField>,
    relative_path: &str,
) -> KernelResult<ArrayRef> {
    use DataType::*;
    let array: ArrayRef = match schema {
        #[cfg(feature = "udt-in-dev")]
        UserDefined(udt) => {
            // Check physical type compatibility before rebuilding with logical nullability.
            ensure_data_types(udt.sql_type(), array.data_type(), ValidationMode::TypesOnly)?;
            // Column-mapping ancestry ends at the UDT boundary: nothing under `sqlType` carries a
            // field ID.
            apply_schema_to_inner(array, udt.sql_type(), None, "")?
        }
        Struct(stype) => Arc::new(apply_schema_to_struct(array, stype)?),
        File(_) => Arc::new(apply_schema_to_file(array)?),
        Array(atype) => apply_schema_to_list(array, atype, ancestor, relative_path)?,
        Map(mtype) => Arc::new(apply_schema_to_map(array, mtype, ancestor, relative_path)?),
        // A leaf whose type is not identical to the passed schema needs to be cast.
        _ => match ensure_data_types(schema, array.data_type(), ValidationMode::Full)? {
            DataTypeCompat::NeedsCast(target) => {
                // by default cast will turn overflow to null, this matches reorder_struct_array so
                // is what we want
                cast(array, &target)?
            }
            DataTypeCompat::Identical | DataTypeCompat::Nested => array.clone(),
        },
    };
    Ok(array)
}

#[cfg(test)]
mod apply_schema_validation_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::arrow::array::{
        ArrayRef, BinaryArray, FixedSizeListArray, Int32Array, RecordBatch, StructArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, make_array,
    };
    use crate::arrow::buffer::{BooleanBuffer, NullBuffer};
    use crate::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Fields, Schema as ArrowSchema, TimeUnit,
        TimestampMicrosecondType,
    };
    use crate::arrow::error::ArrowError;
    #[cfg(feature = "udt-in-dev")]
    use crate::engine::arrow_conversion::TryIntoArrow as _;
    use crate::engine::arrow_utils::{ReorderIndex, list_type_with_element, reorder_struct_array};
    use crate::engine::test_utils::{ListFlavor, struct_list_fixture_as};
    use crate::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use crate::schema::{
        ColumnMetadataKey, DataType, MetadataValue, StructField, StructType, schema,
    };
    use crate::unit_test_utils::{
        array_in_map_arrow_data_without_field_ids, array_in_map_kernel_schema,
        array_in_map_with_field_ids, assert_result_error_with_message,
        collect_arrow_field_metadata, complex_nested_with_field_ids,
    };

    /// Flattening `{ value: 8 }` beneath a NULL root requires a nullable output field.
    /// A non-nullable target must produce an error instead of exposing the hidden value or
    /// silently widening the requested schema.
    #[test]
    fn apply_schema_root_nulls_reject_non_nullable_output() {
        let input = StructArray::new(
            vec![ArrowField::new("value", ArrowDataType::Int32, false)].into(),
            vec![Arc::new(Int32Array::from(vec![7, 8]))],
            Some(NullBuffer::from(vec![true, false])),
        );
        let target = DataType::from(schema! { not_null "value": INTEGER });
        let Err(error) = apply_schema(&input, &target) else {
            panic!("expected non-nullable output to reject root nulls");
        };
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Arrow(ArrowError::InvalidArgumentError(_))
            ),
            "{error:?}"
        );
    }

    #[test]
    fn apply_schema_root_nulls_allow_non_nullable_child_of_nullable_struct() {
        let inner = StructArray::new(
            vec![ArrowField::new("value", ArrowDataType::Int32, false)].into(),
            vec![Arc::new(Int32Array::from(vec![7, 8]))],
            None,
        );
        let input = StructArray::new(
            vec![ArrowField::new("nested", inner.data_type().clone(), false)].into(),
            vec![Arc::new(inner)],
            Some(NullBuffer::from(vec![true, false])),
        );
        let target = DataType::from(schema! { nullable "nested": { not_null "value": INTEGER } });
        let batch = apply_schema(&input, &target).unwrap();
        let nested = batch.column(0).as_struct();
        assert!(!nested.fields()[0].is_nullable());
        assert!(nested.is_valid(0));
        assert!(nested.is_null(1));
    }

    /// Verifies that applying a UDT schema restores logical child nullability without changing
    /// its physical container shape.
    #[cfg(feature = "udt-in-dev")]
    #[rstest]
    #[case::struct_type(
        DataType::from(schema! { nullable "x": LONG }),
        DataType::from(schema! { not_null "x": LONG }),
    )]
    #[case::array(
        DataType::from(crate::schema::ArrayType::new(DataType::LONG, true)),
        DataType::from(crate::schema::ArrayType::new(DataType::LONG, false))
    )]
    #[case::map(
        DataType::from(crate::schema::MapType::new(DataType::STRING, DataType::LONG, true)),
        DataType::from(crate::schema::MapType::new(DataType::STRING, DataType::LONG, false))
    )]
    fn apply_schema_normalizes_udt_child_nullability(
        #[case] logical: DataType,
        #[case] physical: DataType,
    ) {
        let physical: ArrowDataType = (&physical).try_into_arrow().unwrap();
        let input = new_empty_array(&physical);
        let udt = UserDefinedType::try_new(logical.clone(), Default::default()).unwrap();
        let output = apply_schema_to(&input, &DataType::from(udt)).unwrap();
        let expected: ArrowDataType = (&logical).try_into_arrow().unwrap();
        assert_eq!(output.data_type(), &expected);
    }

    /// Verifies that a struct-backed UDT rejects physical structs with a different arity before
    /// rebuilding child fields.
    #[cfg(feature = "udt-in-dev")]
    #[rstest]
    fn apply_schema_rejects_udt_struct_field_count_mismatch(#[values(1, 3)] count: usize) {
        let sql_type = DataType::from(schema! { nullable "x": LONG, nullable "y": LONG });
        let udt = UserDefinedType::try_new(sql_type, Default::default()).unwrap();
        let fields: Fields = (0..count)
            .map(|i| ArrowField::new(format!("field{i}"), ArrowDataType::Int64, false))
            .collect();
        let input = new_empty_array(&ArrowDataType::Struct(fields));
        assert_result_error_with_message(
            apply_schema_to(&input, &DataType::from(udt)),
            "Struct field count mismatch",
        );
    }

    /// Verifies that schema application rejects an Arrow value incompatible with the UDT's
    /// physical type.
    #[cfg(feature = "udt-in-dev")]
    #[test]
    fn apply_schema_rejects_udt_long_over_utf8() {
        let input: ArrayRef = Arc::new(ArrayStringArray::from(vec!["42"]));
        let udt = UserDefinedType::try_new(DataType::LONG, Default::default()).unwrap();
        assert!(apply_schema_to(&input, &DataType::from(udt)).is_err());
    }

    #[rstest]
    fn apply_schema_accepts_any_binary_representation_for_variant(
        #[values(
            ArrowDataType::Binary,
            ArrowDataType::LargeBinary,
            ArrowDataType::BinaryView
        )]
        binary_type: ArrowDataType,
    ) {
        let metadata = cast(
            &BinaryArray::from(vec![&[0x01, 0x00, 0x00][..]]),
            &binary_type,
        )
        .unwrap();
        let value = cast(&BinaryArray::from(vec![&[0x0C, 0x01][..]]), &binary_type).unwrap();
        let fields: Fields = vec![
            ArrowField::new("metadata", binary_type.clone(), false),
            ArrowField::new("value", binary_type, false),
        ]
        .into();
        let variant: ArrayRef =
            Arc::new(StructArray::try_new(fields, vec![metadata, value], None).unwrap());

        let result = apply_schema_to(&variant, &DataType::unshredded_variant()).unwrap();

        assert_eq!(result.data_type(), variant.data_type());
    }

    /// A list column keeps its Arrow list type, reuses its offsets and sizes, and takes the
    /// kernel's element nullability and nested field id. The view fixtures lay rows out back to
    /// front.
    #[rstest]
    fn test_apply_schema_keeps_arrow_list_type(
        #[values(
            ListFlavor::List,
            ListFlavor::LargeList,
            ListFlavor::ListView,
            ListFlavor::LargeListView
        )]
        flavor: ListFlavor,
    ) {
        // Sliced so the first `List` offset is non-zero.
        let input = struct_list_fixture_as(&[&[1, 2], &[3], &[], &[4, 5]], flavor).slice(1, 3);
        let element_type = DataType::from(schema! { not_null "n": INTEGER });
        let schema = schema! {
            (StructField::nullable("a", ArrayType::new(element_type, true)).with_metadata([(
                ColumnMetadataKey::ColumnMappingNestedIds.as_ref().to_string(),
                MetadataValue::Other(test_utils::nested_ids_json(&[("a.element", 7)])),
            )])),
        };
        let data = StructArray::from(vec![(
            Arc::new(ArrowField::new("a", input.data_type().clone(), true)),
            input.clone(),
        )]);

        let batch = apply_schema(&data, &DataType::from(schema)).unwrap();

        let element_struct =
            ArrowDataType::Struct(vec![ArrowField::new("n", ArrowDataType::Int32, false)].into());
        let expected_element = ArrowField::new("item", element_struct, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "7".to_string())]),
        );
        let expected_type =
            list_type_with_element(input.data_type(), Arc::new(expected_element)).unwrap();
        let expected = make_array(
            input
                .to_data()
                .into_builder()
                .data_type(expected_type)
                .build()
                .unwrap(),
        );
        let output = batch.column(0);
        assert_eq!(output.as_ref(), expected.as_ref());
        assert_eq!(output.to_data().buffers(), input.to_data().buffers());
    }

    #[test]
    fn test_apply_schema_rejects_fixed_size_list() {
        let input: ArrayRef = Arc::new(FixedSizeListArray::new(
            Arc::new(ArrowField::new_list_field(ArrowDataType::Int32, true)),
            2,
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            None,
        ));

        assert_result_error_with_message(
            apply_schema_to(&input, &ArrayType::new(DataType::INTEGER, true).into()),
            "Expected a variable-length list type, got FixedSizeList",
        );
    }

    // Model the nanosecond timestamp leaves Arrow decodes from INT96 checkpoint stats.
    fn nanosecond_stats_input() -> StructArray {
        // Micro-aligned values: a Delta table stores micros, so the INT96 Spark writes for it
        // carries a zero sub-microsecond remainder and the cast is exact.
        let min_ts: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            1_700_000_000_123_456_000i64,
        ]));
        let max_ts: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            1_700_000_003_987_654_000i64,
        ]));
        let leaf = |a: &ArrayRef| -> ArrayRef {
            Arc::new(
                StructArray::try_new(
                    vec![ArrowField::new("ts", a.data_type().clone(), true)].into(),
                    vec![a.clone()],
                    None,
                )
                .unwrap(),
            )
        };
        let (min_values, max_values) = (leaf(&min_ts), leaf(&max_ts));
        StructArray::try_new(
            vec![
                ArrowField::new("minValues", min_values.data_type().clone(), true),
                ArrowField::new("maxValues", max_values.data_type().clone(), true),
            ]
            .into(),
            vec![min_values, max_values],
            None,
        )
        .unwrap()
    }

    fn nanosecond_stats_target() -> DataType {
        DataType::from(schema! {
            nullable "minValues": (schema! { nullable "ts": TIMESTAMP }),
            nullable "maxValues": (schema! { nullable "ts": TIMESTAMP }),
        })
    }

    #[test]
    fn apply_schema_casts_cast_compatible_timestamp_leaf() {
        let result = apply_schema(&nanosecond_stats_input(), &nanosecond_stats_target()).unwrap();

        let expected = ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        for (col, expected_value) in [(0, 1_700_000_000_123_456i64), (1, 1_700_000_003_987_654)] {
            let ts = result.column(col).as_struct().column(0);
            assert_eq!(ts.data_type(), &expected);
            assert_eq!(
                ts.as_primitive::<TimestampMicrosecondType>().value(0),
                expected_value
            );
            // The declared field type must agree with the array it describes.
            assert_eq!(
                result.schema().field(col).data_type(),
                &ArrowDataType::Struct(vec![ArrowField::new("ts", expected.clone(), true)].into())
            );
        }
    }

    #[rstest]
    #[case::seconds(TimeUnit::Second, 1_000_000)]
    #[case::milliseconds(TimeUnit::Millisecond, 1_000)]
    fn apply_schema_timestamp_overflow_matches_parquet_read(
        #[case] source_unit: TimeUnit,
        #[case] scale: i64,
        #[values(DataType::TIMESTAMP, DataType::TIMESTAMP_NTZ)] target_type: DataType,
    ) {
        let min = i64::MIN / scale;
        let max = i64::MAX / scale;
        let values = vec![
            Some(i64::MIN),
            Some(min - 1),
            Some(min),
            Some(-1),
            Some(0),
            Some(1),
            Some(max),
            Some(max + 1),
            Some(i64::MAX),
            None,
        ];
        let input: ArrayRef = match source_unit {
            TimeUnit::Second => Arc::new(TimestampSecondArray::from(values).with_timezone("UTC")),
            TimeUnit::Millisecond => {
                Arc::new(TimestampMillisecondArray::from(values).with_timezone("UTC"))
            }
            _ => unreachable!("Only seconds and milliseconds need scaling up to microseconds"),
        };
        let expected = TimestampMicrosecondArray::from(vec![
            None,
            None,
            Some(min * scale),
            Some(-scale),
            Some(0),
            Some(scale),
            Some(max * scale),
            None,
            None,
            None,
        ])
        .with_timezone_opt((target_type == DataType::TIMESTAMP).then_some("UTC"));
        let input_struct = StructArray::try_new(
            vec![ArrowField::new("ts", input.data_type().clone(), true)].into(),
            vec![input.clone()],
            None,
        )
        .unwrap();
        let read = reorder_struct_array(
            input_struct.clone(),
            &[ReorderIndex::cast(0, expected.data_type().clone())],
            None,
            None,
        )
        .unwrap();
        let leaf = apply_schema_to(&input, &target_type).unwrap();
        let batch = apply_schema(
            &input_struct,
            &DataType::from(schema! { nullable "ts": (target_type) }),
        )
        .unwrap();

        assert_eq!(read.column(0).as_ref(), &expected);
        assert_eq!(leaf.as_ref(), read.column(0).as_ref());
        assert_eq!(batch.column(0).as_ref(), read.column(0).as_ref());
    }

    #[test]
    fn test_apply_schema_basic_functionality() {
        // Test that apply_schema works for basic field transformation
        let input_array = create_test_struct_array_2_fields();
        let target_schema = create_target_schema_2_fields();

        // This should succeed - basic schema application
        let result = apply_schema_to_struct(&input_array, &target_schema);
        assert!(result.is_ok(), "Basic schema application should succeed");

        let result_array = result.unwrap();
        assert_eq!(
            result_array.len(),
            input_array.len(),
            "Row count should be preserved"
        );
        assert_eq!(result_array.num_columns(), 2, "Should have 2 columns");
    }

    // Helper functions to create test data
    fn create_test_struct_array_2_fields() -> StructArray {
        let field1 = ArrowField::new("a", ArrowDataType::Int32, false);
        let field2 = ArrowField::new("b", ArrowDataType::Int32, false);
        let schema = ArrowSchema::new(vec![field1, field2]);

        let a_data = Int32Array::from(vec![1, 2, 3]);
        let b_data = Int32Array::from(vec![4, 5, 6]);

        StructArray::try_new(
            schema.fields.clone(),
            vec![Arc::new(a_data), Arc::new(b_data)],
            None,
        )
        .unwrap()
    }

    fn create_target_schema_2_fields() -> StructType {
        schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
        }
    }

    /// Applying root NULLs preserves child arrays that already contain those NULLs.
    /// For example, `[1, NULL, 3, NULL]` remains unchanged under parent validity
    /// `[true, false, true, false]`.
    #[test]
    fn test_apply_schema_handles_top_level_nulls() {
        // Create a struct array with 4 rows where rows 1 and 3 have top-level nulls.
        // This simulates: [add_action, remove_action, add_action, remove_action]
        // where remove_action rows have null for the entire struct.
        let field_a = ArrowField::new("a", ArrowDataType::Int32, true);
        let field_b = ArrowField::new("b", ArrowDataType::Int32, true);
        let schema = ArrowSchema::new(vec![field_a, field_b]);

        // Child columns with nulls already propagated (simulating what Arrow readers do).
        // Rows 1 and 3 are null because the parent struct is null at those positions.
        let a_data = Int32Array::from(vec![Some(1), None, Some(3), None]);
        let b_data = Int32Array::from(vec![Some(10), None, Some(30), None]);

        // Top-level struct nulls: rows 0 and 2 are valid, rows 1 and 3 are null
        let null_buffer = NullBuffer::new(BooleanBuffer::from(vec![true, false, true, false]));

        let struct_array = StructArray::try_new(
            schema.fields.clone(),
            vec![Arc::new(a_data), Arc::new(b_data)],
            Some(null_buffer),
        )
        .unwrap();

        // Target schema with nullable fields
        let target_schema = DataType::from(schema! {
            nullable "a": INTEGER,
            nullable "b": INTEGER,
        });

        // Apply schema - should successfully convert to RecordBatch
        let result = apply_schema(&struct_array, &target_schema).unwrap();

        assert_eq!(result.num_rows(), 4);
        assert_eq!(result.num_columns(), 2);

        // Verify columns preserve nulls from child arrays
        let col_a = result.column(0);
        assert!(col_a.is_valid(0), "Row 0 should be valid");
        assert!(col_a.is_null(1), "Row 1 should be null");
        assert!(col_a.is_valid(2), "Row 2 should be valid");
        assert!(col_a.is_null(3), "Row 3 should be null");

        let col_b = result.column(1);
        assert!(col_b.is_valid(0), "Row 0 should be valid");
        assert!(col_b.is_null(1), "Row 1 should be null");
        assert!(col_b.is_valid(2), "Row 2 should be valid");
        assert!(col_b.is_null(3), "Row 3 should be null");

        // Verify the actual values for valid rows
        let col_a = col_a
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("column a should be Int32Array");
        let col_b = col_b
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("column b should be Int32Array");

        assert_eq!(col_a.value(0), 1);
        assert_eq!(col_a.value(2), 3);
        assert_eq!(col_b.value(0), 10);
        assert_eq!(col_b.value(2), 30);
    }

    /// Test that apply_schema translates "parquet.field.id" kernel metadata to the Arrow-specific
    /// "PARQUET:field_id" key. This ensures the same key translation applied during schema
    /// conversion (`TryFromKernel<&StructField> for ArrowField`) is also applied when
    /// `apply_schema` is used to map data onto an existing schema (e.g. in the arrow expression
    /// evaluator).
    #[test]
    fn test_apply_schema_transforms_parquet_field_id_metadata() {
        let field_id_key = ColumnMetadataKey::ParquetFieldId.as_ref();
        let target_schema = schema! {
            (StructField::not_null("a", DataType::INTEGER)
                .with_metadata([(field_id_key.to_string(), MetadataValue::Number(42))])),
        };

        let arrow_field = ArrowField::new("a", ArrowDataType::Int32, false);
        let input_array = StructArray::try_new(
            vec![arrow_field].into(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            None,
        )
        .unwrap();

        let result = apply_schema_to_struct(&input_array, &target_schema).unwrap();

        let (_, output_field) = result.fields().find("a").unwrap();
        // "parquet.field.id" must be translated to the Arrow/Parquet native key
        assert_eq!(
            output_field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("42"),
            "parquet.field.id should be translated to PARQUET:field_id"
        );
        // The original key must not be present
        assert!(
            !output_field.metadata().contains_key(field_id_key),
            "original parquet.field.id key should not be present after translation"
        );
    }

    /// Test that apply_schema succeeds when the input Arrow field already carries the same field
    /// ID as the target kernel schema field (no conflict).
    #[test]
    fn test_apply_schema_matching_field_ids_succeed() {
        let field_id_key = ColumnMetadataKey::ParquetFieldId.as_ref();
        let target_schema = schema! {
            (StructField::not_null("a", DataType::INTEGER)
                .with_metadata([(field_id_key.to_string(), MetadataValue::Number(42))])),
        };

        let arrow_field = ArrowField::new("a", ArrowDataType::Int32, false).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "42".to_string())]),
        );
        let input_array = StructArray::try_new(
            vec![arrow_field].into(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            None,
        )
        .unwrap();

        let result = apply_schema_to_struct(&input_array, &target_schema);
        assert!(result.is_ok(), "Matching field IDs should succeed");
    }

    /// Test that apply_schema fails when the input Arrow field already carries a *different* field
    /// ID than the target kernel schema field.
    #[test]
    fn test_apply_schema_conflicting_field_ids_fail() {
        let field_id_key = ColumnMetadataKey::ParquetFieldId.as_ref();
        let target_schema = schema! {
            (StructField::not_null("a", DataType::INTEGER)
                .with_metadata([(field_id_key.to_string(), MetadataValue::Number(42))])),
        };

        let arrow_field = ArrowField::new("a", ArrowDataType::Int32, false).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "99".to_string())]),
        );
        let input_array = StructArray::try_new(
            vec![arrow_field].into(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            None,
        )
        .unwrap();

        assert_result_error_with_message(
            apply_schema_to_struct(&input_array, &target_schema),
            "conflicts with",
        );
    }

    // === Nested-id propagation tests ===

    #[test]
    fn test_apply_schema_threads_nested_ids_onto_arrow_schema() {
        let meta_key = ColumnMetadataKey::ColumnMappingNestedIds.as_ref();
        let fixture = complex_nested_with_field_ids(meta_key);
        let kernel_type = DataType::from(fixture.kernel_schema);
        let result = apply_schema(&fixture.input_arrow_data, &kernel_type).unwrap();

        assert_eq!(
            result.schema().as_ref(),
            &fixture.expected_arrow_schema,
            "apply_schema should attach nested field ids to synthesized map/array fields",
        );
    }

    /// Custom field names on the input arrow schema should survive `apply_schema`. The
    /// metadata from the input arrow schema is replaced by kernel-derived metadata.
    #[test]
    fn test_apply_schema_retains_field_names() {
        let one = |k: &str, v: &str| HashMap::from([(k.to_string(), v.to_string())]);
        let input = array_in_map_arrow_data_with_custom_names_and_meta(
            one("custom.key", "key_val"),
            one("custom.value", "value_val"),
            one("custom.element", "elem_val"),
        );
        let kernel_schema =
            array_in_map_with_field_ids(ColumnMetadataKey::ColumnMappingNestedIds.as_ref());
        let result = apply_schema(&input, &DataType::from(kernel_schema)).unwrap();

        let result_schema = result.schema();
        let ArrowDataType::Map(entries_field, _) = result_schema.field(0).data_type() else {
            panic!("array_in_map should remain a map");
        };
        assert_eq!(entries_field.name(), "custom_entries");
        let ArrowDataType::Struct(fields) = entries_field.data_type() else {
            panic!("map entries should remain a struct");
        };
        assert_eq!(fields[0].name(), "custom_key");
        assert_eq!(fields[1].name(), "custom_value");
        let ArrowDataType::List(element_field) = fields[1].data_type() else {
            panic!("map value should remain a list");
        };
        assert_eq!(element_field.name(), "custom_item");

        // Kernel-derived `PARQUET:field_id` is the *only* metadata on each synthesized field
        // (input metadata is replaced wholesale).
        let expect_only_field_id = |f: &ArrowField, id: &str| {
            assert_eq!(
                f.metadata(),
                &HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            );
        };
        expect_only_field_id(&fields[0], "100");
        expect_only_field_id(&fields[1], "101");
        expect_only_field_id(element_field, "102");
    }

    #[rstest]
    /// The nested ids JSON map is missing (i.e. `delta.columnMapping.nested.ids` is not present).
    #[case::without_nested_id_metadata(array_in_map_kernel_schema(std::iter::empty::<(
        String,
        MetadataValue,
    )>()), /* expected_field_ids */ &[])]
    /// Only some of the nested ids are present.
    #[case::only_partial_nested_ids_match(array_in_map_kernel_schema([(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref().to_string(),
        MetadataValue::Other(test_utils::nested_ids_json(&[
            ("array_in_map.key", 100),
            ("array_in_map.value.element", 102),
            ("array_in_map.notTheKey", 999),
        ])),
    )]), &[("element", "102"), ("key", "100")])]
    fn test_apply_schema_sets_field_ids_for_matched_nested_ids_only(
        #[case] schema: StructType,
        #[case] expected_field_ids: &[(&str, &str)],
    ) {
        let kernel_type = DataType::from(schema);
        let result =
            apply_schema(&array_in_map_arrow_data_without_field_ids(), &kernel_type).unwrap();
        let field_ids: HashMap<String, String> =
            collect_arrow_field_metadata(result.schema().as_ref(), PARQUET_FIELD_ID_META_KEY)
                .into_iter()
                .collect();

        assert_eq!(field_ids.len(), expected_field_ids.len());
        for (field_name, expected_id) in expected_field_ids {
            assert_eq!(
                field_ids.get(*field_name).map(String::as_str),
                Some(*expected_id),
            );
        }
    }

    #[rstest]
    #[case::not_json_object(
        MetadataValue::String("not a json object".to_string()),
        "must be a JSON object",
    )]
    #[case::entry_not_an_integer(
        MetadataValue::Other(serde_json::json!({ "array_in_map.key": "oops" })),
        "must be an integer",
    )]
    fn test_apply_schema_invalid_nested_ids_metadata_errors(
        #[case] value: MetadataValue,
        #[case] expected_error_substring: &str,
    ) {
        let schema = array_in_map_kernel_schema([(
            ColumnMetadataKey::ColumnMappingNestedIds
                .as_ref()
                .to_string(),
            value,
        )]);
        let kernel_type = DataType::from(schema);

        assert_result_error_with_message(
            apply_schema(&array_in_map_arrow_data_without_field_ids(), &kernel_type),
            expected_error_substring,
        );
    }

    /// Build a StructArray for `array_in_map: map<int, list<int>>` with custom Arrow names and
    /// caller-provided metadata.
    fn array_in_map_arrow_data_with_custom_names_and_meta(
        key_metadata: HashMap<String, String>,
        value_metadata: HashMap<String, String>,
        element_metadata: HashMap<String, String>,
    ) -> StructArray {
        let element_field = ArrowField::new("custom_item", ArrowDataType::Int32, true)
            .with_metadata(element_metadata);
        let key_field =
            ArrowField::new("custom_key", ArrowDataType::Int32, false).with_metadata(key_metadata);
        let value_field = ArrowField::new(
            "custom_value",
            ArrowDataType::List(Arc::new(element_field)),
            true,
        )
        .with_metadata(value_metadata);
        let entries_field = ArrowField::new(
            "custom_entries",
            ArrowDataType::Struct(vec![key_field, value_field].into()),
            false,
        );
        let array_in_map_field = ArrowField::new(
            "array_in_map",
            ArrowDataType::Map(Arc::new(entries_field), false),
            true,
        );
        let input_batch =
            RecordBatch::new_empty(Arc::new(ArrowSchema::new(vec![array_in_map_field])));
        StructArray::try_new(
            input_batch.schema().fields.clone(),
            input_batch.columns().to_vec(),
            None,
        )
        .unwrap()
    }
}

#[cfg(test)]
mod file_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::arrow::array::{BinaryArray, Int64Array, ListArray, StringArray};
    use crate::arrow::buffer::{NullBuffer, OffsetBuffer};
    use crate::arrow::datatypes::Int64Type;
    use crate::engine::arrow_conversion::TryIntoArrow as _;
    use crate::schema::StructType;

    /// Two `file` values whose sub-fields are in reverse order and carry field ids; the second
    /// value is null.
    fn reversed_file() -> StructArray {
        let column = |name: &str, data_type: ArrowDataType, id: i32, values: ArrayRef| {
            let field = ArrowField::new(name, data_type, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]));
            (Arc::new(field), values)
        };
        let (fields, columns): (Vec<_>, Vec<_>) = [
            column(
                "inline",
                ArrowDataType::Binary,
                7,
                Arc::new(BinaryArray::from(vec![None::<&[u8]>, None])),
            ),
            column(
                "checksum",
                ArrowDataType::Utf8,
                6,
                Arc::new(StringArray::from(vec![None::<&str>, None])),
            ),
            column(
                "content_type",
                ArrowDataType::Utf8,
                5,
                Arc::new(StringArray::from(vec![Some("image/png"), None])),
            ),
            column(
                "size",
                ArrowDataType::Int64,
                4,
                Arc::new(Int64Array::from(vec![Some(10), None])),
            ),
            column(
                "offset",
                ArrowDataType::Int64,
                3,
                Arc::new(Int64Array::from(vec![Some(4), None])),
            ),
            column(
                "uri",
                ArrowDataType::Utf8,
                2,
                Arc::new(StringArray::from(vec![Some("s3://b/a"), None])),
            ),
        ]
        .into_iter()
        .unzip();
        let fields: Vec<ArrowField> = fields.into_iter().map(|f| f.as_ref().clone()).collect();
        StructArray::try_new(
            fields.into(),
            columns,
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap()
    }

    /// Asserts that `file` has the kernel's `file` type and holds [`reversed_file`]'s values.
    fn assert_canonical(file: &StructArray) {
        let expected_type: ArrowDataType = (&DataType::file_type()).try_into_arrow().unwrap();
        assert_eq!(file.data_type(), &expected_type);
        let offset = file
            .column_by_name("offset")
            .unwrap()
            .as_primitive::<Int64Type>();
        let size = file
            .column_by_name("size")
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!((offset.value(0), size.value(0)), (4, 10));
        assert_eq!(file.column(0).as_string::<i32>().value(0), "s3://b/a");
        assert!(
            file.is_valid(0) && file.is_null(1),
            "the null value stays null"
        );
    }

    /// A `file` struct whose sub-fields are in another order and carry field ids comes back in the
    /// kernel's order, without the ids, with each value under its own name and nulls kept.
    #[test]
    fn test_apply_schema_to_file_matches_sub_fields_by_name() {
        let file = reversed_file();
        let schema = StructType::new_unchecked([StructField::nullable("f", DataType::file_type())]);
        let data = StructArray::from(vec![(
            Arc::new(ArrowField::new("f", file.data_type().clone(), true)),
            Arc::new(file) as ArrayRef,
        )]);

        let batch = apply_schema(&data, &DataType::Struct(Box::new(schema))).unwrap();

        assert_canonical(batch.column(0).as_struct());
    }

    /// The same holds for `file` values that are list elements.
    #[test]
    fn test_apply_schema_to_file_in_list() {
        let file = reversed_file();
        let list = ListArray::new(
            Arc::new(ArrowField::new("element", file.data_type().clone(), true)),
            OffsetBuffer::from_lengths([2]),
            Arc::new(file),
            None,
        );
        let schema = StructType::new_unchecked([StructField::nullable(
            "a",
            ArrayType::new(DataType::file_type(), true),
        )]);
        let data = StructArray::from(vec![(
            Arc::new(ArrowField::new("a", list.data_type().clone(), true)),
            Arc::new(list) as ArrayRef,
        )]);

        let batch = apply_schema(&data, &DataType::Struct(Box::new(schema))).unwrap();

        assert_canonical(batch.column(0).as_list::<i32>().values().as_struct());
    }

    /// Wraps `values` as the values of a one-row map column `m`, with one string key per value.
    fn map_column(values: ArrayRef, value_type: DataType) -> (StructArray, StructType) {
        let keys = StringArray::from_iter_values((0..values.len()).map(|i| i.to_string()));
        let entries = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("key", ArrowDataType::Utf8, false)),
                Arc::new(keys) as ArrayRef,
            ),
            (
                Arc::new(ArrowField::new("value", values.data_type().clone(), true)),
                values,
            ),
        ]);
        let map = MapArray::new(
            Arc::new(ArrowField::new(
                "key_value",
                ArrowDataType::Struct(entries.fields().clone()),
                false,
            )),
            OffsetBuffer::from_lengths([entries.len()]),
            entries,
            None,
            false,
        );
        let schema = StructType::new_unchecked([StructField::nullable(
            "m",
            MapType::new(DataType::STRING, value_type, true),
        )]);
        let data = StructArray::from(vec![(
            Arc::new(ArrowField::new("m", map.data_type().clone(), true)),
            Arc::new(map) as ArrayRef,
        )]);
        (data, schema)
    }

    /// The same holds for `file` values that are map values.
    #[test]
    fn test_apply_schema_to_file_in_map() {
        let (data, schema) = map_column(Arc::new(reversed_file()), DataType::file_type());

        let batch = apply_schema(&data, &DataType::Struct(Box::new(schema))).unwrap();

        assert_canonical(batch.column(0).as_map().values().as_struct());
    }

    /// The same holds for `file` values that are list elements in a map value.
    #[test]
    fn test_apply_schema_to_file_in_list_in_map() {
        let file = reversed_file();
        let list = ListArray::new(
            Arc::new(ArrowField::new("element", file.data_type().clone(), true)),
            OffsetBuffer::from_lengths([2]),
            Arc::new(file),
            None,
        );
        let (data, schema) = map_column(
            Arc::new(list),
            ArrayType::new(DataType::file_type(), true).into(),
        );

        let batch = apply_schema(&data, &DataType::Struct(Box::new(schema))).unwrap();

        let list = batch.column(0).as_map().values().as_list::<i32>();
        assert_canonical(list.values().as_struct());
    }
}
