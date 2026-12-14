//! Some utilities for working with arrow data types

pub(crate) mod apply_schema;
pub(crate) mod file_type_validation;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, LazyLock, OnceLock};

use chrono::{DateTime, Datelike, FixedOffset, Utc};
use delta_kernel_derive::internal_api;
use derive_more::Constructor;
use itertools::Itertools;
use tracing::{trace, warn};

use self::apply_schema::apply_schema_to_struct;
use self::file_type_validation::validate_file_values_for_read;
use crate::arrow::array::cast::AsArray;
use crate::arrow::array::{
    Array as ArrowArray, ArrayRef as ArrowArrayRef, GenericListArray, GenericListViewArray,
    MapArray, OffsetSizeTrait, PrimitiveArray, RecordBatch, StringArray, StructArray, make_array,
    new_empty_array, new_null_array,
};
use crate::arrow::buffer::NullBuffer;
use crate::arrow::compute::kernels::cast_utils::string_to_datetime;
use crate::arrow::compute::{CastOptions, cast_with_options, concat};
use crate::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef as ArrowFieldRef,
    Fields as ArrowFields, Int64Type, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use crate::arrow::json::writer::{LineDelimited, NullableEncoder, make_encoder};
use crate::arrow::json::{Encoder, EncoderFactory, EncoderOptions, ReaderBuilder, WriterBuilder};
use crate::engine::arrow_conversion::{TryFromKernel as _, TryIntoArrow as _};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::ensure_data_types::DataTypeCompat;
use crate::engine_data::FilteredEngineData;
use crate::parquet::arrow::arrow_reader::ArrowReaderMetadata;
use crate::parquet::arrow::arrow_writer::{ArrowWriter, ArrowWriterOptions};
use crate::parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ProjectionMask};
use crate::parquet::file::metadata::RowGroupMetaData;
use crate::parquet::schema::types::SchemaDescriptor;
use crate::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataColumnSpec, MetadataValue,
    PrimitiveType, Schema, SchemaRef, StructField, StructType, schema,
};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::require;
use crate::{EngineData, KernelError, KernelResult, KernelResultIterator};

macro_rules! prim_array_cmp {
    ( $left_arr: ident, $right_arr: ident, $(($data_ty: pat, $prim_ty: ty)),+ ) => {

        return match $left_arr.data_type() {
        $(
            $data_ty => {
                let prim_array = $left_arr.as_primitive_opt::<$prim_ty>()
                        .ok_or(KernelError::invalid_expression(
                            format!("Cannot cast to primitive array: {}", $left_arr.data_type()))
                        )?;
                    let list_array = $right_arr.as_list_opt::<i32>()
                        .ok_or(KernelError::invalid_expression(
                            format!("Cannot cast to list array: {}", $right_arr.data_type()))
                        )?;
                crate::arrow::compute::kernels::comparison::in_list(prim_array, list_array)
            }
        )+
            _ => Err(ArrowError::CastError(
                        format!("Bad Comparison between: {:?} and {:?}",
                            $left_arr.data_type(),
                            $right_arr.data_type())
                        )
                )
        }.map_err(KernelError::generic_err);
    };
}

pub(crate) use prim_array_cmp;

/// Rebuilds a variable-length Arrow list type with a replacement element field while preserving
/// its wrapper.
///
/// # Parameters
///
/// - `list_type`: The list type whose wrapper is preserved.
/// - `element`: The replacement element field.
///
/// # Returns
///
/// The corresponding list type containing `element`.
///
/// # Errors
///
/// Returns an error if `list_type` is not `List`, `LargeList`, `ListView`, or `LargeListView`.
pub(crate) fn list_type_with_element(
    list_type: &ArrowDataType,
    element: ArrowFieldRef,
) -> KernelResult<ArrowDataType> {
    match list_type {
        ArrowDataType::List(_) => Ok(ArrowDataType::List(element)),
        ArrowDataType::LargeList(_) => Ok(ArrowDataType::LargeList(element)),
        ArrowDataType::ListView(_) => Ok(ArrowDataType::ListView(element)),
        ArrowDataType::LargeListView(_) => Ok(ArrowDataType::LargeListView(element)),
        _ => Err(KernelError::internal_error(format!(
            "Expected a variable-length list type, got {list_type:?}."
        ))),
    }
}

type FieldIndex = usize;
type FlattenedRangeIterator<T> = std::iter::Flatten<std::vec::IntoIter<Range<T>>>;

/// contains information about a StructField matched to a parquet struct field
///
/// # Lifetime Parameters
/// * `'k` - The lifetime of the referenced kernel StructField
struct KernelFieldInfo<'k> {
    /// The index of the struct field in its parent struct
    parquet_index: FieldIndex,
    /// A reference to the struct field
    field: &'k StructField,
}

/// Contains a information about a parquet field and the matching `KernelFieldInfo` if one
/// exists. Parquet struct fields are matched to Kernel fields in [`match_parquet_fields`].
///
/// # Lifetime Parameters
/// * `'k` - The lifetime of the referenced kernel StructField
/// * `'p` - The lifetime of the referenced parquet ArrowField
struct MatchedParquetField<'p, 'k> {
    /// The index of the parquet field
    parquet_index: FieldIndex,
    /// A reference to the parquet field in the arrow schema
    parquet_field: &'p ArrowField,
    /// If present, this is a `KernelFieldInfo` belonging to a matching kernel `StructField`
    kernel_field_info: Option<KernelFieldInfo<'k>>,
}

/// Create a [`KernelError::Arrow`] with a backtrace from the given message.
#[internal_api]
pub(crate) fn make_arrow_error(s: impl Into<String>) -> KernelError {
    KernelError::Arrow(crate::arrow::error::ArrowError::InvalidArgumentError(
        s.into(),
    ))
    .with_backtrace()
}

/// Prepares to enumerate row indexes of rows in a parquet file, accounting for row group skipping.
#[internal_api]
pub(crate) struct RowIndexBuilder {
    row_group_row_index_ranges: Vec<Range<i64>>,
    row_group_ordinals: Option<Vec<usize>>,
}

impl RowIndexBuilder {
    #[internal_api]
    pub(crate) fn new(row_groups: &[RowGroupMetaData]) -> Self {
        let mut row_group_row_index_ranges = Vec::with_capacity(row_groups.len());
        let mut offset = 0;
        for row_group in row_groups {
            let num_rows = row_group.num_rows();
            row_group_row_index_ranges.push(offset..offset + num_rows);
            offset += num_rows;
        }
        Self {
            row_group_row_index_ranges,
            row_group_ordinals: None,
        }
    }

    /// Only produce row indexes for the row groups specified by the ordinals that survived row
    /// group skipping. The ordinals must be in 0..num_row_groups.
    #[internal_api]
    pub(crate) fn select_row_groups(&mut self, ordinals: &[usize]) {
        // NOTE: Don't apply the filtering until we actually build the iterator, because the
        // filtering is not idempotent and `with_row_groups` could be called more than once.
        self.row_group_ordinals = Some(ordinals.to_vec())
    }

    /// Build an iterator of row indexes, filtering out row groups that were skipped.
    ///
    /// # Errors
    ///
    /// Returns an error if there are duplicate or out of bounds row group ordinals.
    #[internal_api]
    pub(crate) fn build(self) -> KernelResult<FlattenedRangeIterator<i64>> {
        let starting_offsets = match self.row_group_ordinals {
            Some(ordinals) => {
                let mut seen_ordinals = HashSet::with_capacity(ordinals.len());
                ordinals
                    .iter()
                    .map(|&i| {
                        // We verify that there are no duplicate or out of bounds ordinals
                        if !seen_ordinals.insert(i) {
                            return Err(KernelError::generic("Found duplicate row group ordinal"));
                        }
                        // We have to clone here to avoid modifying the original vector in each
                        // iteration
                        self.row_group_row_index_ranges
                            .get(i)
                            .cloned()
                            .ok_or_else(|| {
                                KernelError::generic(format!(
                                    "Row group ordinal {i} is out of bounds"
                                ))
                            })
                    })
                    .try_collect()?
            }
            None => self.row_group_row_index_ranges,
        };
        Ok(starting_offsets.into_iter().flatten())
    }
}

/// Applies post-processing to data read from parquet files. This includes `reorder_struct_array` to
/// ensure schema compatibility, as well as `fix_nested_null_masks` to ensure that leaf columns have
/// accurate null masks that row visitors rely on for correctness.
/// `row_indexes` are passed through to `reorder_struct_array`.
/// `file_location` is used to populate file metadata columns if requested.
///
/// If `target_schema` is provided, rewrites the batch's schema wrappers to match the kernel
/// schema via `apply_schema_to_struct`. Specifically, at every nesting level (struct child, list
/// element, map key/value):
///
/// - field names are taken from the kernel schema (producer names are kept only for list element
///   and map key/value positions, where the kernel `ArrayType`/`MapType` is unnamed);
/// - field nullability is taken from the kernel schema;
/// - field metadata is replaced wholesale with kernel-derived metadata (translating
///   `parquet.field.id` to `PARQUET:field_id` and propagating kernel-only annotations such as
///   `delta.typeChanges`);
/// - if both the source and kernel fields carry a `PARQUET:field_id` and they disagree, the call
///   errors (defense against malformed inputs);
/// - top-level `RecordBatch::schema().metadata()` is not preserved (the rebuilt schema is created
///   via `ArrowSchema::new`).
///
/// **Type validation.** `apply_schema_to_struct` runs `ensure_data_types(.., Full)` at every
/// primitive leaf. On this path `reorder_struct_array` above has already resolved every
/// `DataTypeCompat::NeedsCast` into an actual `arrow::compute::cast`, so post-reorder leaf types
/// are `Identical` to the kernel target and the leaf cast is a no-op. Note that `apply_schema` has
/// other callers (the expression evaluator) with no such pre-cast step, so it resolves
/// `NeedsCast` itself rather than relying on this invariant.
///
/// **File values.** A non-null `file` value that the File type requires readers to reject fails
/// the read; `validate_file_values_for_read` in `file_type_validation.rs` lists the rules.
///
/// **Cost.** O(F) per batch where F is the total number of fields (including nested), plus O(R)
/// per `file` column for R rows. Row data (Arrow buffers, offsets, null buffers) is shared via
/// `Arc` and never copied.
#[internal_api]
pub(crate) fn fixup_parquet_read(
    batch: RecordBatch,
    requested_ordering: &[ReorderIndex],
    row_indexes: Option<&mut FlattenedRangeIterator<i64>>,
    file_location: Option<&str>,
    target_schema: Option<&SchemaRef>,
) -> KernelResult<ArrowEngineData> {
    let data = reorder_struct_array(batch.into(), requested_ordering, row_indexes, file_location)?;
    let data = fix_nested_null_masks(data);
    let data = if let Some(schema) = target_schema {
        let data = apply_schema_to_struct(&data, schema)?;
        validate_file_values_for_read(&data, schema)?;
        data
    } else {
        data
    };
    Ok(data.into())
}

/// Fails if a `file` value in `batch` is invalid for a writer to write: it breaks a rule reads
/// apply (see [`fixup_parquet_read`]), its `uri` breaks the URI resolution rules, or it has a
/// malformed `checksum`, so a writer never writes a data file that readers reject. Columns are
/// matched to `kernel_schema` by name, and a `file` column missing from `batch` is an error.
#[internal_api]
pub(crate) fn validate_file_values_for_write(
    batch: &RecordBatch,
    kernel_schema: &StructType,
) -> KernelResult<()> {
    file_type_validation::validate_file_values_for_write(&batch.clone().into(), kernel_schema)
}

/*
* The code below implements proper pruning of columns when reading parquet, reordering of columns to
* match the specified schema, and insertion of null columns if the requested schema includes a
* nullable column that isn't included in the parquet file.
*
* At a high level there are three schemas/concepts to worry about:
*  - The parquet file's physical schema (= the columns that are actually available), called
*    "parquet_schema" below
*  - The requested logical schema from the engine (= the columns we actually want), called
*    "requested_schema" below
*  - The Read schema (and intersection of 1. and 2., in logical schema order). This is never
*    materialized, but is useful to be able to refer to here
*  - A `ProjectionMask` that goes to the parquet reader which specifies which subset of columns from
*    the file schema to actually read. (See "Example" below)
*
* In other words, the ProjectionMask is the intersection of the parquet schema and logical schema,
* and then mapped to indices in the parquet file. Columns unique to the file schema need to be
* masked out (= ignored), while columns unique to the logical schema need to be backfilled with
* nulls.
*
* We also have to worry about field ordering differences between the read schema and logical
* schema. We represent any reordering needed as a tree. Each level of the tree is a vec of
* `ReorderIndex`s. Each element's index represents a column that will be in the read parquet data
* (as an arrow StructArray) at that level and index. The `ReorderIndex::index` field of the element
* is the position that the column should appear in the final output.

* The algorithm has two parts, handled by [`parquet_read_plan`] and
* `reorder_struct_array` respectively.

* [`parquet_read_plan`] matches the requested schema against the file's Arrow logical schema to
* produce a [`ReorderIndex`] tree for post-decode fixup and an optional parquet [`ProjectionMask`]
* when column pruning applies. Internally this walks the file schema to collect physical leaf ordinals
* and reorder steps:
* 1. Loop over each field in the file Arrow schema, tracking physical leaf columns seen so far
* 2. If a requested field matches, push the leaf ordinal onto the mask index list
* 3. Push a [`ReorderIndex`] for output position and any transform (cast, missing column, etc.)
* 4. For nested struct/map/list fields, recurse into children
*
* `reorder_struct_array` handles reordering and data transforms:
* 1. First check if we need to do any transformations (see doc comment for
*    `ordering_needs_transform`)
* 2. If nothing is required we're done (return); otherwise:
* 3. Create a Vec[None, ..., None] of placeholders that will hold the correctly ordered columns
* 4. Deconstruct the existing struct array and then loop over the `ReorderIndex` list
* 5. Use the `ReorderIndex::index` value to put the column at the correct location
* 6. Additionally, if `ReorderIndex::transform` is not `Identity`, then if it is:
*      - `Cast`: cast the column to the specified type
*      - `Missing`: put a column of `null` at the correct location
*      - `Nested([child_order])` and the data is a `StructArray`: recursively call
*         `reorder_struct_array` on the column with `child_order` to correctly ordered the child
*         array
*      - `Nested` and the data is a `List<StructArray>`: get the inner struct array out of the list,
*         reorder it recursively as above, rebuild the list, and the put the column at the correct
*         location
*      - `Nested` and the data is a `Map`. We expect the child order to contain two elements. The
*         first specifies any needed reordering in the keys (i.e. if the key contains a struct),
*         and the second any reordering needed in the values.
*
* Example:
* The parquet crate `ProjectionMask::leaves` method only considers leaf columns -- a "flat" schema --
* so a struct column is purely a schema level thing and doesn't "count" wrt. column indices.
*
* So if we have the following file physical schema:
*
*  a
*    d
*    x
*  b
*    y
*      z
*    e
*    f
*  c
*
* and a logical requested schema of:
*
*  b
*    f
*    e
*  a
*    x
*  c
*
* The reorder tree is:
* [
*   // col a is at position 0 in the struct array, and should be moved to position 1
*   { index: 1, Nested([{ index: 0 }]) },
*   // col b is at position 1 in the struct array, and should be moved to position 0
*   //   also, the inner struct array needs to be reordered to swap 'f' and 'e'
*   { index: 0, Nested([{ index: 1 }, {index: 0}]) },
*   // col c is at position 2 in the struct array, and should stay there
*   { index: 2 }
* ]
*
* The mask is [1, 3, 4, 5] because a, b, and y don't contribute to the column indices.
* [`parquet_read_plan`] returns `(reorder_tree, Some(mask))`; the mask is `None` when every file
* leaf is selected.
*/

/// Reordering is specified as a tree. Each level is a vec of `ReorderIndex`s. Each element's
/// position represents a column that will be in the read parquet data at that level and
/// position. The `index` of the element is the position that the column should appear in the final
/// output. The `transform` indicates what, if any, transforms are needed. See the docs for
/// [`ReorderIndexTransform`] for the meaning.
#[derive(Debug, PartialEq, Constructor)]
#[internal_api]
pub(crate) struct ReorderIndex {
    pub index: usize,
    transform: ReorderIndexTransform,
}

#[derive(Debug, PartialEq)]
#[internal_api]
pub(crate) enum ReorderIndexTransform {
    /// Cast the input column to the contained Arrow type.
    Cast(ArrowDataType),
    /// Used for struct/list/map. Potentially transform child fields using contained reordering
    Nested(Vec<ReorderIndex>),
    /// No work needed to transform this data
    Identity,
    /// Data is missing, fill in with a null column
    Missing(ArrowFieldRef),
    /// Row index column requested, compute it
    RowIndex(ArrowFieldRef),
    /// File path column requested, populate with file path
    FilePath(ArrowFieldRef),
}

impl ReorderIndex {
    fn cast(index: usize, target: ArrowDataType) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::Cast(target))
    }

    fn nested(index: usize, children: Vec<ReorderIndex>) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::Nested(children))
    }

    fn identity(index: usize) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::Identity)
    }

    fn missing(index: usize, field: ArrowFieldRef) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::Missing(field))
    }

    fn row_index(index: usize, field: ArrowFieldRef) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::RowIndex(field))
    }

    fn file_path(index: usize, field: ArrowFieldRef) -> Self {
        ReorderIndex::new(index, ReorderIndexTransform::FilePath(field))
    }

    /// Check if this reordering requires a transformation anywhere. See comment below on
    /// [`ordering_needs_transform`] to understand why this is needed.
    fn needs_transform(&self) -> bool {
        match self.transform {
            // if we're casting, inserting null, or generating row index/file path, we need to
            // transform
            ReorderIndexTransform::Cast(_)
            | ReorderIndexTransform::Missing(_)
            | ReorderIndexTransform::RowIndex(_)
            | ReorderIndexTransform::FilePath(_) => true,
            // if our nested ordering needs a transform, we need a transform
            ReorderIndexTransform::Nested(ref children) => ordering_needs_transform(children),
            // no transform needed
            ReorderIndexTransform::Identity => false,
        }
    }
}

// count the number of physical columns, including nested ones in an `ArrowField`
fn count_cols(field: &ArrowField) -> usize {
    _count_cols(field.data_type())
}

fn _count_cols(dt: &ArrowDataType) -> usize {
    match dt {
        ArrowDataType::Struct(fields) => fields.iter().map(|f| count_cols(f)).sum(),
        ArrowDataType::Union(fields, _) => fields.iter().map(|(_, f)| count_cols(f)).sum(),
        ArrowDataType::List(field)
        | ArrowDataType::LargeList(field)
        | ArrowDataType::FixedSizeList(field, _)
        | ArrowDataType::Map(field, _) => count_cols(field),
        ArrowDataType::Dictionary(_, value_field) => _count_cols(value_field.as_ref()),
        _ => 1, // other types are "real" fields, so count
    }
}

/// Validate that a given field in a parquet file which is presumed to represent data of the
/// `VARIANT` type is represented as `STRUCT<metadata: BINARY, value: BINARY>`. This is to make
/// sure that the default engine does not try to read shredded Variants, which it currently does
/// not support.
fn validate_parquet_variant(field: &ArrowField) -> KernelResult<()> {
    fn variant_parquet_error(field_name: &String) -> KernelError {
        KernelError::Generic(format!(
            "The field {field_name} presumed to be of Variant type might be \
            shredded in the parquet file. The default engine does not support \
            shredded reads yet."
        ))
    }
    match field.data_type() {
        ArrowDataType::Struct(fields) => {
            if fields.len() != 2 {
                return Err(variant_parquet_error(field.name()));
            }
            if !matches!(
                (fields[0].name().as_str(), fields[1].name().as_str()),
                ("value", "metadata") | ("metadata", "value")
            ) {
                return Err(variant_parquet_error(field.name()));
            }
            Ok(())
        }
        _ => Err(variant_parquet_error(field.name())),
    }
}

/// helper function, does the same as `get_requested_indices` but at an offset. used to recurse into
/// structs, lists, and maps. `parquet_offset` is how many parquet fields exist before processing
/// this potentially nested schema. returns the number of parquet fields in `fields` (regardless of
/// if they are selected or not) and reordering information for the requested fields.
fn get_indices(
    start_parquet_offset: usize,
    requested_schema: &Schema,
    fields: &ArrowFields,
    mask_indices: &mut Vec<usize>,
) -> KernelResult<(usize, Vec<ReorderIndex>)> {
    let mut found_fields = HashSet::with_capacity(requested_schema.num_fields());
    let mut reorder_indices = Vec::with_capacity(requested_schema.num_fields());
    // Missing entries for structs found in parquet but with no selected leaves. These must
    // be appended after all input-consuming entries (Identity/Nested/Cast) because
    // `reorder_struct_array` uses vec position as the index into the parquet reader output.
    let mut deferred_missing = Vec::new();
    let mut parquet_offset = start_parquet_offset;
    // for each field, get its position in the parquet (via enumerate), a reference to the arrow
    // field, and info about where it appears in the requested_schema, or None if the field is not
    // requested
    let matched_parquet_fields = match_parquet_fields(requested_schema, fields);
    for MatchedParquetField {
        parquet_index,
        parquet_field: field,
        kernel_field_info,
    } in matched_parquet_fields
    {
        trace!(
            "Getting indices for field {} with offset {parquet_offset}, with index {parquet_index}",
            field.name()
        );
        if let Some(KernelFieldInfo {
            parquet_index: index,
            field: requested_field,
            ..
        }) = kernel_field_info
        {
            let requested_type = requested_field.data_type().physical_type();
            // If the field is a variant, make sure the parquet schema matches the unshredded
            // variant representation. This is to ensure that shredded reads are not
            // performed.
            if requested_type == &DataType::unshredded_variant() {
                validate_parquet_variant(field)?;
            }
            match field.data_type() {
                ArrowDataType::Struct(fields) => {
                    if let DataType::Struct(requested_schema)
                    | DataType::Variant(requested_schema)
                    | DataType::File(requested_schema) = requested_type
                    {
                        let mask_before = mask_indices.len();
                        let (parquet_advance, children) = get_indices(
                            parquet_index + parquet_offset,
                            requested_schema.as_ref(),
                            fields,
                            mask_indices,
                        )?;
                        // advance the number of parquet fields, but subtract 1 because the
                        // struct will be counted by the `enumerate` call but doesn't count as
                        // an actual index. Use saturating_sub to handle empty structs (0 fields).
                        parquet_offset += parquet_advance.saturating_sub(1);
                        // If no leaf columns were selected (mask unchanged), the parquet
                        // reader will omit this struct entirely. We cannot create a Nested
                        // entry because it would index into a column that doesn't exist.
                        // The recursive call is still needed for the correct
                        // `parquet_advance` value.
                        found_fields.insert(requested_field.name());
                        if mask_indices.len() > mask_before {
                            reorder_indices.push(ReorderIndex::nested(index, children));
                        } else {
                            // The recursive call resolved all children (as nullable/missing
                            // or the struct is empty), but no parquet leaves were selected.
                            // Defer the Missing entry so it appears after all entries that
                            // consume parquet input columns.
                            debug_assert_eq!(children.len(), requested_schema.num_fields());
                            deferred_missing.push(ReorderIndex::missing(
                                index,
                                Arc::new(requested_field.try_into_arrow()?),
                            ));
                        }
                    } else {
                        return Err(KernelError::unexpected_column_type(field.name()));
                    }
                }
                ArrowDataType::List(list_field)
                | ArrowDataType::LargeList(list_field)
                | ArrowDataType::ListView(list_field)
                | ArrowDataType::LargeListView(list_field) => {
                    // we just want to transparently recurse into lists, need to transform the
                    // kernel list data type into a schema
                    if let DataType::Array(array_type) = requested_type {
                        let requested_schema = schema! {
                            (StructField::new(
                                list_field.name().clone(), // so we find it in the inner call
                                array_type.element_type.clone(),
                                array_type.contains_null,
                            )),
                        };
                        let mask_before = mask_indices.len();
                        let (parquet_advance, mut children) = get_indices(
                            parquet_index + parquet_offset,
                            &requested_schema,
                            &[list_field.clone()].into(),
                            mask_indices,
                        )?;
                        // see comment above in struct match arm
                        parquet_offset += parquet_advance - 1;
                        found_fields.insert(requested_field.name());
                        if mask_indices.len() <= mask_before {
                            // No leaves selected inside this list. Defer a Missing entry.
                            deferred_missing.push(ReorderIndex::missing(
                                index,
                                Arc::new(requested_field.try_into_arrow()?),
                            ));
                        } else if children.len() != 1 {
                            return Err(KernelError::generic(
                                "List call should not have generated more than one reorder index",
                            ));
                        } else {
                            // safety, checked that we have 1 element
                            let mut child = children.swap_remove(0);
                            if let ReorderIndexTransform::Cast(element_target) = &child.transform {
                                // The recursive plan targets the element type, but this reorder
                                // entry consumes the outer list column. Cast the complete list so
                                // Arrow applies the element conversion recursively while retaining
                                // the physical list wrapper at each nesting level.
                                let target_field: ArrowField = requested_field.try_into_arrow()?;
                                let ArrowDataType::List(target_element_field) =
                                    target_field.data_type()
                                else {
                                    return Err(KernelError::internal_error(
                                        "Kernel array converted to a non-list Arrow type.",
                                    ));
                                };
                                let target_element_field = Arc::new(
                                    target_element_field
                                        .as_ref()
                                        .clone()
                                        .with_data_type(element_target.clone()),
                                );
                                let target = list_type_with_element(
                                    field.data_type(),
                                    target_element_field,
                                )?;
                                child.transform = ReorderIndexTransform::Cast(target);
                            }
                            // the index is wrong, as it's the index from the inner schema.
                            // Adjust it to be our index
                            child.index = index;
                            reorder_indices.push(child);
                        }
                    } else {
                        return Err(KernelError::unexpected_column_type(list_field.name()));
                    }
                }
                ArrowDataType::Map(key_val_field, _) => {
                    match (key_val_field.data_type(), requested_type) {
                        (ArrowDataType::Struct(inner_fields), DataType::Map(map_type)) => {
                            let mut key_val_names =
                                inner_fields.iter().map(|f| f.name().to_string());
                            let key_name = key_val_names.next().ok_or_else(|| {
                                KernelError::generic("map fields didn't include a key col")
                            })?;
                            let val_name = key_val_names.next().ok_or_else(|| {
                                KernelError::generic("map fields didn't include a val col")
                            })?;
                            if key_val_names.next().is_some() {
                                return Err(KernelError::generic(
                                    "map fields had more than 2 members",
                                ));
                            }
                            let inner_schema = map_type.as_struct_schema(key_name, val_name);
                            let mask_before = mask_indices.len();
                            let (parquet_advance, mut children) = get_indices(
                                parquet_index + parquet_offset,
                                &inner_schema,
                                inner_fields,
                                mask_indices,
                            )?;

                            // advance the number of parquet fields, but subtract 1 because the
                            // map will be counted by the `enumerate` call but doesn't count as
                            // an actual index.
                            parquet_offset += parquet_advance - 1;
                            found_fields.insert(requested_field.name());
                            if mask_indices.len() <= mask_before {
                                // No leaves selected inside this map. Defer a Missing entry.
                                deferred_missing.push(ReorderIndex::missing(
                                    index,
                                    Arc::new(requested_field.try_into_arrow()?),
                                ));
                            } else if children.len() != 2 {
                                return Err(KernelError::generic(
                                    "Map call should have generated exactly two reorder indices",
                                ));
                            } else {
                                // vec indexing is safe, we checked len above
                                let mut num_identity_transforms = 0;
                                if !children[0].needs_transform() {
                                    children[0] = ReorderIndex::identity(0);
                                    num_identity_transforms += 1;
                                }
                                if !children[1].needs_transform() {
                                    children[1] = ReorderIndex::identity(1);
                                    num_identity_transforms += 1;
                                }
                                let transform = match num_identity_transforms {
                                    2 => ReorderIndex::identity(index),
                                    _ => ReorderIndex::nested(index, children),
                                };
                                reorder_indices.push(transform);
                            }
                        }
                        _ => {
                            return Err(KernelError::unexpected_column_type(field.name()));
                        }
                    }
                }
                _ => {
                    // We don't care about matching on nullability or metadata here. These can
                    // differ between the delta schema and the parquet schema without causing
                    // issues in reading the data. We fix them up in expression evaluation later.
                    match super::ensure_data_types::ensure_data_types(
                        &requested_field.data_type,
                        field.data_type(),
                        super::ensure_data_types::ValidationMode::TypesAndNames,
                    )? {
                        DataTypeCompat::Identical => {
                            reorder_indices.push(ReorderIndex::identity(index))
                        }
                        DataTypeCompat::NeedsCast(target) => {
                            reorder_indices.push(ReorderIndex::cast(index, target))
                        }
                        DataTypeCompat::Nested => {
                            return Err(KernelError::internal_error(
                                "Comparing nested types in get_indices",
                            ));
                        }
                    }
                    found_fields.insert(requested_field.name());
                    mask_indices.push(parquet_offset + parquet_index);
                }
            }
        } else {
            // We're NOT selecting this field, but we still need to track how many leaf columns we
            // skipped over
            trace!("Skipping over un-selected field: {}", field.name());
            // offset by number of inner fields. subtract one, because the enumerate still
            // counts this logical "parent" field
            parquet_offset += count_cols(field).saturating_sub(1);
        }
    }

    // Append deferred Missing entries after all input-consuming entries from the main loop.
    reorder_indices.extend(deferred_missing);

    if found_fields.len() != requested_schema.num_fields() {
        // some fields are missing, but they might be nullable or metadata columns, need to insert
        // them into the reorder_indices
        for (requested_position, field) in requested_schema.fields().enumerate() {
            if !found_fields.contains(field.name()) {
                match field.get_metadata_column_spec() {
                    Some(MetadataColumnSpec::RowIndex) => {
                        trace!("Inserting a row index column: {}", field.name());
                        reorder_indices.push(ReorderIndex::row_index(
                            requested_position,
                            Arc::new(field.try_into_arrow()?),
                        ));
                    }
                    Some(MetadataColumnSpec::FilePath) => {
                        trace!("Inserting a file path column: {}", field.name());
                        reorder_indices.push(ReorderIndex::file_path(
                            requested_position,
                            Arc::new(field.try_into_arrow()?),
                        ));
                    }
                    Some(metadata_spec) => {
                        return Err(KernelError::Generic(format!(
                            "Metadata column {metadata_spec:?} is not supported by the default parquet reader"
                        )));
                    }
                    None if field.nullable => {
                        trace!("Inserting missing and nullable field: {}", field.name());
                        reorder_indices.push(ReorderIndex::missing(
                            requested_position,
                            Arc::new(field.try_into_arrow()?),
                        ));
                    }
                    None => {
                        return Err(KernelError::Generic(format!(
                            "Requested field not found in parquet schema, and field is not nullable: {}",
                            field.name()
                        )));
                    }
                }
            }
        }
    }
    Ok((
        parquet_offset + fields.len() - start_parquet_offset,
        reorder_indices,
    ))
}

/// Constructs an iterator where each parquet Field in `fields` is matched
/// with a a kernel `KernelFieldInfo` representing a StructField.
///
/// The iterator returned has a [`MatchedParquetField`] for each element in `parquet_fields`.
fn match_parquet_fields<'k, 'p>(
    kernel_schema: &'k StructType,
    parquet_fields: &'p ArrowFields,
) -> impl Iterator<Item = MatchedParquetField<'p, 'k>> {
    type FieldId = i64;

    // Lazily construct a map from the field id to its StructField name.
    let field_id_to_name: OnceLock<HashMap<FieldId, &String>> = OnceLock::new();
    let init_field_map = || {
        kernel_schema
            .fields()
            .filter_map(
                |field| match field.get_config_value(&ColumnMetadataKey::ParquetFieldId) {
                    Some(MetadataValue::Number(fid)) => Some((*fid, field.name())),
                    _ => None,
                },
            )
            .collect()
    };

    parquet_fields
        .iter()
        .enumerate()
        // move is used to take ownership of the `get_matching_kernel_field` closure so that the
        // iterator can be returned
        .map(move |(parquet_index, parquet_field)| {
            // Get the parquet field id
            let parquet_field_id = parquet_field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .and_then(|x| x.parse::<FieldId>().ok());

            // Get kernel field name by parquet field id if present. Otherwise fallback to using
            // parquet name.
            let field_name = parquet_field_id
                .and_then(|field_id| {
                    // If the fid to name map hasn't been initialized, construct it and get the
                    // field name
                    field_id_to_name
                        .get_or_init(init_field_map)
                        .get(&field_id)
                        .copied()
                })
                .unwrap_or_else(|| parquet_field.name());

            // Map the parquet ArrowField to the matching kernel KernelFieldInfo if present.
            let kernel_field_info =
                kernel_schema
                    .field_with_index(field_name)
                    .and_then(|(idx, field)| {
                        (!field.is_metadata_column()).then_some(KernelFieldInfo {
                            parquet_index: idx,
                            field,
                        })
                    });

            MatchedParquetField {
                parquet_index,
                parquet_field,
                kernel_field_info,
            }
        })
}

/// Produce parquet column projection and post-decode reordering for a file read.
///
/// Returns `(reorder_indices, mask)` where `mask` is `None` when every file leaf is selected.
/// Uses [`ArrowReaderMetadata::schema`] for logical column matching and
/// [`ArrowReaderMetadata::parquet_schema`] for the physical [`ProjectionMask`].
#[internal_api]
pub(crate) fn parquet_read_plan(
    requested_schema: &SchemaRef,
    file_metadata: &ArrowReaderMetadata,
) -> KernelResult<(Vec<ReorderIndex>, Option<ProjectionMask>)> {
    let (indices, reorder) = get_requested_indices(requested_schema, file_metadata.schema())?;
    let mask = generate_mask(file_metadata.parquet_schema(), &indices);
    Ok((reorder, mask))
}

fn get_requested_indices(
    requested_schema: &SchemaRef,
    file_arrow_schema: &ArrowSchemaRef,
) -> KernelResult<(Vec<usize>, Vec<ReorderIndex>)> {
    let mut mask_indices = vec![];
    let (_, reorder_indexes) = get_indices(
        0,
        requested_schema,
        file_arrow_schema.fields(),
        &mut mask_indices,
    )?;
    Ok((mask_indices, reorder_indexes))
}

fn generate_mask(
    file_parquet_schema: &SchemaDescriptor,
    indices: &[usize],
) -> Option<ProjectionMask> {
    (indices.len() != file_parquet_schema.num_columns())
        .then(|| ProjectionMask::leaves(file_parquet_schema, indices.to_owned()))
}

/// Check if an ordering requires transforming the data in any way. This is true if the indices are
/// NOT in ascending order (so we have to reorder things), or if we need to do any transformation on
/// the data read from parquet. We check the ordering here, and also call
/// `ReorderIndex::needs_transform` on each element to check for other transforms, and to check
/// `Nested` variants recursively.
fn ordering_needs_transform(requested_ordering: &[ReorderIndex]) -> bool {
    if requested_ordering.is_empty() {
        return false;
    }
    // we have >=1 element. check that the first element doesn't need a transform
    if requested_ordering[0].needs_transform() {
        return true;
    }
    // Check for all elements if we need a transform. This is true if any elements are not in order
    // (i.e. element[i].index < element[i+1].index), or any element needs a transform
    requested_ordering
        .array_windows()
        .any(|[a, b]| a.index >= b.index || b.needs_transform())
}

/// Check if an ordering requires row index computation.
///
/// The function only checks if a RowIndex transform is present at the top-level, since metadata
/// columns are not allowed to be nested.
#[internal_api]
pub(crate) fn ordering_needs_row_indexes(requested_ordering: &[ReorderIndex]) -> bool {
    requested_ordering
        .iter()
        .any(|reorder_index| matches!(&reorder_index.transform, ReorderIndexTransform::RowIndex(_)))
}

// we use this as a placeholder for an array and its associated field. We can fill in a Vec of None
// of this type and then set elements of the Vec to Some(FieldArrayOpt) for each column
type FieldArrayOpt = Option<(Arc<ArrowField>, Arc<dyn ArrowArray>)>;

/// Creates an array for a missing field. For non-nullable structs, produces a non-null struct
/// (no null buffer) with recursively missing children, preserving the non-null constraint at
/// every level. For all other types (or nullable structs), produces an all-null array.
fn new_missing_array(field: &ArrowField, num_rows: usize) -> Arc<dyn ArrowArray> {
    match (field.is_nullable(), field.data_type()) {
        (false, ArrowDataType::Struct(child_fields)) => {
            let child_arrays: Vec<Arc<dyn ArrowArray>> = child_fields
                .iter()
                .map(|f| new_missing_array(f, num_rows))
                .collect();
            Arc::new(StructArray::new(child_fields.clone(), child_arrays, None))
        }
        _ => new_null_array(field.data_type(), num_rows),
    }
}

/// Reorder a RecordBatch to match `requested_ordering`. For each non-zero value in
/// `requested_ordering`, the column at that index will be added in order to the returned batch.
///
/// If the requested ordering contains a [`ReorderIndexTransform::RowIndex`], `row_indexes`
/// must not be `None` to append a row index column to the output.
/// If the requested ordering contains a [`ReorderIndexTransform::FilePath`], `file_location`
/// must not be `None` to append a file path column to the output.
pub(crate) fn reorder_struct_array(
    input_data: StructArray,
    requested_ordering: &[ReorderIndex],
    mut row_indexes: Option<&mut FlattenedRangeIterator<i64>>,
    file_location: Option<&str>,
) -> KernelResult<StructArray> {
    trace!("Reordering {input_data:?} with ordering: {requested_ordering:?}");
    if !ordering_needs_transform(requested_ordering) {
        // indices is already sorted, meaning we requested in the order that the columns were
        // stored in the parquet
        Ok(input_data)
    } else {
        // requested an order different from the parquet, reorder
        trace!("Have requested reorder {requested_ordering:#?} on {input_data:?}");
        let num_rows = input_data.len();
        let num_cols = requested_ordering.len();
        let (input_fields, input_cols, null_buffer) = input_data.into_parts();
        let mut final_fields_cols: Vec<FieldArrayOpt> = vec![None; num_cols];
        for (parquet_position, reorder_index) in requested_ordering.iter().enumerate() {
            // for each item, reorder_index.index() tells us where to put it, and its position in
            // requested_ordering tells us where it is in the parquet data
            match &reorder_index.transform {
                ReorderIndexTransform::Cast(target) => {
                    let col = input_cols[parquet_position].as_ref();
                    let col = Arc::new(crate::arrow::compute::cast(col, target)?);
                    let new_field = Arc::new(
                        input_fields[parquet_position]
                            .as_ref()
                            .clone()
                            .with_data_type(col.data_type().clone()),
                    );
                    final_fields_cols[reorder_index.index] = Some((new_field, col));
                }
                ReorderIndexTransform::Nested(children) => {
                    let field = &input_fields[parquet_position];
                    match input_cols[parquet_position].data_type() {
                        ArrowDataType::Struct(_) => {
                            let struct_array = input_cols[parquet_position].as_struct().clone();
                            let result_array = Arc::new(reorder_struct_array(
                                struct_array,
                                children,
                                None, /* Nested structures don't need row indexes since metadata
                                       * columns can't be nested */
                                None, /* No file_location passed since metadata columns can't be
                                       * nested */
                            )?);
                            // create the new field specifying the correct order for the struct
                            let new_field = Arc::new(ArrowField::new_struct(
                                field.name(),
                                result_array.fields().clone(),
                                field.is_nullable(),
                            ));
                            final_fields_cols[reorder_index.index] =
                                Some((new_field, result_array));
                        }
                        ArrowDataType::List(_) => {
                            let list_array = input_cols[parquet_position].as_list::<i32>().clone();
                            final_fields_cols[reorder_index.index] = reorder_list(
                                list_array,
                                field.name(),
                                field.is_nullable(),
                                children,
                            )?;
                        }
                        ArrowDataType::LargeList(_) => {
                            let list_array = input_cols[parquet_position].as_list::<i64>().clone();
                            final_fields_cols[reorder_index.index] = reorder_list(
                                list_array,
                                field.name(),
                                field.is_nullable(),
                                children,
                            )?;
                        }
                        ArrowDataType::ListView(_) => {
                            let list_view_array =
                                input_cols[parquet_position].as_list_view::<i32>().clone();
                            final_fields_cols[reorder_index.index] = reorder_list_view(
                                list_view_array,
                                field.name(),
                                field.is_nullable(),
                                children,
                            )?;
                        }
                        ArrowDataType::LargeListView(_) => {
                            let list_view_array =
                                input_cols[parquet_position].as_list_view::<i64>().clone();
                            final_fields_cols[reorder_index.index] = reorder_list_view(
                                list_view_array,
                                field.name(),
                                field.is_nullable(),
                                children,
                            )?;
                        }
                        ArrowDataType::Map(_, _) => {
                            let map_array = input_cols[parquet_position].as_map().clone();
                            final_fields_cols[reorder_index.index] =
                                reorder_map(map_array, field.name(), children)?;
                        }
                        _ => {
                            return Err(KernelError::internal_error(
                                "Nested reorder can only apply to struct/list/list view/map.",
                            ));
                        }
                    }
                }
                ReorderIndexTransform::Identity => {
                    final_fields_cols[reorder_index.index] = Some((
                        input_fields[parquet_position].clone(), // cheap Arc clone
                        input_cols[parquet_position].clone(),   // cheap Arc clone
                    ));
                }
                ReorderIndexTransform::Missing(field) => {
                    let array = new_missing_array(field, num_rows);
                    final_fields_cols[reorder_index.index] = Some((field.clone(), array));
                }
                ReorderIndexTransform::RowIndex(field) => {
                    let Some(ref mut row_index_iter) = row_indexes else {
                        return Err(KernelError::generic(
                            "Row index column requested but row index iterator not provided",
                        ));
                    };
                    let row_index_array: PrimitiveArray<Int64Type> =
                        row_index_iter.take(num_rows).collect();
                    require!(
                        row_index_array.len() == num_rows,
                        KernelError::internal_error(
                            "Row index iterator exhausted before reaching the end of the file"
                        )
                    );
                    final_fields_cols[reorder_index.index] =
                        Some((Arc::clone(field), Arc::new(row_index_array)));
                }
                ReorderIndexTransform::FilePath(field) => {
                    let Some(file_path) = file_location else {
                        return Err(KernelError::generic(
                            "File path column requested but file location not provided",
                        ));
                    };
                    let file_path_array = StringArray::from(vec![file_path; num_rows]);
                    final_fields_cols[reorder_index.index] =
                        Some((Arc::clone(field), Arc::new(file_path_array)));
                }
            }
        }
        let num_cols = final_fields_cols.len();
        let (field_vec, reordered_columns): (Vec<Arc<ArrowField>>, _) =
            final_fields_cols.into_iter().flatten().unzip();
        if field_vec.len() != num_cols {
            Err(KernelError::internal_error(
                "Found a None in final_fields_cols.",
            ))
        } else {
            Ok(StructArray::try_new(
                field_vec.into(),
                reordered_columns,
                null_buffer,
            )?)
        }
    }
}

fn reorder_list<O: OffsetSizeTrait>(
    list_array: GenericListArray<O>,
    input_field_name: &str,
    list_nullable: bool,
    children: &[ReorderIndex],
) -> KernelResult<FieldArrayOpt> {
    let (values_field, offset_buffer, values, null_buf) = list_array.into_parts();
    let (new_values_field, values) = reorder_list_struct_fields(values_field, values, children)?;
    let list = Arc::new(GenericListArray::try_new(
        new_values_field,
        offset_buffer,
        values,
        null_buf,
    )?);
    // Take the field's type from the rebuilt array so a LargeList isn't forced to List.
    let new_field = Arc::new(ArrowField::new(
        input_field_name,
        list.data_type().clone(),
        list_nullable,
    ));
    Ok(Some((new_field, list)))
}

fn reorder_list_view<O: OffsetSizeTrait>(
    list_view_array: GenericListViewArray<O>,
    input_field_name: &str,
    list_nullable: bool,
    children: &[ReorderIndex],
) -> KernelResult<FieldArrayOpt> {
    let (values_field, offsets, sizes, values, null_buf) = list_view_array.into_parts();
    let (new_values_field, values) = reorder_list_struct_fields(values_field, values, children)?;
    let list_view = Arc::new(GenericListViewArray::try_new(
        new_values_field,
        offsets,
        sizes,
        values,
        null_buf,
    )?);
    // Take the field's type from the rebuilt array so a LargeListView isn't forced to ListView.
    let new_field = Arc::new(ArrowField::new(
        input_field_name,
        list_view.data_type().clone(),
        list_nullable,
    ));
    Ok(Some((new_field, list_view)))
}

/// Reorders the struct fields within the values of a list or list-view column.
///
/// The element field keeps its name, declared nullability, and metadata; only its data type is
/// replaced with the reordered struct.
fn reorder_list_struct_fields(
    values_field: Arc<ArrowField>,
    values: Arc<dyn ArrowArray>,
    children: &[ReorderIndex],
) -> KernelResult<(Arc<ArrowField>, Arc<dyn ArrowArray>)> {
    let Some(struct_array) = values.as_struct_opt() else {
        return Err(KernelError::internal_error(
            "Nested reorder of list should have had struct child.",
        ));
    };
    let values = Arc::new(reorder_struct_array(
        struct_array.clone(),
        children,
        None, /* Nested structures don't need row indexes since metadata columns can't be nested */
        None, // No file_location passed since metadata columns can't be nested
    )?);
    let new_values_field = Arc::new(
        values_field
            .as_ref()
            .clone()
            .with_data_type(values.data_type().clone()),
    );
    Ok((new_values_field, values))
}

fn reorder_map(
    map_array: MapArray,
    input_field_name: &str,
    children: &[ReorderIndex],
) -> KernelResult<FieldArrayOpt> {
    let (map_field, offset_buffer, struct_array, null_buf, ordered) = map_array.into_parts();
    let result_array = reorder_struct_array(
        struct_array,
        children,
        None, // Nested structures don't need row indexes since metadata columns can't be nested
        None, // No file_location passed since metadata columns can't be nested
    )?;
    let result_fields = result_array.fields();
    let new_map_field = Arc::new(ArrowField::new_struct(
        map_field.name(),
        result_fields.clone(),
        result_array.is_nullable(),
    ));
    let key_field = result_fields[0].clone();
    let val_field = result_fields[1].clone();
    let new_field = Arc::new(ArrowField::new_map(
        input_field_name,
        map_field.name(),
        key_field,
        val_field,
        ordered,
        map_field.is_nullable(),
    ));
    let map = Arc::new(MapArray::try_new(
        new_map_field,
        offset_buffer,
        result_array,
        null_buf,
        ordered,
    )?);
    Ok(Some((new_field, map)))
}

/// Use this function to recursively compute properly unioned null masks for all nested
/// columns of a record batch, making it safe to project out and consume nested columns.
///
/// Arrow does not guarantee that the null masks associated with nested columns are accurate --
/// instead, the reader must consult the union of logical null masks the column and all
/// ancestors. The parquet reader stopped doing this automatically as of arrow-53.3, for example.
pub fn fix_nested_null_masks(batch: StructArray) -> StructArray {
    compute_nested_null_masks(batch, None)
}

/// Propagates parent null masks through a record batch's nested struct columns while preserving
/// its schema and row count.
#[cfg(all(feature = "declarative-plans", any(test, feature = "test-utils")))]
pub(crate) fn fix_record_batch_nested_null_masks(batch: RecordBatch) -> KernelResult<RecordBatch> {
    if !batch
        .columns()
        .iter()
        .any(|column| matches!(column.data_type(), ArrowDataType::Struct(_)))
    {
        return Ok(batch);
    }
    let schema = batch.schema();
    let row_count = batch.num_rows();
    let columns = fix_nested_null_masks(batch.into()).columns().to_vec();
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &crate::arrow::array::RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

/// Splits a StructArray into its parts, unions in the parent null mask, and uses the result to
/// recursively update the children as well before putting everything back together.
fn compute_nested_null_masks(sa: StructArray, parent_nulls: Option<&NullBuffer>) -> StructArray {
    let len = sa.len();
    let (fields, columns, nulls) = sa.into_parts();
    let nulls = NullBuffer::union(parent_nulls, nulls.as_ref());
    let columns = columns
        .into_iter()
        .map(|column| match column.data_type() {
            // NullArray (void columns) does not accept a null buffer — all values are
            // already null by definition, so propagating the parent null mask is a no-op.
            ArrowDataType::Null => column,
            ArrowDataType::Struct(_) => {
                let sa = column.as_struct();
                Arc::new(compute_nested_null_masks(sa.clone(), nulls.as_ref())) as _
            }
            _ => {
                let data = column.to_data();
                let nulls = NullBuffer::union(nulls.as_ref(), data.nulls());
                let builder = data.into_builder().nulls(nulls);
                // Use an unchecked build to avoid paying a redundant O(k) validation cost for a
                // `RecordBatch` with k leaf columns.
                //
                // SAFETY: The builder was constructed from an `ArrayData` we extracted from the
                // column. The change we make is the null buffer, via `NullBuffer::union` with input
                // null buffers that were _also_ extracted from the column and its parent. A union
                // can only _grow_ the set of NULL rows, so data validity is preserved. Even if the
                // `parent_nulls` somehow had a length mismatch --- which it never should, having
                // also been extracted from our grandparent --- the mismatch would have already
                // caused `NullBuffer::union` to panic.
                let data = unsafe { builder.build_unchecked() };
                make_array(data)
            }
        })
        .collect();

    // Use an unchecked constructor to avoid paying O(n*k) a redundant null buffer validation cost
    // for a `RecordBatch` with n rows and k leaf columns.
    //
    // SAFETY: We are simply reassembling the input `StructArray` we previously broke apart, with
    // updated null buffers. See above for details about null buffer safety.
    unsafe { StructArray::new_unchecked_with_length(fields, columns, nulls, len) }
}

/// Parse a column of JSON strings into a typed `RecordBatch` matching `schema`. N input
/// rows produce N output rows.
///
/// Arrow lacks the functionality to json-parse a string column into a struct column, so we
/// implement it here.
///
/// Failure-prone primitive leaves (`Timestamp`, `TimestampNtz`, `Date`, `Decimal`) produce
/// per-cell NULL when the typed decoder rejects a value (extended-year timestamps,
/// decimals that overflow the declared precision, etc.). Other leaf type mismatches still
/// surface as batch-level errors.
#[internal_api]
pub(crate) fn parse_json(
    json_strings: Box<dyn EngineData>,
    schema: SchemaRef,
) -> KernelResult<Box<dyn EngineData>> {
    let json_strings: RecordBatch = ArrowEngineData::try_from_engine_data(json_strings)?.into();
    let result = parse_json_impl(json_strings.column(0).as_ref(), schema)?;
    Ok(Box::new(ArrowEngineData::new(result)))
}

/// Raw implementation of [`parse_json`]; see there for the per-cell NULL contract.
///
/// Accepts any string array type (`StringArray`, `LargeStringArray`, `StringViewArray`) to
/// avoid narrowing casts that could overflow.
pub(crate) fn parse_json_impl(
    json_strings: &dyn ArrowArray,
    schema: SchemaRef,
) -> KernelResult<RecordBatch> {
    JsonStructDecoder::try_new(&schema, JsonDecodeMode::Strict)?
        .decode(json_strings)
        .map(RecordBatch::from)
}

/// Parses JSON objects into a nullable struct column. Unlike [`parse_json`], a row that fails to
/// parse produces a NULL struct instead of failing the batch.
///
/// SQL NULL input and the JSON literal `null` produce a NULL struct. Bad values in
/// failure-prone leaves (`Timestamp`, `TimestampNtz`, `Date`, `Decimal`) and values whose JSON
/// type does not match a nullable field become NULL for that cell only.
///
/// See [`ParseJsonExpression`](crate::expressions::ParseJsonExpression) for NULL-input examples.
///
/// # Errors
///
/// Returns an error if the input is not a string array or `schema` has no Arrow equivalent. A row
/// that fails to decode is not an error; it becomes a NULL struct.
#[internal_api]
pub(crate) fn parse_json_to_struct(
    json_strings: &dyn ArrowArray,
    schema: SchemaRef,
) -> KernelResult<StructArray> {
    let input_type = json_strings.data_type();
    require!(
        is_json_string_type(input_type),
        non_string_json_input(input_type)
    );
    let decoder = JsonStructDecoder::try_new(&schema, JsonDecodeMode::Lenient)?;
    let err = match decoder.decode(json_strings) {
        Ok(parsed) => return Ok(parsed),
        Err(err) => err,
    };
    // arrow-json fails the whole batch on malformed JSON or a NULL in a required field, so decode
    // row by row and null only the rows that fail on their own.
    let null_row = new_null_array(&decoder.target_type, 1);
    let mut num_failed = 0;
    let rows: Vec<ArrowArrayRef> = (0..json_strings.len())
        .map(|row| match decoder.decode(&json_strings.slice(row, 1)) {
            Ok(parsed) => Arc::new(parsed) as ArrowArrayRef,
            Err(_) => {
                num_failed += 1;
                null_row.clone()
            }
        })
        .collect();
    warn!(
        "Nulled {num_failed} of {} JSON rows that failed to parse: {err}",
        json_strings.len()
    );
    let rows: Vec<&dyn ArrowArray> = rows.iter().map(AsRef::as_ref).collect();
    concat(&rows)?
        .as_struct_opt()
        .cloned()
        .ok_or_else(|| KernelError::internal_error("JSON decoder returned a non-struct array"))
}

fn is_json_string_type(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
    )
}

fn non_string_json_input(data_type: &ArrowDataType) -> KernelError {
    KernelError::generic(format!(
        "Expected string array for JSON parsing, got {data_type}"
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JsonDecodeMode {
    /// For the top-level columns of a record batch: every row must be a present object, and a
    /// value whose JSON type does not match its field fails the batch.
    Strict,
    /// For a nullable struct column: a value whose JSON type does not match a nullable field,
    /// such as an object for a `LONG`, becomes NULL.
    Lenient,
}

/// The schema-derived state for decoding JSON strings into structs of one schema, built once so
/// that decoding many slices of a batch does not redo the schema conversion.
struct JsonStructDecoder {
    /// The root field the JSON decoder reads, with failure-prone leaves as strings.
    root: ArrowField,
    /// The struct type the decoded values are cast to.
    target_type: ArrowDataType,
    mode: JsonDecodeMode,
}

impl JsonStructDecoder {
    fn try_new(schema: &StructType, mode: JsonDecodeMode) -> KernelResult<Self> {
        let target_fields = ArrowSchema::try_from_kernel(schema)?.fields;
        // Decode failure-prone leaves as strings so a bad timestamp, date, or decimal can be
        // safe-cast to NULL without losing other values in the batch.
        let decode_fields = match StringifyFailureProneLeaves.transform_struct(schema) {
            Cow::Borrowed(_) => target_fields.clone(),
            Cow::Owned(relaxed) => ArrowSchema::try_from_kernel(&relaxed)?.fields,
        };
        let nullable_root = mode == JsonDecodeMode::Lenient;
        Ok(Self {
            root: ArrowField::new_struct("parsed", decode_fields, nullable_root),
            target_type: ArrowDataType::Struct(target_fields),
            mode,
        })
    }

    /// Decodes one struct per string, validating required children only under present parents.
    fn decode(&self, json_strings: &dyn ArrowArray) -> KernelResult<StructArray> {
        let num_rows = json_strings.len();
        let root = self.root.clone();
        let mode = self.mode;
        let decoded = match json_strings.data_type() {
            ArrowDataType::Utf8 => {
                decode_with_arrow_json(json_strings.as_string::<i32>().iter(), num_rows, root, mode)
            }
            ArrowDataType::LargeUtf8 => {
                decode_with_arrow_json(json_strings.as_string::<i64>().iter(), num_rows, root, mode)
            }
            ArrowDataType::Utf8View => {
                decode_with_arrow_json(json_strings.as_string_view().iter(), num_rows, root, mode)
            }
            dt => Err(non_string_json_input(dt)),
        }?;
        let decoded = normalize_decoded_strings(decoded, &self.target_type)?;
        let parsed = cast_array_to_type(
            decoded,
            &self.target_type,
            &CastOptions {
                safe: true,
                ..Default::default()
            },
        )?;
        parsed
            .as_struct_opt()
            .cloned()
            .ok_or_else(|| KernelError::internal_error("JSON decoder returned a non-struct array"))
    }
}

/// Decodes a single root struct per input string. A missing input is a JSON null for a nullable
/// root and an empty object when decoding the top-level columns of a record batch.
fn decode_with_arrow_json<'a>(
    json_strings: impl Iterator<Item = Option<&'a str>>,
    num_rows: usize,
    root: ArrowField,
    mode: JsonDecodeMode,
) -> KernelResult<ArrowArrayRef> {
    if num_rows == 0 {
        return Ok(new_empty_array(root.data_type()));
    }

    let missing_input = if root.is_nullable() { "null" } else { "{}" };
    let mut decoder = ReaderBuilder::new_with_field(root)
        .with_batch_size(num_rows)
        .with_coerce_primitive(true)
        .with_ignore_type_conflicts(mode == JsonDecodeMode::Lenient)
        .build_decoder()?;

    for (json, row_number) in json_strings.zip(1..) {
        let line = json.unwrap_or(missing_input);
        let consumed = decoder.decode(line.as_bytes())?;
        // did we fail to decode the whole line, or was the line partial
        if consumed != line.len() || decoder.has_partial_record() {
            return Err(KernelError::Generic(format!(
                "Malformed JSON: Multiple, partial, or 0 JSON objects on row {row_number}"
            )));
        }
        // did we decode exactly one record
        if decoder.len() != row_number {
            return Err(KernelError::Generic(format!(
                "Malformed JSON: Multiple, partial, or 0 JSON objects on row {row_number}"
            )));
        }
    }
    // Get the final batch out
    if let Some(batch) = decoder.flush()? {
        if batch.num_rows() != num_rows {
            return Err(KernelError::Generic(format!(
                "Unexpected number of rows decoded. Got {}, expected{}",
                batch.num_rows(),
                num_rows
            )));
        }
        return Ok(batch.column(0).clone());
    }
    Err(KernelError::generic(
        "Malformed JSON: exited parse_json_impl without deserializing anything useful",
    ))
}

/// Rewrites stringified leaves that Arrow's casts reject into an equivalent form they accept:
///
/// - `TIMESTAMP` strings that end in a `+HH:MM:SS` or `-HH:MM:SS` offset become the same instant in
///   UTC. Spark-based writers print such offsets for instants before the session time zone adopted
///   standard time, such as `-07:52:58` for `America/Los_Angeles` before 1883.
/// - `DECIMAL` strings in exponent form become plain decimals. Java's `BigDecimal` prints exponent
///   forms such as `0E-10`, and Arrow 59 cannot cast them.
///
/// `decoded` is the struct [`StringifyFailureProneLeaves`] decoded, and `target` its final type.
fn normalize_decoded_strings(
    decoded: ArrowArrayRef,
    target: &ArrowDataType,
) -> KernelResult<ArrowArrayRef> {
    match (target, decoded.data_type()) {
        (ArrowDataType::Struct(target_fields), ArrowDataType::Struct(_)) => {
            let decoded_struct = decoded.as_struct();
            let columns: Vec<_> = decoded_struct
                .columns()
                .iter()
                .zip(target_fields)
                .map(|(column, field)| normalize_decoded_strings(column.clone(), field.data_type()))
                .try_collect()?;
            if columns
                .iter()
                .zip(decoded_struct.columns())
                .all(|(new, old)| Arc::ptr_eq(new, old))
            {
                return Ok(decoded);
            }
            Ok(Arc::new(StructArray::try_new_with_length(
                decoded_struct.fields().clone(),
                columns,
                decoded_struct.nulls().cloned(),
                decoded_struct.len(),
            )?))
        }
        (ArrowDataType::Timestamp(_, Some(_)), ArrowDataType::Utf8) => {
            let strings = decoded.as_string::<i32>();
            if !strings.iter().flatten().any(has_second_offset_suffix) {
                return Ok(decoded);
            }
            let normalized: StringArray = strings
                .iter()
                .map(|raw| {
                    raw.map(|raw| match parse_second_offset_timestamp(raw) {
                        Some(utc) => utc.format("%Y-%m-%dT%H:%M:%S%.fZ").to_string(),
                        None => raw.to_string(),
                    })
                })
                .collect();
            Ok(Arc::new(normalized))
        }
        (ArrowDataType::Decimal128(..), ArrowDataType::Utf8) => {
            let strings = decoded.as_string::<i32>();
            let has_exponent = |raw: &str| raw.bytes().any(|b| matches!(b, b'e' | b'E'));
            if !strings.iter().flatten().any(has_exponent) {
                return Ok(decoded);
            }
            let normalized: StringArray = strings
                .iter()
                .map(|raw| {
                    raw.map(|raw| exponent_decimal_to_plain(raw).unwrap_or_else(|| raw.to_string()))
                })
                .collect();
            Ok(Arc::new(normalized))
        }
        _ => Ok(decoded),
    }
}

/// Writes a decimal in exponent form, such as `-1.5E-1`, in plain form, such as `-0.15`.
///
/// Returns `None` for input that is not an exponent-form decimal, and for values with more than 38
/// integer or fraction digits, which no `DECIMAL` holds without rounding.
fn exponent_decimal_to_plain(raw: &str) -> Option<String> {
    const MAX_DIGITS: i64 = 38;
    let (sign, unsigned) = match raw.as_bytes().first()? {
        b'-' => ("-", raw.get(1..)?),
        b'+' => ("", raw.get(1..)?),
        _ => ("", raw),
    };
    let (mantissa, exponent) = unsigned.split_once(['e', 'E'])?;
    let exponent: i32 = exponent.parse().ok()?;
    let (int_digits, frac_digits) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (int_digits.is_empty() && frac_digits.is_empty())
        || !int_digits
            .bytes()
            .chain(frac_digits.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let all_digits = format!("{int_digits}{frac_digits}");
    let digits = all_digits.trim_start_matches('0');
    let leading_zeros = all_digits.len() - digits.len();
    let digits = digits.trim_end_matches('0');
    if digits.is_empty() {
        return Some("0".to_string());
    }
    // The position of the decimal point, counted in digits from the first significant digit.
    let point = int_digits.len() as i64 - leading_zeros as i64 + i64::from(exponent);
    let num_digits = digits.len() as i64;
    if point > MAX_DIGITS || num_digits - point > MAX_DIGITS {
        return None;
    }
    let plain = if point <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat(-point as usize))
    } else if point >= num_digits {
        format!(
            "{sign}{digits}{}",
            "0".repeat((point - num_digits) as usize)
        )
    } else {
        let (int_part, frac_part) = digits.split_at(point as usize);
        format!("{sign}{int_part}.{frac_part}")
    };
    Some(plain)
}

/// Parses a normalized `+HH:MM[:SS]` or `-HH:MM[:SS]` offset within the conventional `-18:00`
/// through `+18:00` range.
pub(crate) fn parse_normalized_fixed_offset(value: &str) -> Option<FixedOffset> {
    let sign = match value.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let mut components = value.get(1..)?.split(':');
    let hours = parse_two_digits(components.next()?)?;
    let minutes = parse_two_digits(components.next()?)?;
    let seconds = components.next().map_or(Some(0), parse_two_digits)?;
    if components.next().is_some()
        || hours > 18
        || minutes > 59
        || seconds > 59
        || (hours == 18 && (minutes != 0 || seconds != 0))
    {
        return None;
    }
    FixedOffset::east_opt(sign * (hours * 3_600 + minutes * 60 + seconds))
}

/// Parses a timestamp whose offset is exactly `+HH:MM:SS` or `-HH:MM:SS`.
fn parse_second_offset_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    let split = raw.len().checked_sub("+HH:MM:SS".len())?;
    let offset = parse_normalized_fixed_offset(raw.get(split..)?)?;
    let local = string_to_datetime(&offset, raw.get(..split)?).ok()?;
    let utc = local.with_timezone(&Utc);
    // Arrow only parses four-digit years, so leave an instant that moves out of that range as is
    // for the cast to reject.
    (0..=9999).contains(&utc.year()).then_some(utc)
}

/// Whether `raw` ends in the shape of a `+HH:MM:SS` or `-HH:MM:SS` offset, without validating the
/// offset or the timestamp before it.
fn has_second_offset_suffix(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let Some(suffix) = bytes.get(bytes.len().saturating_sub(9)..) else {
        return false;
    };
    match suffix {
        [b'+' | b'-', h1, h2, b':', m1, m2, b':', s1, s2] => {
            [h1, h2, m1, m2, s1, s2].iter().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

/// Parses exactly two ASCII decimal digits.
fn parse_two_digits(value: &str) -> Option<i32> {
    let [tens, ones] = value.as_bytes() else {
        return None;
    };
    (tens.is_ascii_digit() && ones.is_ascii_digit())
        .then(|| i32::from(*tens - b'0') * 10 + i32::from(*ones - b'0'))
}

/// Rewrites failure-prone primitives (`Timestamp`, `TimestampNtz`, `Date`, `Decimal`) to
/// `String` so the typed decoder accepts any well-formed JSON string for those cells.
///
/// `Array`/`Map`/`Variant` are not visited: Delta doesn't track min/max stats for them,
/// so a failure-prone leaf only ever shows up inside a `Struct` for our callers.
struct StringifyFailureProneLeaves;

impl<'a> SchemaTransform<'a> for StringifyFailureProneLeaves {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_primitive(&mut self, ptype: &'a PrimitiveType) -> Cow<'a, PrimitiveType> {
        use PrimitiveType::*;
        match ptype {
            Timestamp | TimestampNtz | Date | Decimal(_) => Cow::Owned(String),
            _ => Cow::Borrowed(ptype),
        }
    }

    fn transform_array(&mut self, atype: &'a ArrayType) -> Cow<'a, ArrayType> {
        Cow::Borrowed(atype)
    }

    fn transform_map(&mut self, mtype: &'a MapType) -> Cow<'a, MapType> {
        Cow::Borrowed(mtype)
    }

    fn transform_variant(&mut self, stype: &'a StructType) -> Cow<'a, StructType> {
        Cow::Borrowed(stype)
    }
}

/// Casts each column to the type of the `target` field at the same position, so the columns can be
/// assembled into a [`RecordBatch`] with `target` as its schema.
///
/// A map's inner entry field and an array's inner element field are named by whoever wrote the
/// file, so they can disagree with what kernel expects:
///
/// | Container | Kernel expects | Some writers emit |
/// |-----------|----------------|-------------------|
/// | map       | `key_value`    | `entries`         |
/// | array     | `element`      | `item`            |
///
/// Kernel's two names are defined as [`MAP_ROOT_DEFAULT`] (`key_value`) and [`LIST_ARRAY_ROOT`]
/// (`element`), and [`arrow_conversion`] applies them whenever it converts a kernel schema to an
/// Arrow schema.
///
/// Arrow counts those names as part of the type, so a column whose names differ is unequal to
/// `target` and [`RecordBatch::try_new`] rejects it. Casting to `target` rebuilds the container
/// under `target`'s names.
///
/// This is a general cast, not a rename: it also converts primitive types (`Int32` to `Int64`) and
/// renames struct fields. Columns whose type already equals `target` pass through untouched.
///
/// # Errors
///
/// Casts strictly, so a leaf whose type cannot convert (`Utf8` to `Date32` on a non-date string)
/// errors rather than nulling the offending cells.
///
/// [`MAP_ROOT_DEFAULT`]: crate::engine::arrow_conversion::MAP_ROOT_DEFAULT
/// [`LIST_ARRAY_ROOT`]: crate::engine::arrow_conversion::LIST_ARRAY_ROOT
/// [`arrow_conversion`]: crate::engine::arrow_conversion
#[cfg(any(
    test,
    all(
        feature = "test-utils",
        feature = "declarative-plans",
        feature = "default-engine-base"
    )
))]
pub(crate) fn coerce_columns_to_schema(
    columns: Vec<ArrowArrayRef>,
    target: &ArrowSchemaRef,
) -> KernelResult<Vec<ArrowArrayRef>> {
    let opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    columns
        .into_iter()
        .zip(target.fields().iter())
        .map(|(arr, field)| cast_array_to_type(arr, field.data_type(), &opts))
        .collect()
}

/// Casts one Arrow [`ArrowArray`] of any type to `target`.
///
/// A struct tracks which of its rows are null separately from its children, so casting a child
/// means rebuilding the struct around it. This recurses into `Struct` by hand, carrying that
/// row-level null information onto the rebuilt struct: given a struct column whose row 0 is null,
/// row 0 is still null after the cast. Everything else, `Map` and `List` included, goes to
/// [`cast_with_options`], which rebuilds the container using the field names in `target`.
///
/// `opts` decides what a failed leaf cast does: `safe: true` nulls the cell, strict errors.
fn cast_array_to_type(
    array: ArrowArrayRef,
    target: &ArrowDataType,
    opts: &CastOptions<'_>,
) -> KernelResult<ArrowArrayRef> {
    if array.data_type() == target {
        return Ok(array);
    }
    match target {
        ArrowDataType::Struct(target_fields) => {
            let s = array.as_struct_opt().ok_or_else(|| {
                KernelError::generic(format!(
                    "cannot cast {} to a struct target",
                    array.data_type()
                ))
            })?;
            let nulls = s.nulls().cloned();
            require!(
                s.columns().len() == target_fields.len(),
                KernelError::generic(format!(
                    "cannot cast struct with {} children to target with {} fields",
                    s.columns().len(),
                    target_fields.len()
                ))
            );
            let new_children = s
                .columns()
                .iter()
                .zip(target_fields.iter())
                .map(|(c, f)| cast_array_to_type(c.clone(), f.data_type(), opts))
                .collect::<KernelResult<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new(
                target_fields.clone(),
                new_children,
                nulls,
            )?))
        }
        _ => Ok(cast_with_options(&array, target, opts)?),
    }
}

pub(crate) fn filter_to_record_batch(
    filtered_data: FilteredEngineData,
) -> KernelResult<RecordBatch> {
    let filtered = filtered_data.apply_selection_vector()?;
    let arrow_data = ArrowEngineData::try_from_engine_data(filtered)?;
    Ok((*arrow_data).into())
}

// we want to keep nulls in our partition map, so we end up with data in the log like:
// {partitionValues:{"foo": null}}, which is what is generally expected. Without this we would
// get: {partitionValues:{}}
/// This is a special encoder factory that will use the default encoder for all array types except
/// MapArrays. For MapArrays, it uses Arrow's map encoder with options preserving
/// keys that have null values.
#[derive(Debug)]
struct NullValueMapEncoderFactory;

impl EncoderFactory for NullValueMapEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        field: &'a ArrowFieldRef,
        array: &'a dyn ArrowArray,
        _options: &'a EncoderOptions,
    ) -> KernelResult<Option<NullableEncoder<'a>>, crate::arrow::error::ArrowError> {
        // `make_encoder` needs a new `EncoderOptions` in order to set `with_explicit_nulls`. The
        // lifetime of the created encoder becomes tied to the lifetime of the `EncoderOptions`,
        // and local options would be freed here. We also can't put the options inside the
        // NullValueMapEncoderFactory, because this method takes `&self` not `&'a self`, and we
        // can't change that as it's part of the trait definition. Static options satisfy the
        // required lifetime. Building here returns Arrow errors because `Encoder::encode` cannot
        // return a `Result`; a per-row wrapper would have to unwrap them.
        match array.data_type() {
            ArrowDataType::Map(_, _) => {
                static MAP_OPTIONS: LazyLock<EncoderOptions> =
                    LazyLock::new(|| EncoderOptions::default().with_explicit_nulls(true));
                // A map with non-string keys is valid Arrow but unsupported by Arrow's JSON map
                // encoder. If every map is null (for example, `[null, null]`), the JSON writer
                // omits the field and never encodes a key, so preserve that generic behavior.
                if array.null_count() == array.len() {
                    let encoder = Box::new(NullMapPlaceholderEncoder);
                    return Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())));
                }
                // The writer retains this encoder for the batch, avoiding reconstruction of its
                // key and value encoders for every row.
                make_encoder(field, array, &MAP_OPTIONS).map(Some)
            }
            _ => Ok(None),
        }
    }
}

// Every row is null, so the JSON writer uses the null buffer without calling this placeholder.
struct NullMapPlaceholderEncoder;

impl Encoder for NullMapPlaceholderEncoder {
    fn encode(&mut self, _idx: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(b"null");
    }
}

/// serialize an arrow RecordBatch to a JSON string by appending to a buffer.
// TODO (zach): this should stream data to the JSON writer and output an iterator.
#[internal_api]
pub(crate) fn to_json_bytes(
    data: impl KernelResultIterator<FilteredEngineData>,
) -> KernelResult<Vec<u8>> {
    let builder = WriterBuilder::new().with_encoder_factory(Arc::new(NullValueMapEncoderFactory));
    let mut writer = builder.build::<_, LineDelimited>(Vec::new());
    for chunk in data {
        let batch = filter_to_record_batch(chunk?)?;
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(writer.into_inner())
}

/// Applies post-processing to data read from a JSON file. Inserts synthesized metadata columns
/// (e.g. [`MetadataColumnSpec::FilePath`]) at the positions specified by `reorder_indices`.
///
/// `reorder_indices` should be built once per schema via [`build_json_reorder_indices`] and
/// reused for every batch from the same file.
#[internal_api]
pub(crate) fn fixup_json_read(
    batch: RecordBatch,
    reorder_indices: &[ReorderIndex],
    file_location: &str,
) -> KernelResult<ArrowEngineData> {
    let data = reorder_struct_array(batch.into(), reorder_indices, None, Some(file_location))?;
    Ok(data.into())
}

/// Encodes batches as one complete Parquet file using the supplied writer options.
#[internal_api]
pub(crate) fn to_parquet_bytes(
    schema: ArrowSchemaRef,
    options: ArrowWriterOptions,
    batches: impl KernelResultIterator<RecordBatch>,
) -> KernelResult<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new_with_options(&mut bytes, schema, options)?;
    for batch in batches {
        writer.write(&batch?)?;
    }
    writer.close()?; // writer must be closed to write the footer
    Ok(bytes)
}

/// Builds the [`ReorderIndex`] vec for post-processing JSON read batches.
///
/// The JSON reader is given a schema with metadata columns stripped (see [`json_arrow_schema`]).
/// Its output therefore has non-metadata columns at contiguous indices 0..N in schema order.
/// This function maps those source indices -- and any metadata column specs -- into a
/// `Vec<ReorderIndex>` that `reorder_struct_array` can use to produce the final batch with
/// every column at its correct position.
///
/// Build the index vec once per schema (e.g. once per file); apply it to every batch produced
/// by the reader via `reorder_struct_array`.
///
/// # Companion function
/// - Use [`json_arrow_schema`] to strip metadata columns before passing the schema to the JSON
///   reader.
#[internal_api]
pub(crate) fn build_json_reorder_indices(schema: &StructType) -> KernelResult<Vec<ReorderIndex>> {
    // Real columns: position in reorder_indices IS the source column index (0..N in schema
    // order), and reorder_index.index carries the output position.
    let mut reorder_indices = Vec::with_capacity(schema.num_fields());
    // Metadata columns are appended after all real columns. reorder_struct_array never reads
    // source data for metadata transforms, so their vec position doesn't correspond to a source
    // column. Unsupported specs use Missing (null fill); non-nullable violations surface
    // naturally via StructArray::try_new.
    let mut metadata_entries = Vec::new();

    for (output_pos, field) in schema.fields().enumerate() {
        match field.get_metadata_column_spec() {
            None => reorder_indices.push(ReorderIndex::identity(output_pos)),
            Some(spec) => metadata_entries.push((output_pos, field, spec)),
        }
    }

    for (output_pos, field, spec) in metadata_entries {
        let field = Arc::new(field.try_into_arrow()?);
        let rindex = match spec {
            MetadataColumnSpec::FilePath => ReorderIndex::file_path(output_pos, field),
            _ => ReorderIndex::missing(output_pos, field),
        };
        reorder_indices.push(rindex);
    }

    Ok(reorder_indices)
}

/// Builds an Arrow [`ArrowSchema`] from `schema` containing only the "real" JSON columns,
/// omitting any fields annotated with [`MetadataColumnSpec`].
///
/// Pass the returned schema to Arrow's JSON reader; then call [`build_json_reorder_indices`]
/// once on the same schema and apply `reorder_struct_array` to each resulting batch to
/// insert the synthesized metadata columns at their correct positions.
#[internal_api]
pub(crate) fn json_arrow_schema(schema: &StructType) -> KernelResult<ArrowSchema> {
    let json_fields = schema.with_fields_filtered(|f| f.get_metadata_column_spec().is_none())?;
    Ok(ArrowSchema::try_from_kernel(&json_fields)?)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::arrow::array::{
        Array, ArrayRef as ArrowArrayRef, AsArray, BooleanArray, GenericListArray,
        GenericListViewArray, Int32Array, Int32Builder, Int64Array, LargeStringArray, ListArray,
        MapArray, MapBuilder, MapFieldNames, NullArray, OffsetSizeTrait, StringArray,
        StringBuilder, StringViewArray, StructArray, StructBuilder,
    };
    use crate::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use crate::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields, Int32Type,
        Schema as ArrowSchema, SchemaRef as ArrowSchemaRef, TimestampMicrosecondType,
    };
    use crate::engine::arrow_conversion::TryIntoArrow;
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use crate::parquet::basic::{Encoding, Type as PhysicalType};
    use crate::parquet::file::metadata::ColumnChunkMetaData;
    use crate::parquet::schema::types::{SchemaDescriptor, Type};
    use crate::schema::{
        ArrayType, ColumnMetadataKey, DataType, MapType, MetadataColumnSpec, MetadataKey,
        MetadataValue, StructField, StructType, schema, schema_ref,
    };
    use crate::table_features::ColumnMappingMode;
    use crate::unit_test_utils::assert_result_error_with_message;

    fn column_mapping_cases() -> [ColumnMappingMode; 3] {
        [
            ColumnMappingMode::Id,
            ColumnMappingMode::Name,
            ColumnMappingMode::None,
        ]
    }

    /// Generates the logical name for a field given its id.
    /// This is "logical-{fieldId}".
    fn logical_name(field_id: i64) -> String {
        format!("logical-{field_id}")
    }

    /// Generates the physical name for a field given its id.
    /// This is "physical-{fieldId}".
    fn physical_name(field_id: i64) -> String {
        format!("physical-{field_id}")
    }

    /// Generates the name that should be written to parquet from the field id.
    /// This is the physical name for Id/Name modes, and logical name for None mode.
    fn parquet_name(field_id: i64, mode: ColumnMappingMode) -> String {
        match mode {
            ColumnMappingMode::Id | ColumnMappingMode::Name => physical_name(field_id),
            ColumnMappingMode::None => logical_name(field_id),
        }
    }

    /// Generates the column mapping metadata for a logical struct field given the field id.
    /// Returns empty metadata for `None` mode, since no annotations should be present.
    fn column_mapping_metadata(
        field_id: i64,
        mode: ColumnMappingMode,
    ) -> HashMap<MetadataKey, MetadataValue> {
        match mode {
            ColumnMappingMode::None => HashMap::new(),
            _ => kernel_fid_and_name(field_id, physical_name(field_id)),
        }
    }

    /// Generates metadata for a parquet field with id `field_id`.
    fn arrow_fid(field_id: i64) -> HashMap<String, String> {
        HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())])
    }

    /// Generates appropriate column mapping metadata for a kernel struct field with column mapping
    /// id `field_id`.
    fn kernel_fid_and_name(
        field_id: i64,
        name: impl AsRef<str>,
    ) -> HashMap<MetadataKey, MetadataValue> {
        HashMap::from([
            (
                ColumnMetadataKey::ColumnMappingId.as_ref().into(),
                field_id.into(),
            ),
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref().into(),
                name.as_ref().to_string().into(),
            ),
        ])
    }

    /// Helper function to create mock row group metadata for testing
    fn create_mock_row_group(num_rows: i64) -> RowGroupMetaData {
        // Create a minimal schema descriptor
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("test_col", PhysicalType::INT32)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        )));

        // Create a minimal column chunk metadata
        let column_chunk = ColumnChunkMetaData::builder(schema.column(0))
            .set_encodings(vec![Encoding::PLAIN])
            .set_total_compressed_size(100)
            .set_total_uncompressed_size(100)
            .set_num_values(num_rows)
            .build()
            .unwrap();

        RowGroupMetaData::builder(schema)
            .set_num_rows(num_rows)
            .set_total_byte_size(100)
            .set_column_metadata(vec![column_chunk])
            .build()
            .unwrap()
    }

    #[test]
    fn test_json_parsing() {
        static EXPECTED_JSON_ERR_STR: &str = "Generic delta kernel error: Malformed JSON: Multiple, partial, or 0 JSON objects on row";
        fn check_parse_fails(input: Vec<Option<&str>>, schema: SchemaRef, expected_start: &str) {
            let result = parse_json_impl(&StringArray::from(input), schema);
            let err = result.expect_err("Expected an error");
            let msg = err.to_string();
            assert!(
                msg.starts_with(expected_start),
                "Error message was not what was expected"
            );
        }

        let requested_schema = schema_ref! {
            nullable "a": INTEGER,
            nullable "b": STRING,
            nullable "c": INTEGER,
        };
        let input: Vec<&str> = vec![];
        let result = parse_json_impl(&StringArray::from(input), requested_schema.clone()).unwrap();
        assert_eq!(result.num_rows(), 0);

        for input in [
            vec![Some("")],
            vec![Some(" \n\t")],
            vec![Some(r#"{ "a": 1"#)],
            vec![Some("{}{}")],
            vec![Some(r#"{} { "a": 1"#)],
            vec![Some(r#"{} { "a": 1"#), Some("}")],
            vec![Some(r#"{ "a": 1"#), Some(r#", "b": "b"}"#)],
        ] {
            check_parse_fails(input, requested_schema.clone(), EXPECTED_JSON_ERR_STR);
        }

        // this one is an error from within the tape decoder, so has a different format
        check_parse_fails(
            vec![Some(r#""a""#)],
            requested_schema.clone(),
            "Json error: expected { got \"a\"",
        );

        let input: Vec<Option<&str>> = vec![None, Some(r#"{"a": 1, "b": "2", "c": 3}"#), None];
        let result = parse_json_impl(&StringArray::from(input), requested_schema).unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_eq!(result.column(0).null_count(), 2);
        assert_eq!(result.column(1).null_count(), 2);
        assert_eq!(result.column(2).null_count(), 2);
    }

    #[test]
    fn test_parse_json_with_long_strings() {
        // See issue#1139: https://github.com/delta-io/delta-kernel-rs/issues/1139
        let schema = schema_ref! { nullable "long_val": STRING };
        let long_string = "a".repeat(1_000_000); // 1MB string
        let json_string = format!(r#"{{"long_val": "{long_string}"}}"#);
        let input: Vec<Option<&str>> = vec![Some(&json_string)];

        let batch = parse_json_impl(&StringArray::from(input), schema).unwrap();
        assert_eq!(batch.num_rows(), 1);
        let long_col = batch.column(0).as_string::<i32>();
        assert_eq!(long_col.value(0), long_string);
    }

    #[rstest]
    fn test_parse_json_record_batch_rejects_null_row_with_required_field(
        #[values(None, Some("null"))] missing: Option<&str>,
    ) {
        let input = StringArray::from(vec![missing, Some(r#"{"a":1}"#)]);
        let schema = schema_ref! { not_null "a": LONG };
        assert!(parse_json_impl(&input, schema).is_err());
    }

    #[test]
    fn test_parse_json_large_string_array() {
        // See issue#1923: parse_json should handle LargeStringArray (64-bit offsets)
        let large_strings = LargeStringArray::from(vec![
            Some(r#"{"a": 1, "b": "hello"}"#),
            None,
            Some(r#"{"a": 3, "b": "world"}"#),
        ]);
        let field = Arc::new(ArrowField::new("s", ArrowDataType::LargeUtf8, true));
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(large_strings) as ArrowArrayRef]).unwrap();
        let engine_data: Box<dyn crate::EngineData> = Box::new(ArrowEngineData::new(batch));

        let output_schema: crate::schema::SchemaRef = schema_ref! {
            nullable "a": INTEGER,
            nullable "b": STRING,
        };
        let result = parse_json(engine_data, output_schema).unwrap();
        let result = ArrowEngineData::try_from_engine_data(result).unwrap();
        let batch: RecordBatch = result.into();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(0).null_count(), 1);
        assert_eq!(batch.column(1).null_count(), 1);
    }

    #[test]
    fn test_parse_json_string_view_array() {
        let view_strings = StringViewArray::from(vec![
            Some(r#"{"a": 1, "b": "hello"}"#),
            None,
            Some(r#"{"a": 3, "b": "world"}"#),
        ]);
        let field = Arc::new(ArrowField::new("s", ArrowDataType::Utf8View, true));
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(view_strings) as ArrowArrayRef]).unwrap();
        let engine_data: Box<dyn crate::EngineData> = Box::new(ArrowEngineData::new(batch));

        let output_schema: crate::schema::SchemaRef = schema_ref! {
            nullable "a": INTEGER,
            nullable "b": STRING,
        };
        let result = parse_json(engine_data, output_schema).unwrap();
        let result = ArrowEngineData::try_from_engine_data(result).unwrap();
        let batch: RecordBatch = result.into();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(0).null_count(), 1);
        assert_eq!(batch.column(1).null_count(), 1);
    }

    #[test]
    fn test_parse_json_rejects_non_string_array() {
        let int_array = Int32Array::from(vec![1, 2, 3]);
        let field = Arc::new(ArrowField::new("s", ArrowDataType::Int32, true));
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(int_array) as ArrowArrayRef]).unwrap();
        let engine_data: Box<dyn crate::EngineData> = Box::new(ArrowEngineData::new(batch));

        let output_schema: crate::schema::SchemaRef = schema_ref! { nullable "a": INTEGER };
        let err = match parse_json(engine_data, output_schema) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("Expected error for non-string array input"),
        };
        assert!(
            err.contains("Expected string array for JSON parsing"),
            "Unexpected error: {err}"
        );
    }

    #[test]
    fn test_parse_json_impl_strict_leaf_errors_propagate() {
        // Type mismatches on strict (non-failure-prone) leaves still surface as batch-level
        // errors; only `parse_json_to_struct` nulls the failing rows.
        let schema = schema_ref! { nullable "a": LONG };
        let input: Vec<Option<&str>> = vec![Some(r#"{"a": "not_a_number"}"#)];
        assert!(parse_json_impl(&StringArray::from(input), schema).is_err());
    }

    #[rstest]
    #[case::negative("1883-11-18T12:00:00-07:52:58", "1883-11-18T19:52:58Z")]
    #[case::positive("1800-01-01T00:53:28.5+00:53:28", "1800-01-01T00:00:00.5Z")]
    #[case::space_separator("1800-01-01 00:53:28+00:53:28", "1800-01-01T00:00:00Z")]
    #[case::minute_offset_unchanged("2024-01-01T00:00:00-08:00", "2024-01-01T08:00:00Z")]
    fn test_parse_json_accepts_second_offsets(#[case] raw: &str, #[case] expected: &str) {
        let schema = schema_ref! { nullable "ts": TIMESTAMP };
        let json = format!(r#"{{"ts": "{raw}"}}"#);
        let batch = parse_json_impl(&StringArray::from(vec![json.as_str()]), schema).unwrap();
        let expected = string_to_datetime(&Utc, expected)
            .unwrap()
            .timestamp_micros();
        let ts = batch.column(0).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(ts.value(0), expected);
    }

    #[rstest]
    #[case::positive_exponent("1.23E1", Some("12.3"))]
    #[case::plus_exponent("1E+3", Some("1000"))]
    #[case::negative_exponent("-1.5e-1", Some("-0.15"))]
    #[case::leading_zeros_after_point("1.5E-4", Some("0.00015"))]
    #[case::zero("0E-10", Some("0"))]
    #[case::trailing_zeros_trimmed("123000000000000000000000000000000000000000E-39", Some("123"))]
    #[case::leading_zeros_trimmed("0.00012345E6", Some("123.45"))]
    #[case::no_exponent("12.3", None)]
    #[case::empty_mantissa("E5", None)]
    #[case::bad_exponent("1E", None)]
    #[case::non_digit("1x2E3", None)]
    #[case::too_many_integer_digits("1E38", None)]
    #[case::too_many_fraction_digits("1E-39", None)]
    #[case::huge_exponent("1E99999999999", None)]
    fn test_exponent_decimal_to_plain(#[case] raw: &str, #[case] expected: Option<&str>) {
        assert_eq!(exponent_decimal_to_plain(raw).as_deref(), expected);
    }

    /// Second-offset normalization recurses into nested structs and keeps rows aligned. Offsets
    /// past `+18:00`, and instants whose UTC year leaves `0..=9999`, are not rewritten, so the cast
    /// nulls those cells.
    #[test]
    fn test_parse_json_normalizes_second_offsets_in_nested_rows() {
        let inner = StructType::new_unchecked([StructField::nullable("ts", DataType::TIMESTAMP)]);
        let schema = Arc::new(StructType::new_unchecked([StructField::nullable(
            "stats", inner,
        )]));
        let row = |raw: &str| Some(format!(r#"{{"stats": {{"ts": "{raw}"}}}}"#));
        let input = StringArray::from(vec![
            row("1883-11-18T12:00:00-07:52:58"),
            row("2024-01-01T08:00:00Z"),
            None,
            row("2024-01-01T00:00:00-08:00"),
            row("2024-01-01T00:00:00+18:00:01"),
            row("9999-12-31T23:00:00-01:00:01"),
        ]);
        let parsed = parse_json_to_struct(&input, schema).unwrap();

        let root_nulls = (0..parsed.len())
            .map(|row| parsed.is_null(row))
            .collect_vec();
        assert_eq!(root_nulls, [false, false, true, false, false, false]);
        let micros = |raw| Some(string_to_datetime(&Utc, raw).unwrap().timestamp_micros());
        let ts = parsed.column(0).as_struct().column(0);
        let ts = ts.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            ts.iter().collect_vec(),
            [
                micros("1883-11-18T19:52:58Z"),
                micros("2024-01-01T08:00:00Z"),
                None,
                micros("2024-01-01T08:00:00Z"),
                None,
                None,
            ]
        );
    }

    // === Per-cell NULL on failure-prone leaf parse failures ===

    /// Parses `inputs` against a single-column schema `{column_name: leaf_type}` and asserts
    /// that rows in `expected_null_rows` are NULL while every other row is non-null.
    fn assert_per_cell_null_isolation(
        column_name: &str,
        leaf_type: DataType,
        inputs: &[&str],
        expected_null_rows: &[usize],
    ) {
        let schema = schema_ref! { nullable (column_name): (leaf_type) };
        let inputs: Vec<Option<&str>> = inputs.iter().copied().map(Some).collect();
        let batch = parse_json_impl(&StringArray::from(inputs.clone()), schema)
            .expect("parse_json_impl should not error on failure-prone leaf parse failures");
        assert_eq!(batch.num_rows(), inputs.len());
        let col = batch.column(0);
        assert_eq!(
            col.null_count(),
            expected_null_rows.len(),
            "unexpected null count for column {column_name}",
        );
        for row in 0..inputs.len() {
            let want_null = expected_null_rows.contains(&row);
            assert_eq!(
                col.is_null(row),
                want_null,
                "row {row} of column {column_name}: expected is_null={want_null}",
            );
        }
    }

    /// Per-cell NULL isolation across the four failure-prone leaf types. Each case feeds
    /// a 3-row single-column batch where row 1 is malformed in a way that defeats
    /// arrow-json's typed decoder; rows 0 and 2 must round-trip to valid typed cells.
    #[rstest]
    #[case::timestamp_extended_year(
        DataType::TIMESTAMP,
        &[
            r#"{"v": "2024-01-01T00:00:00Z"}"#,
            r#"{"v": "+48690-07-02T22:50:38.211Z"}"#,
            r#"{"v": "2025-06-01T00:00:00Z"}"#,
        ],
    )]
    #[case::timestamp_ntz_garbage(
        DataType::TIMESTAMP_NTZ,
        &[
            r#"{"v": "2024-01-01T00:00:00"}"#,
            r#"{"v": "not-a-timestamp"}"#,
            r#"{"v": "2025-06-01T00:00:00"}"#,
        ],
    )]
    #[case::date_out_of_range_month(
        DataType::DATE,
        &[
            r#"{"v": "2024-01-01"}"#,
            r#"{"v": "2024-13-01"}"#,
            r#"{"v": "2025-06-30"}"#,
        ],
    )]
    #[case::decimal_overflow(
        DataType::decimal(10, 2).unwrap(),
        &[
            r#"{"v": "10.50"}"#,
            r#"{"v": "99999999999.99"}"#,
            r#"{"v": "5.25"}"#,
        ],
    )]
    fn test_parse_json_safe_cast_per_cell_null(
        #[case] leaf_type: DataType,
        #[case] inputs: &[&str],
    ) {
        assert_per_cell_null_isolation("v", leaf_type, inputs, &[1]);
    }

    #[test]
    fn test_parse_json_safe_cast_intermixed_struct_per_cell_isolation() {
        // Single struct with mixed failure-prone and strict leaves. The bad EventTime on row 1
        // must not contaminate IngestTime / Price / UserId on the same row, nor any field on
        // rows 0 / 2. This is the per-cell isolation property end-to-end.
        let schema = schema_ref! {
            nullable "EventTime": TIMESTAMP,
            nullable "IngestTime": TIMESTAMP,
            nullable "Price": (DataType::decimal(10, 2).unwrap()),
            nullable "UserId": LONG,
        };
        let inputs: Vec<Option<&str>> = vec![
            Some(
                r#"{"EventTime": "2024-01-01T00:00:00Z", "IngestTime": "2024-01-01T00:00:01Z", "Price": "10.50", "UserId": 1}"#,
            ),
            Some(
                r#"{"EventTime": "+48690-07-02T22:50:38.211Z", "IngestTime": "2024-06-01T00:00:01Z", "Price": "20.00", "UserId": 2}"#,
            ),
            Some(
                r#"{"EventTime": "2025-06-01T00:00:00Z", "IngestTime": "2025-06-01T00:00:01Z", "Price": "30.75", "UserId": 3}"#,
            ),
        ];
        let batch = parse_json_impl(&StringArray::from(inputs.clone()), schema).unwrap();
        assert_eq!(batch.num_rows(), 3);

        let event_time = batch.column_by_name("EventTime").unwrap();
        let ingest_time = batch.column_by_name("IngestTime").unwrap();
        let price = batch.column_by_name("Price").unwrap();
        let user_id = batch.column_by_name("UserId").unwrap();

        assert!(!event_time.is_null(0) && event_time.is_null(1) && !event_time.is_null(2));
        assert_eq!(event_time.null_count(), 1);

        for col in [&ingest_time, &price, &user_id] {
            assert_eq!(
                col.null_count(),
                0,
                "row 1's bad EventTime should not contaminate other fields in the same row"
            );
        }
    }

    #[test]
    fn test_parse_json_safe_cast_nested_stats_shape() {
        // Mirrors the Delta stats StructType:
        //   { numRecords: Long, nullCount: { EventTime: Long, UserId: Long },
        //     minValues: { EventTime: Timestamp, UserId: Long },
        //     maxValues: { EventTime: Timestamp, UserId: Long },
        //     tightBounds: Bool }
        let schema = schema_ref! {
            nullable "numRecords": LONG,
            nullable "nullCount": {
                nullable "EventTime": LONG,
                nullable "UserId": LONG,
            },
            nullable "minValues": {
                nullable "EventTime": TIMESTAMP,
                nullable "UserId": LONG,
            },
            nullable "maxValues": {
                nullable "EventTime": TIMESTAMP,
                nullable "UserId": LONG,
            },
            nullable "tightBounds": BOOLEAN,
        };

        let inputs: Vec<Option<&str>> = vec![
            Some(
                r#"{"numRecords": 10, "nullCount": {"EventTime": 0, "UserId": 0},
                    "minValues": {"EventTime": "2024-01-01T00:00:00Z", "UserId": 1},
                    "maxValues": {"EventTime": "2024-01-31T00:00:00Z", "UserId": 100},
                    "tightBounds": true}"#,
            ),
            Some(
                r#"{"numRecords": 20, "nullCount": {"EventTime": 0, "UserId": 0},
                    "minValues": {"EventTime": "+48690-07-02T22:50:38.211Z", "UserId": 5},
                    "maxValues": {"EventTime": "+48690-07-02T22:50:38.211Z", "UserId": 200},
                    "tightBounds": true}"#,
            ),
            Some(
                r#"{"numRecords": 30, "nullCount": {"EventTime": 0, "UserId": 0},
                    "minValues": {"EventTime": "2025-01-01T00:00:00Z", "UserId": 10},
                    "maxValues": {"EventTime": "2025-12-31T00:00:00Z", "UserId": 300},
                    "tightBounds": true}"#,
            ),
        ];
        let batch = parse_json_impl(&StringArray::from(inputs), schema).unwrap();
        assert_eq!(batch.num_rows(), 3);

        let num_records = batch.column_by_name("numRecords").unwrap();
        assert_eq!(num_records.null_count(), 0);

        let min_values = batch.column_by_name("minValues").unwrap().as_struct();
        let max_values = batch.column_by_name("maxValues").unwrap().as_struct();
        let min_event = min_values.column_by_name("EventTime").unwrap();
        let max_event = max_values.column_by_name("EventTime").unwrap();
        let min_user = min_values.column_by_name("UserId").unwrap();
        let max_user = max_values.column_by_name("UserId").unwrap();

        // EventTime min/max for row 1 must be NULL; rows 0 and 2 must be populated.
        assert!(!min_event.is_null(0) && min_event.is_null(1) && !min_event.is_null(2));
        assert!(!max_event.is_null(0) && max_event.is_null(1) && !max_event.is_null(2));
        // UserId min/max stay populated on every row even when the sibling EventTime fails.
        assert_eq!(min_user.null_count(), 0);
        assert_eq!(max_user.null_count(), 0);
    }

    #[test]
    fn test_parse_json_safe_cast_all_null_input() {
        // Every row decodes to `{}` (the unwrap_or default for `None`), so every output cell
        // is NULL and no error surfaces from the safe-cast pass.
        let schema = schema_ref! {
            nullable "ts": TIMESTAMP,
            nullable "n": LONG,
        };
        let inputs: Vec<Option<&str>> = vec![None, None, None];
        let batch = parse_json_impl(&StringArray::from(inputs), schema).unwrap();
        assert_eq!(batch.num_rows(), 3);
        for col in batch.columns() {
            assert_eq!(col.null_count(), 3);
        }
    }

    #[test]
    fn generate_mask_skips_full_file_projection() {
        let fields = (0..3).map(|i| {
            let name = format!("col_{i}");
            let builder = Type::primitive_type_builder(&name, PhysicalType::INT32);
            Arc::new(builder.build().unwrap())
        });
        let builder = Type::group_type_builder("schema").with_fields(fields.collect());
        let footer = SchemaDescriptor::new(Arc::new(builder.build().unwrap()));

        assert_eq!(generate_mask(&footer, &[0, 1, 2]), None);
        assert!(generate_mask(&footer, &[0, 1]).is_some());
    }

    #[test]
    fn simple_mask_indices() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::nullable(logical_name(1), DataType::STRING)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::nullable(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Utf8, true)
                    .with_metadata(arrow_fid(1)),
                ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, true)
                    .with_metadata(arrow_fid(2)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::identity(1),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn test_variant_masks() {
        fn unshredded_variant_parquet_schema() -> ArrowField {
            ArrowField::new(
                "v",
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new("metadata", ArrowDataType::Binary, false),
                        ArrowField::new("value", ArrowDataType::Binary, false),
                    ]
                    .into(),
                ),
                true,
            )
        }
        fn shredded_variant_parquet_schema() -> ArrowField {
            ArrowField::new(
                "v",
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new("metadata", ArrowDataType::Binary, false),
                        ArrowField::new("value", ArrowDataType::Binary, true),
                        ArrowField::new("typed_value", ArrowDataType::Int32, true),
                    ]
                    .into(),
                ),
                true,
            )
        }
        fn incorrect_variant_parquet_schema() -> ArrowField {
            ArrowField::new(
                "v",
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new("field1", ArrowDataType::Binary, false),
                        ArrowField::new("field2", ArrowDataType::Binary, false),
                    ]
                    .into(),
                ),
                true,
            )
        }
        fn scalar_variant_parquet_schema() -> ArrowField {
            ArrowField::new("v", ArrowDataType::Int16, true)
        }
        // Top level variant
        let requested_schema = schema_ref! { nullable "v": (DataType::unshredded_variant()) };
        let unshredded_parquet_schema =
            Arc::new(ArrowSchema::new(vec![unshredded_variant_parquet_schema()]));
        let shredded_parquet_schema =
            Arc::new(ArrowSchema::new(vec![shredded_variant_parquet_schema()]));
        let incorrect_parquet_schema =
            Arc::new(ArrowSchema::new(vec![incorrect_variant_parquet_schema()]));
        let scalar_parquet_schema =
            Arc::new(ArrowSchema::new(vec![scalar_variant_parquet_schema()]));
        let result_unshredded =
            get_requested_indices(&requested_schema, &unshredded_parquet_schema);
        assert!(result_unshredded.is_ok());
        let result_shredded = get_requested_indices(&requested_schema, &shredded_parquet_schema);
        assert!(matches!(result_shredded,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));
        #[cfg(feature = "udt-in-dev")]
        {
            // A UDT backed by an unshredded variant follows the same physical-read validation.
            let udt = crate::schema::UserDefinedType::try_new(
                DataType::unshredded_variant(),
                Default::default(),
            )
            .unwrap();
            let requested_schema = schema_ref! { nullable "v": (udt) };
            assert!(get_requested_indices(&requested_schema, &unshredded_parquet_schema).is_ok());
            let result = get_requested_indices(&requested_schema, &shredded_parquet_schema);
            assert!(matches!(result,
                Err(e) if e.to_string().contains("The default engine does not support shredded reads")));
        }
        let result_incorrect = get_requested_indices(&requested_schema, &incorrect_parquet_schema);
        assert!(matches!(result_incorrect,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));
        let result_scalar = get_requested_indices(&requested_schema, &scalar_parquet_schema);
        assert!(matches!(result_scalar,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));

        // Struct of Variant
        let requested_schema = schema_ref! {
            nullable "struct_v": {
                nullable "v": unshredded_variant(),
            },
        };
        let unshredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "struct_v",
            ArrowDataType::Struct(vec![unshredded_variant_parquet_schema()].into()),
            true,
        )]));
        let shredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "struct_v",
            ArrowDataType::Struct(vec![shredded_variant_parquet_schema()].into()),
            true,
        )]));
        let result_unshredded =
            get_requested_indices(&requested_schema, &unshredded_parquet_schema);
        let result_shredded = get_requested_indices(&requested_schema, &shredded_parquet_schema);
        assert!(result_unshredded.is_ok());
        assert!(matches!(result_shredded,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));
        // Array of Variant
        let requested_schema = schema_ref! {
            nullable "array_v": [ nullable unshredded_variant() ],
        };
        let unshredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "array_v",
            ArrowDataType::List(Arc::new(unshredded_variant_parquet_schema())),
            true,
        )]));
        let shredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "array_v",
            ArrowDataType::List(Arc::new(shredded_variant_parquet_schema())),
            true,
        )]));
        let result_unshredded =
            get_requested_indices(&requested_schema, &unshredded_parquet_schema);
        let result_shredded = get_requested_indices(&requested_schema, &shredded_parquet_schema);
        assert!(result_unshredded.is_ok());
        assert!(matches!(result_shredded,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));

        // Map of Variant
        let requested_schema = schema_ref! {
            nullable "map_v": { STRING => nullable unshredded_variant() },
        };
        let unshredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new_map(
            "map_v",
            "struc_v",
            ArrowField::new("s", ArrowDataType::Utf8, false),
            unshredded_variant_parquet_schema(),
            false,
            false,
        )]));
        let shredded_parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new_map(
            "map_v",
            "struc_v",
            ArrowField::new("s", ArrowDataType::Utf8, false),
            shredded_variant_parquet_schema(),
            false,
            false,
        )]));
        let result_unshredded =
            get_requested_indices(&requested_schema, &unshredded_parquet_schema);
        let result_shredded = get_requested_indices(&requested_schema, &shredded_parquet_schema);
        assert!(result_unshredded.is_ok());
        assert!(matches!(result_shredded,
            Err(e) if e.to_string().contains("The default engine does not support shredded reads")));
    }

    #[test]
    fn ensure_data_types_fails_correctly() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::nullable(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Utf8, true)
                    .with_metadata(arrow_fid(1)),
            ]));
            let res = get_requested_indices(&requested_schema, &parquet_schema);
            assert_result_error_with_message(
                res,
                "Invalid argument error: Incorrect datatype. Expected integer, got Utf8",
            );

            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::nullable(logical_name(1), DataType::STRING)
                    .with_metadata(column_mapping_metadata(1, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false),
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, true),
            ]));
            let res = get_requested_indices(&requested_schema, &parquet_schema);
            assert_result_error_with_message(
                res,
                "Invalid argument error: Incorrect datatype. Expected Utf8, got Int32",
            );
        })
    }

    #[test]
    fn mask_with_map() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(
                    logical_name(0),
                    MapType::new(DataType::INTEGER, DataType::STRING, false),
                )
                .with_metadata(column_mapping_metadata(0, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();

            // The key and value may have field ids not present in the delta schema
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new_map(
                    parquet_name(0, mode),
                    "entries",
                    ArrowField::new("i", ArrowDataType::Int32, false),
                    ArrowField::new("s", ArrowDataType::Utf8, false),
                    false,
                    false,
                )
                .with_metadata(arrow_fid(1)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1];
            let expect_reorder = vec![ReorderIndex::identity(0)];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn simple_reorder_indices() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::nullable(logical_name(1), DataType::STRING)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::nullable(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, true)
                    .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Utf8, true)
                    .with_metadata(arrow_fid(1)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2];
            let expect_reorder = vec![
                ReorderIndex::identity(2),
                ReorderIndex::identity(0),
                ReorderIndex::identity(1),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        })
    }

    #[test]
    fn simple_nullable_field_missing() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::nullable(logical_name(1), DataType::STRING)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::nullable(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, true)
                    .with_metadata(arrow_fid(2)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1];
            let expected_arrow_field = requested_schema
                .field(parquet_name(1, mode))
                .unwrap()
                .try_into_arrow()
                .unwrap();
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::identity(2),
                ReorderIndex::missing(1, Arc::new(expected_arrow_field)),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn get_requested_indices_by_id_only() {
        let requested_schema = schema! {
            (StructField::not_null("i_logical", DataType::INTEGER)
                .with_metadata(kernel_fid_and_name(1, "i_physical"))),
            (StructField::nullable("s_logical", DataType::STRING)
                .with_metadata(kernel_fid_and_name(2, "s_physical"))),
            (StructField::nullable("i2_logical", DataType::INTEGER)
                .with_metadata(kernel_fid_and_name(3, "i2_physical"))),
        }
        .make_physical(ColumnMappingMode::Id)
        .unwrap()
        .into();
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("not-i", ArrowDataType::Int32, false).with_metadata(arrow_fid(1)),
            ArrowField::new("not-i2", ArrowDataType::Int32, true).with_metadata(arrow_fid(3)),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask = vec![0, 1];
        let expected_arrow_field = requested_schema
            .field("s_physical")
            .unwrap()
            .try_into_arrow()
            .unwrap();
        let expect_reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::identity(2),
            ReorderIndex::missing(1, Arc::new(expected_arrow_field)),
        ];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    #[test]
    fn get_requested_indices_by_id_falls_back_to_name() {
        let requested_schema = schema! {
            (StructField::not_null("i_logical", DataType::INTEGER)
                .with_metadata(kernel_fid_and_name(1, "i_physical"))),
            (StructField::nullable("s_logical", DataType::STRING)
                .with_metadata(kernel_fid_and_name(2, "s_physical"))),
            (StructField::nullable("i2_logical", DataType::INTEGER)
                .with_metadata(kernel_fid_and_name(3, "i2_physical"))),
        }
        .make_physical(ColumnMappingMode::Id)
        .unwrap()
        .into();
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("i_logical", ArrowDataType::Int32, false).with_metadata(arrow_fid(1)),
            ArrowField::new("i2_physical", ArrowDataType::Int32, true).with_metadata(arrow_fid(3)),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask = vec![0, 1];
        let expected_arrow_field = requested_schema
            .field("s_physical")
            .unwrap()
            .try_into_arrow()
            .unwrap();
        let expect_reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::identity(2),
            ReorderIndex::missing(1, Arc::new(expected_arrow_field)),
        ];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    fn nested_parquet_schema(mode: ColumnMappingMode) -> ArrowSchemaRef {
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                .with_metadata(arrow_fid(1)),
            ArrowField::new(
                parquet_name(3, mode),
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new(parquet_name(4, mode), ArrowDataType::Int32, false)
                            .with_metadata(arrow_fid(4)),
                        ArrowField::new(parquet_name(5, mode), ArrowDataType::Utf8, false)
                            .with_metadata(arrow_fid(5)),
                    ]
                    .into(),
                ),
                false,
            )
            .with_metadata(arrow_fid(3)),
            ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, false)
                .with_metadata(arrow_fid(2)),
        ]))
    }

    #[test]
    fn test_match_parquet_fields_filters_metadata_columns() {
        let kernel_schema = schema! {
            not_null "regular_field": INTEGER,
            (StructField::create_metadata_column(
                "row_index",
                MetadataColumnSpec::RowIndex,
            )),
            nullable "another_field": STRING,
        };

        let parquet_fields: ArrowFields = vec![
            ArrowField::new("regular_field", ArrowDataType::Int32, false),
            ArrowField::new("row_index", ArrowDataType::Int64, false),
            ArrowField::new("another_field", ArrowDataType::Utf8, true),
        ]
        .into();

        let matched_fields: Vec<_> =
            match_parquet_fields(&kernel_schema, &parquet_fields).collect();

        assert_eq!(matched_fields.len(), 3);

        // First field (regular_field) should have kernel_field_info
        assert!(matched_fields[0].kernel_field_info.is_some());
        assert_eq!(matched_fields[0].parquet_field.name(), "regular_field");

        // Second field (row_index metadata column) should have None for kernel_field_info
        assert!(matched_fields[1].kernel_field_info.is_none());
        assert_eq!(matched_fields[1].parquet_field.name(), "row_index");

        // Third field (another_field) should have kernel_field_info
        assert!(matched_fields[2].kernel_field_info.is_some());
        assert_eq!(matched_fields[2].parquet_field.name(), "another_field");
    }

    #[test]
    fn test_ordering_needs_row_indexes() {
        // Test case 1: No row index needed
        let ordering_no_row_index = vec![
            ReorderIndex::identity(0),
            ReorderIndex::cast(1, ArrowDataType::Int64),
            ReorderIndex::missing(
                2,
                Arc::new(ArrowField::new("missing", ArrowDataType::Utf8, true)),
            ),
        ];
        assert!(!ordering_needs_row_indexes(&ordering_no_row_index));

        // Test case 2: Row index needed at top level
        let ordering_with_row_index = vec![
            ReorderIndex::identity(0),
            ReorderIndex::row_index(
                1,
                Arc::new(ArrowField::new("row_idx", ArrowDataType::Int64, false)),
            ),
        ];
        assert!(ordering_needs_row_indexes(&ordering_with_row_index));

        // Test case 3: Empty ordering
        assert!(!ordering_needs_row_indexes(&[]));
    }

    #[test]
    fn test_reorder_struct_array_missing_row_indexes() {
        // Test that we get a proper error when row indexes are needed but not provided
        let arry = make_struct_array();
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::row_index(
                1,
                Arc::new(ArrowField::new("row_idx", ArrowDataType::Int64, false)),
            ),
        ];

        let result = reorder_struct_array(arry, &reorder, None, None);
        assert_result_error_with_message(
            result,
            "Row index column requested but row index iterator not provided",
        );
    }

    #[test]
    fn test_reorder_struct_array_with_row_indexes() {
        // Test that row indexes work when properly provided
        let arry = make_struct_array();
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::row_index(
                1,
                Arc::new(ArrowField::new("row_idx", ArrowDataType::Int64, false)),
            ),
        ];

        // Create a mock row index iterator
        #[allow(clippy::single_range_in_vec_init)]
        let mut row_indexes = vec![(0..4)].into_iter().flatten();

        let ordered = reorder_struct_array(arry, &reorder, Some(&mut row_indexes), None).unwrap();
        assert_eq!(ordered.column_names(), vec!["b", "row_idx"]);

        // Verify the row index column contains the expected values
        let row_idx_col = ordered.column(1).as_primitive::<Int64Type>();
        assert_eq!(row_idx_col.values(), &[0, 1, 2, 3]);
    }

    #[test]
    fn simple_row_index_field() {
        let requested_schema = schema_ref! {
            not_null "i": INTEGER,
            (StructField::create_metadata_column("my_row_index", MetadataColumnSpec::RowIndex)),
            nullable "i2": INTEGER,
        };
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("i", ArrowDataType::Int32, false),
            ArrowField::new("i2", ArrowDataType::Int32, true),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask = vec![0, 1];
        let mut arrow_row_index_field =
            ArrowField::new("my_row_index", ArrowDataType::Int64, false);
        arrow_row_index_field.set_metadata(HashMap::from([(
            "delta.metadataSpec".to_string(),
            "row_index".to_string(),
        )]));
        let expect_reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::identity(2),
            ReorderIndex::row_index(1, Arc::new(arrow_row_index_field)),
        ];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    #[test]
    fn simple_file_path_field() {
        let requested_schema = schema_ref! {
            not_null "i": INTEGER,
            (StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath)),
            nullable "i2": INTEGER,
        };
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("i", ArrowDataType::Int32, false),
            ArrowField::new("i2", ArrowDataType::Int32, true),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask = vec![0, 1];
        let mut arrow_file_path_field = ArrowField::new("_file", ArrowDataType::Utf8, false);
        arrow_file_path_field.set_metadata(HashMap::from([(
            "delta.metadataSpec".to_string(),
            "_file".to_string(),
        )]));
        let expect_reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::identity(2),
            ReorderIndex::file_path(1, Arc::new(arrow_file_path_field)),
        ];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    #[test]
    fn test_reorder_struct_array_with_file_path() {
        // Test that file paths work when properly provided
        let arry = make_struct_array();
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::file_path(
                1,
                Arc::new(ArrowField::new("_file", ArrowDataType::Utf8, false)),
            ),
        ];

        let file_location = "s3://bucket/path/to/file.parquet";
        let ordered = reorder_struct_array(arry, &reorder, None, Some(file_location)).unwrap();
        assert_eq!(ordered.column_names(), vec!["b", "_file"]);

        // Verify the file path column is a plain StringArray with the path repeated for each row.
        let file_path_col = ordered.column(1);
        let string_array = file_path_col
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("Expected StringArray");
        assert_eq!(string_array.len(), 4);
        assert!(string_array.iter().all(|v| v == Some(file_location)));
    }

    #[test]
    fn test_reorder_struct_array_missing_file_path() {
        // Test that error occurs when file path is requested but not provided
        let arry = make_struct_array();
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::file_path(
                1,
                Arc::new(ArrowField::new("_file", ArrowDataType::Utf8, false)),
            ),
        ];

        let result = reorder_struct_array(arry, &reorder, None, None);
        assert_result_error_with_message(
            result,
            "File path column requested but file location not provided",
        );
    }

    #[test]
    fn test_row_index_builder_no_skipping() {
        let row_groups = vec![
            create_mock_row_group(5), // 5 rows: indexes 0-4
            create_mock_row_group(3), // 3 rows: indexes 5-7
            create_mock_row_group(4), // 4 rows: indexes 8-11
        ];

        let builder = RowIndexBuilder::new(&row_groups);
        let row_indexes: Vec<i64> = builder.build().unwrap().collect();

        // Should produce consecutive indexes from 0 to 11
        assert_eq!(row_indexes, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
    }

    #[test]
    fn test_row_index_builder_with_skipping() {
        let row_groups = vec![
            create_mock_row_group(5), // 5 rows: indexes 0-4
            create_mock_row_group(3), // 3 rows: indexes 5-7 (will be skipped)
            create_mock_row_group(4), // 4 rows: indexes 8-11
            create_mock_row_group(2), // 2 rows: indexes 12-13 (will be skipped)
        ];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[0, 2]);

        let row_indexes: Vec<i64> = builder.build().unwrap().collect();

        // Should produce indexes from row groups 0 and 2: [0-4] and [8-11]
        assert_eq!(row_indexes, vec![0, 1, 2, 3, 4, 8, 9, 10, 11]);
    }

    #[test]
    fn test_row_index_builder_single_row_group() {
        let row_groups = vec![create_mock_row_group(7)];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[0]);

        let row_indexes: Vec<i64> = builder.build().unwrap().collect();

        assert_eq!(row_indexes, vec![0, 1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn test_row_index_builder_empty_selection() {
        let row_groups = vec![create_mock_row_group(3), create_mock_row_group(2)];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[]);

        let row_indexes: Vec<i64> = builder.build().unwrap().collect();

        // Should produce no indexes
        assert_eq!(row_indexes, Vec::<i64>::new());
    }

    #[test]
    fn test_row_index_builder_out_of_order_selection() {
        let row_groups = vec![
            create_mock_row_group(2), // 2 rows: indexes 0-1
            create_mock_row_group(3), // 3 rows: indexes 2-4
            create_mock_row_group(1), // 1 row: index 5
        ];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[2, 0]);

        let row_indexes: Vec<i64> = builder.build().unwrap().collect();

        // Should produce indexes in the order specified: group 2 first, then group 0
        assert_eq!(row_indexes, vec![5, 0, 1]);
    }

    #[test]
    fn test_row_index_builder_out_of_bounds_row_group_ordinals() {
        let row_groups = vec![create_mock_row_group(2)];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[1]);

        let result = builder.build();
        assert_result_error_with_message(result, "Row group ordinal 1 is out of bounds");
    }

    #[test]
    fn test_row_index_builder_duplicate_row_group_ordinals() {
        let row_groups = vec![create_mock_row_group(2), create_mock_row_group(3)];

        let mut builder = RowIndexBuilder::new(&row_groups);
        builder.select_row_groups(&[1, 1]);

        let result = builder.build();
        assert_result_error_with_message(result, "Found duplicate row group ordinal");
    }

    #[test]
    fn nested_indices() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(
                    logical_name(3),
                    schema! {
                        (StructField::not_null(logical_name(4), DataType::INTEGER)
                            .with_metadata(column_mapping_metadata(4, mode))),
                        (StructField::not_null(logical_name(5), DataType::STRING)
                            .with_metadata(column_mapping_metadata(5, mode))),
                    },
                )
                .with_metadata(column_mapping_metadata(3, mode))),
                (StructField::not_null(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = nested_parquet_schema(mode);
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2, 3];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::nested(
                    1,
                    vec![ReorderIndex::identity(0), ReorderIndex::identity(1)],
                ),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }
    #[test]
    fn nested_indices_reorder() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(
                    logical_name(3),
                    schema! {
                        (StructField::not_null(logical_name(5), DataType::STRING)
                            .with_metadata(column_mapping_metadata(5, mode))),
                        (StructField::not_null(logical_name(4), DataType::INTEGER)
                            .with_metadata(column_mapping_metadata(4, mode))),
                    },
                )
                .with_metadata(column_mapping_metadata(3, mode))),
                (StructField::not_null(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = nested_parquet_schema(mode);
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2, 3];
            let expect_reorder = vec![
                ReorderIndex::identity(2),
                ReorderIndex::nested(
                    0,
                    vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
                ),
                ReorderIndex::identity(1),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn nested_indices_mask_inner() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(
                    logical_name(3),
                    schema! {
                        (StructField::not_null(logical_name(4), DataType::INTEGER)
                            .with_metadata(column_mapping_metadata(4, mode))),
                    },
                )
                .with_metadata(column_mapping_metadata(3, mode))),
                (StructField::not_null(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = nested_parquet_schema(mode);
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 3];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::nested(1, vec![ReorderIndex::identity(0)]),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        })
    }

    #[test]
    fn unmatched_struct_before_selected_leaf_ordering() {
        // Regression: when a struct with no matching children appears BEFORE a selected
        // leaf in parquet order, the Missing entry must be deferred so the leaf's
        // Identity entry gets the correct parquet_position in reorder_struct_array.
        let requested_schema: SchemaRef = schema_ref! {
            nullable "a": LONG,
            nullable "stats": {
                nullable "age": LONG,
            },
        };
        // Parquet has stats BEFORE a
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new(
                "stats",
                ArrowDataType::Struct(
                    vec![ArrowField::new("id", ArrowDataType::Int64, true)].into(),
                ),
                true,
            ),
            ArrowField::new("a", ArrowDataType::Int64, true),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        // Only "a" should be in the mask (leaf index 1, after stats.id at index 0)
        assert_eq!(mask_indices, vec![1]);
        let expected_stats_field = Arc::new(
            requested_schema
                .field("stats")
                .unwrap()
                .try_into_arrow()
                .unwrap(),
        );
        // Identity for "a" must come FIRST (parquet_position 0), then Missing for stats
        assert_eq!(
            reorder_indices,
            vec![
                ReorderIndex::identity(0),
                ReorderIndex::missing(1, expected_stats_field),
            ]
        );
    }

    #[test]
    fn simple_list_mask() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(logical_name(2), ArrayType::new(DataType::INTEGER, false))
                    .with_metadata(column_mapping_metadata(2, mode))),
                (StructField::not_null(logical_name(3), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(3, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(1)),
                ArrowField::new(
                    parquet_name(2, mode),
                    ArrowDataType::List(Arc::new(ArrowField::new(
                        "nested",
                        ArrowDataType::Int32,
                        false,
                    ))),
                    false,
                )
                .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(3)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::identity(1),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn list_element_cast_propagates_invalid_nested_ids_error() {
        let requested_schema: SchemaRef = schema! {
            (StructField::not_null("values", ArrayType::new(DataType::LONG, false)).with_metadata(
                [(
                    ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
                    MetadataValue::String("not a json object".to_string()),
                )],
            )),
        }
        .into();
        let parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "values",
            ArrowDataType::List(Arc::new(ArrowField::new(
                "element",
                ArrowDataType::Int32,
                false,
            ))),
            false,
        )]));

        assert_result_error_with_message(
            get_requested_indices(&requested_schema, &parquet_schema),
            "must be a JSON object",
        );
    }

    #[rstest]
    #[case::list(
        ArrowDataType::List(arrow_list_element(ArrowDataType::Int32)),
        ArrowDataType::List(arrow_list_element(ArrowDataType::Int64))
    )]
    #[case::large_list(
        ArrowDataType::LargeList(arrow_list_element(ArrowDataType::Int32)),
        ArrowDataType::LargeList(arrow_list_element(ArrowDataType::Int64))
    )]
    #[case::list_view(
        ArrowDataType::ListView(arrow_list_element(ArrowDataType::Int32)),
        ArrowDataType::ListView(arrow_list_element(ArrowDataType::Int64))
    )]
    #[case::large_list_view(
        ArrowDataType::LargeListView(arrow_list_element(ArrowDataType::Int32)),
        ArrowDataType::LargeListView(arrow_list_element(ArrowDataType::Int64))
    )]
    fn list_element_cast_preserves_physical_wrapper(
        #[case] physical_type: ArrowDataType,
        #[case] expected_type: ArrowDataType,
    ) {
        let requested_schema: SchemaRef = schema! {
            (StructField::not_null("values", ArrayType::new(DataType::LONG, true))),
        }
        .into();
        let parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "values",
            physical_type,
            false,
        )]));

        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();

        assert_eq!(mask_indices, vec![0]);
        assert_eq!(reorder_indices, vec![ReorderIndex::cast(0, expected_type)]);
    }

    #[test]
    fn nested_list_element_cast_preserves_each_physical_wrapper() {
        let requested_schema: SchemaRef = schema! {
            (StructField::not_null(
                "values",
                ArrayType::new(ArrayType::new(DataType::LONG, true), true),
            )),
        }
        .into();
        let physical_type = ArrowDataType::LargeList(arrow_list_element(ArrowDataType::ListView(
            arrow_list_element(ArrowDataType::Int32),
        )));
        let parquet_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "values",
            physical_type,
            false,
        )]));
        let expected_type = ArrowDataType::LargeList(arrow_list_element(ArrowDataType::ListView(
            arrow_list_element(ArrowDataType::Int64),
        )));

        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();

        assert_eq!(mask_indices, vec![0]);
        assert_eq!(reorder_indices, vec![ReorderIndex::cast(0, expected_type)]);
    }

    fn arrow_list_element(data_type: ArrowDataType) -> Arc<ArrowField> {
        Arc::new(ArrowField::new("element", data_type, true))
    }

    #[test]
    fn list_skip_earlier_element() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), ArrayType::new(DataType::INTEGER, false))
                    .with_metadata(column_mapping_metadata(1, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(
                    parquet_name(1, mode),
                    ArrowDataType::List(Arc::new(
                        ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, false)
                            .with_metadata(arrow_fid(2)),
                    )),
                    false,
                )
                .with_metadata(arrow_fid(1)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![1];
            let expect_reorder = vec![ReorderIndex::identity(0)];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn nested_indices_list() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(0), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(0, mode))),
                (StructField::not_null(
                    logical_name(1),
                    ArrayType::new(
                        schema! {
                            (StructField::not_null(logical_name(3), DataType::INTEGER)
                                .with_metadata(column_mapping_metadata(3, mode))),
                            (StructField::not_null(logical_name(4), DataType::STRING)
                                .with_metadata(column_mapping_metadata(4, mode))),
                        },
                        false,
                    ),
                )
                .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(0, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(0)),
                ArrowField::new(
                    parquet_name(1, mode),
                    ArrowDataType::List(Arc::new(ArrowField::new(
                        "nested",
                        ArrowDataType::Struct(
                            vec![
                                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                                    .with_metadata(arrow_fid(3)),
                                ArrowField::new(parquet_name(4, mode), ArrowDataType::Utf8, false)
                                    .with_metadata(arrow_fid(4)),
                            ]
                            .into(),
                        ),
                        false,
                    ))),
                    false,
                )
                .with_metadata(arrow_fid(1)),
                ArrowField::new(parquet_name(2, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(2)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 2, 3];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::nested(
                    1,
                    vec![ReorderIndex::identity(0), ReorderIndex::identity(1)],
                ),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn nested_indices_unselected_list() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(logical_name(3), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(3, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(1)),
                ArrowField::new(
                    parquet_name(2, mode),
                    ArrowDataType::List(Arc::new(ArrowField::new(
                        "nested",
                        ArrowDataType::Struct(
                            vec![
                                ArrowField::new(parquet_name(4, mode), ArrowDataType::Int32, false)
                                    .with_metadata(arrow_fid(4)),
                                ArrowField::new(parquet_name(5, mode), ArrowDataType::Utf8, false)
                                    .with_metadata(arrow_fid(5)),
                            ]
                            .into(),
                        ),
                        false,
                    ))),
                    false,
                )
                .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(3)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 3];
            let expect_reorder = vec![ReorderIndex::identity(0), ReorderIndex::identity(1)];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn nested_indices_list_mask_inner() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(
                    logical_name(2),
                    ArrayType::new(
                        schema! {
                            (StructField::not_null(logical_name(4), DataType::INTEGER)
                                .with_metadata(column_mapping_metadata(4, mode))),
                        },
                        false,
                    ),
                )
                .with_metadata(column_mapping_metadata(2, mode))),
                (StructField::not_null(logical_name(3), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(3, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(1)),
                ArrowField::new(
                    parquet_name(2, mode),
                    ArrowDataType::List(Arc::new(ArrowField::new(
                        "nested",
                        ArrowDataType::Struct(
                            vec![
                                ArrowField::new(parquet_name(4, mode), ArrowDataType::Int32, false)
                                    .with_metadata(arrow_fid(4)),
                                ArrowField::new(parquet_name(5, mode), ArrowDataType::Utf8, false)
                                    .with_metadata(arrow_fid(5)),
                            ]
                            .into(),
                        ),
                        false,
                    ))),
                    false,
                )
                .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(3)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 1, 3];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::nested(1, vec![ReorderIndex::identity(0)]),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn nested_indices_list_mask_inner_reorder() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(
                    logical_name(2),
                    ArrayType::new(
                        schema! {
                            (StructField::not_null(logical_name(6), DataType::STRING)
                                .with_metadata(column_mapping_metadata(6, mode))),
                            (StructField::not_null(logical_name(5), DataType::INTEGER)
                                .with_metadata(column_mapping_metadata(5, mode))),
                        },
                        false,
                    ),
                )
                .with_metadata(column_mapping_metadata(2, mode))),
                (StructField::not_null(logical_name(3), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(3, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(1)),
                ArrowField::new(
                    parquet_name(2, mode),
                    ArrowDataType::List(Arc::new(ArrowField::new(
                        "nested",
                        ArrowDataType::Struct(
                            vec![
                                ArrowField::new(parquet_name(4, mode), ArrowDataType::Int32, false)
                                    .with_metadata(arrow_fid(4)),
                                ArrowField::new(parquet_name(5, mode), ArrowDataType::Int32, false)
                                    .with_metadata(arrow_fid(5)),
                                ArrowField::new(parquet_name(6, mode), ArrowDataType::Utf8, false)
                                    .with_metadata(arrow_fid(6)),
                            ]
                            .into(),
                        ),
                        false,
                    ))),
                    false,
                )
                .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(3)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![0, 2, 3, 4];
            let expect_reorder = vec![
                ReorderIndex::identity(0),
                ReorderIndex::nested(
                    1,
                    vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
                ),
                ReorderIndex::identity(2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn skipped_struct() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::not_null(logical_name(1), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::not_null(
                    logical_name(2),
                    schema! {
                        (StructField::not_null(logical_name(4), DataType::INTEGER)
                            .with_metadata(column_mapping_metadata(4, mode))),
                        (StructField::not_null(logical_name(5), DataType::STRING)
                            .with_metadata(column_mapping_metadata(5, mode))),
                    },
                )
                .with_metadata(column_mapping_metadata(2, mode))),
                (StructField::not_null(logical_name(3), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(3, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new(
                    "skipped",
                    ArrowDataType::Struct(
                        vec![
                            ArrowField::new(parquet_name(7, mode), ArrowDataType::Int32, false)
                                .with_metadata(arrow_fid(7)),
                            ArrowField::new(parquet_name(8, mode), ArrowDataType::Utf8, false)
                                .with_metadata(arrow_fid(8)),
                        ]
                        .into(),
                    ),
                    false,
                )
                .with_metadata(arrow_fid(6)),
                ArrowField::new(parquet_name(3, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(3)),
                ArrowField::new(
                    parquet_name(2, mode),
                    ArrowDataType::Struct(
                        vec![
                            ArrowField::new(parquet_name(4, mode), ArrowDataType::Int32, false)
                                .with_metadata(arrow_fid(4)),
                            ArrowField::new(parquet_name(5, mode), ArrowDataType::Utf8, false)
                                .with_metadata(arrow_fid(5)),
                        ]
                        .into(),
                    ),
                    false,
                )
                .with_metadata(arrow_fid(2)),
                ArrowField::new(parquet_name(1, mode), ArrowDataType::Int32, false)
                    .with_metadata(arrow_fid(1)),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask = vec![2, 3, 4, 5];
            let expect_reorder = vec![
                ReorderIndex::identity(2),
                ReorderIndex::nested(
                    1,
                    vec![ReorderIndex::identity(0), ReorderIndex::identity(1)],
                ),
                ReorderIndex::identity(0),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn reorder_map_with_structs() {
        let requested_schema = schema_ref! {
            not_null "i": INTEGER,
            not_null "map": {
                { not_null "k1": STRING, not_null "k2": STRING }
                    => not_null { not_null "v2": STRING, not_null "v1": STRING }
            },
        };
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("i", ArrowDataType::Int32, false),
            ArrowField::new_map(
                "map",
                "entries",
                ArrowField::new(
                    "i",
                    ArrowDataType::Struct(
                        vec![
                            ArrowField::new("k1", ArrowDataType::Utf8, false),
                            ArrowField::new("k2", ArrowDataType::Utf8, false),
                        ]
                        .into(),
                    ),
                    false,
                ),
                ArrowField::new(
                    "v",
                    ArrowDataType::Struct(
                        vec![
                            ArrowField::new("v1", ArrowDataType::Utf8, false),
                            ArrowField::new("v2", ArrowDataType::Utf8, false),
                        ]
                        .into(),
                    ),
                    false,
                ),
                false,
                false,
            ),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask = vec![0, 1, 2, 3, 4];
        let expect_reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::nested(
                1,
                vec![
                    ReorderIndex::identity(0), // key does not need re-ordering
                    ReorderIndex::nested(
                        1,
                        vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
                    ),
                ],
            ),
        ];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    fn make_struct_array() -> StructArray {
        let boolean = Arc::new(BooleanArray::from(vec![false, false, true, true]));
        let int = Arc::new(Int32Array::from(vec![42, 28, 19, 31]));
        StructArray::from(vec![
            (
                Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
                boolean.clone() as ArrowArrayRef,
            ),
            (
                Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
                int.clone() as ArrowArrayRef,
            ),
        ])
    }

    #[test]
    fn simple_reorder_struct() {
        let arry = make_struct_array();
        let reorder = vec![ReorderIndex::identity(1), ReorderIndex::identity(0)];
        let ordered = reorder_struct_array(arry, &reorder, None, None).unwrap();
        assert_eq!(ordered.column_names(), vec!["c", "b"]);
    }

    #[test]
    fn nested_reorder_struct() {
        let arry1 = Arc::new(make_struct_array());
        let arry2 = Arc::new(make_struct_array());
        let fields: ArrowFields = vec![
            Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
            Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
        ]
        .into();
        let nested = StructArray::from(vec![
            (
                Arc::new(ArrowField::new(
                    "struct1",
                    ArrowDataType::Struct(fields.clone()),
                    false,
                )),
                arry1 as ArrowArrayRef,
            ),
            (
                Arc::new(ArrowField::new(
                    "struct2",
                    ArrowDataType::Struct(fields),
                    false,
                )),
                arry2 as ArrowArrayRef,
            ),
        ]);
        let reorder = vec![
            ReorderIndex::nested(
                1,
                vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
            ),
            ReorderIndex::nested(
                0,
                vec![
                    ReorderIndex::identity(0),
                    ReorderIndex::identity(1),
                    ReorderIndex::missing(
                        2,
                        Arc::new(ArrowField::new("s", ArrowDataType::Utf8, true)),
                    ),
                ],
            ),
        ];
        let ordered = reorder_struct_array(nested, &reorder, None, None).unwrap();
        assert_eq!(ordered.column_names(), vec!["struct2", "struct1"]);
        let ordered_s2 = ordered.column(0).as_struct();
        assert_eq!(ordered_s2.column_names(), vec!["b", "c", "s"]);
        let ordered_s1 = ordered.column(1).as_struct();
        assert_eq!(ordered_s1.column_names(), vec!["c", "b"]);
    }

    #[test]
    fn reorder_list_of_struct() {
        let boolean = Arc::new(BooleanArray::from(vec![
            false, false, true, true, false, true,
        ]));
        let int = Arc::new(Int32Array::from(vec![42, 28, 19, 31, 0, 3]));
        let list_sa = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
                boolean.clone() as ArrowArrayRef,
            ),
            (
                Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
                int.clone() as ArrowArrayRef,
            ),
        ]);
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, 3, 6]));
        let list_field = ArrowField::new("item", list_sa.data_type().clone(), false);
        let list = Arc::new(GenericListArray::new(
            Arc::new(list_field),
            offsets,
            Arc::new(list_sa),
            None,
        ));
        let fields: ArrowFields = vec![
            Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
            Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
        ]
        .into();
        let list_dt = Arc::new(ArrowField::new(
            "list",
            ArrowDataType::new_list(ArrowDataType::Struct(fields), false),
            false,
        ));
        let struct_array = StructArray::from(vec![(list_dt, list as ArrowArrayRef)]);
        let reorder = vec![ReorderIndex::nested(
            0,
            vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
        )];
        let ordered = reorder_struct_array(struct_array, &reorder, None, None).unwrap();
        let ordered_list_col = ordered.column(0).as_list::<i32>();
        for i in 0..ordered_list_col.len() {
            let array_item = ordered_list_col.value(i);
            let struct_item = array_item.as_struct();
            assert_eq!(struct_item.column_names(), vec!["c", "b"]);
        }
    }

    // Reorder must keep a nullable list column nullable, for both List and LargeList.
    #[rstest]
    #[case::list(false)]
    #[case::large_list(true)]
    fn reorder_nullable_list_of_non_nullable_struct_with_null_rows(#[case] large_list: bool) {
        if large_list {
            reorder_nullable_list_preserves_outer_nullability::<i64>();
        } else {
            reorder_nullable_list_preserves_outer_nullability::<i32>();
        }
    }

    fn reorder_nullable_list_preserves_outer_nullability<O: OffsetSizeTrait>() {
        // Row 0 holds two elements; row 1 is a null list entry.
        let boolean = Arc::new(BooleanArray::from(vec![false, true])) as ArrowArrayRef;
        let int = Arc::new(Int32Array::from(vec![42, 28])) as ArrowArrayRef;
        let list_sa = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
                boolean,
            ),
            (
                Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
                int,
            ),
        ]);
        let offsets = OffsetBuffer::<O>::from_lengths([2, 0]);
        let item_field = Arc::new(ArrowField::new("item", list_sa.data_type().clone(), false));
        let nulls = NullBuffer::from(vec![true, false]);
        let list = Arc::new(
            GenericListArray::<O>::try_new(item_field, offsets, Arc::new(list_sa), Some(nulls))
                .unwrap(),
        );
        let list_field = Arc::new(ArrowField::new("list", list.data_type().clone(), true));
        let struct_array = StructArray::from(vec![(list_field, list as ArrowArrayRef)]);
        let reorder = vec![ReorderIndex::nested(
            0,
            vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
        )];

        let ordered = reorder_struct_array(struct_array, &reorder, None, None).unwrap();

        assert!(ordered.fields()[0].is_nullable());
        let ordered_list_col = ordered.column(0).as_list::<O>();
        assert!(!ordered_list_col.is_null(0));
        assert!(ordered_list_col.is_null(1));
        // The reordered column stays a list whose element struct is non-nullable.
        assert!(matches!(
            ordered.fields()[0].data_type(),
            ArrowDataType::List(f) | ArrowDataType::LargeList(f) if !f.is_nullable()
        ));
        let present = ordered_list_col.value(0);
        assert_eq!(present.as_struct().column_names(), vec!["c", "b"]);
    }

    // Reorder must preserve the physical ListView/LargeListView wrapper and the element field's
    // declared nullability and metadata.
    #[rstest]
    #[case::list_view(false)]
    #[case::large_list_view(true)]
    fn reorder_list_view_of_struct(#[case] large_list_view: bool) {
        if large_list_view {
            reorder_list_view_of_struct_case::<i64>();
        } else {
            reorder_list_view_of_struct_case::<i32>();
        }
    }

    fn reorder_list_view_of_struct_case<O: OffsetSizeTrait>() {
        let boolean = Arc::new(BooleanArray::from(vec![false, true, false])) as ArrowArrayRef;
        let int = Arc::new(Int32Array::from(vec![42, 28, 19])) as ArrowArrayRef;
        let values = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("b", ArrowDataType::Boolean, false)),
                boolean,
            ),
            (
                Arc::new(ArrowField::new("c", ArrowDataType::Int32, false)),
                int,
            ),
        ]);
        // Deliberately non-contiguous, descending offsets: row 0 starts at value 1, row 1 is a
        // null entry, row 2 reads value 0. Reordering must leave both buffers untouched.
        let offsets = ScalarBuffer::<O>::from(vec![
            O::from_usize(1).unwrap(),
            O::from_usize(0).unwrap(),
            O::from_usize(0).unwrap(),
        ]);
        let sizes = ScalarBuffer::<O>::from(vec![
            O::from_usize(2).unwrap(),
            O::from_usize(0).unwrap(),
            O::from_usize(1).unwrap(),
        ]);
        let nulls = NullBuffer::from(vec![true, false, true]);
        // The element field is declared nullable and carries metadata, but no element is null.
        // Reorder must preserve both rather than inferring them from the data.
        let item_field = Arc::new(
            ArrowField::new("item", values.data_type().clone(), true).with_metadata(HashMap::from(
                [("custom".to_string(), "metadata".to_string())],
            )),
        );
        let list_view = Arc::new(
            GenericListViewArray::<O>::try_new(
                item_field,
                offsets.clone(),
                sizes.clone(),
                Arc::new(values),
                Some(nulls),
            )
            .unwrap(),
        );
        let list_field = Arc::new(ArrowField::new("list", list_view.data_type().clone(), true));
        let struct_array = StructArray::from(vec![(list_field, list_view as ArrowArrayRef)]);
        let reorder = vec![ReorderIndex::nested(
            0,
            vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
        )];

        let ordered = reorder_struct_array(struct_array, &reorder, None, None).unwrap();

        assert!(ordered.fields()[0].is_nullable());
        let ordered_list_view = ordered.column(0).as_list_view::<O>();
        assert_eq!(ordered_list_view.offsets(), &offsets);
        assert_eq!(ordered_list_view.sizes(), &sizes);
        assert!(!ordered_list_view.is_null(0));
        assert!(ordered_list_view.is_null(1));
        assert!(!ordered_list_view.is_null(2));
        assert_eq!(
            matches!(
                ordered.fields()[0].data_type(),
                ArrowDataType::LargeListView(_)
            ),
            O::IS_LARGE
        );
        let element_field = match ordered.fields()[0].data_type() {
            ArrowDataType::ListView(f) | ArrowDataType::LargeListView(f) => f,
            other => panic!("expected a list view field, got {other:?}"),
        };
        assert_eq!(element_field.name(), "item");
        assert!(element_field.is_nullable());
        assert_eq!(
            element_field.metadata().get("custom").map(String::as_str),
            Some("metadata")
        );

        let first = ordered_list_view.value(0).as_struct().clone();
        assert_eq!(first.column_names(), vec!["c", "b"]);
        let c = first.column(0).as_primitive::<Int32Type>();
        assert_eq!(c.len(), 2);
        assert_eq!((c.value(0), c.value(1)), (28, 19));
        let b = first.column(1).as_boolean();
        assert_eq!(b.len(), 2);
        assert_eq!((b.value(0), b.value(1)), (true, false));

        let third = ordered_list_view.value(2).as_struct().clone();
        let c = third.column(0).as_primitive::<Int32Type>();
        assert_eq!(c.len(), 1);
        assert_eq!(c.value(0), 42);
    }

    #[test]
    fn reorder_list_view_rejects_non_struct_values() {
        let values = Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrowArrayRef;
        let offsets = ScalarBuffer::<i32>::from(vec![0, 1, 2]);
        let sizes = ScalarBuffer::<i32>::from(vec![1, 1, 1]);
        let item_field = Arc::new(ArrowField::new("item", ArrowDataType::Int32, false));
        let list_view = Arc::new(
            GenericListViewArray::<i32>::try_new(item_field, offsets, sizes, values, None).unwrap(),
        );
        let list_field = Arc::new(ArrowField::new("list", list_view.data_type().clone(), true));
        let struct_array = StructArray::from(vec![(list_field, list_view as ArrowArrayRef)]);
        let reorder = vec![ReorderIndex::nested(
            0,
            vec![ReorderIndex::cast(0, ArrowDataType::Int64)],
        )];

        let err = reorder_struct_array(struct_array, &reorder, None, None)
            .expect_err("non-struct list view values should be rejected");
        assert!(err.to_string().contains("should have had struct child"));
    }

    // boy howdy this is more complicated than expected
    fn build_arrow_map() -> MapArray {
        let key_struct_builder = StructBuilder::from_fields(
            ArrowFields::from(vec![
                ArrowField::new("k1", ArrowDataType::Int32, false),
                ArrowField::new("k2", ArrowDataType::Int32, false),
            ]),
            1,
        );
        let value_struct_builder = StructBuilder::from_fields(
            ArrowFields::from(vec![
                ArrowField::new("v1", ArrowDataType::Int32, false),
                ArrowField::new("v2", ArrowDataType::Int32, false),
            ]),
            1,
        );
        let mut map_builder = MapBuilder::new(None, key_struct_builder, value_struct_builder);

        let (key_builder, value_builder) = map_builder.entries();
        let key_k1_builder = key_builder.field_builder::<Int32Builder>(0).unwrap();
        key_k1_builder.append_value(1);
        let key_k2_builder = key_builder.field_builder::<Int32Builder>(1).unwrap();
        key_k2_builder.append_value(2);
        key_builder.append(true);

        let value_v1_builder = value_builder.field_builder::<Int32Builder>(0).unwrap();
        value_v1_builder.append_value(1);
        let value_v2_builder = value_builder.field_builder::<Int32Builder>(1).unwrap();
        value_v2_builder.append_value(2);
        value_builder.append(true);
        map_builder.append(true).unwrap();
        map_builder.finish()
    }

    #[test]
    fn reorder_map_of_struct() {
        let int_array = Arc::new(Int32Array::from(vec![42]));
        let int_dt = Arc::new(ArrowField::new("i", int_array.data_type().clone(), false));
        let map_array = Arc::new(build_arrow_map());
        let map_dt = Arc::new(ArrowField::new("map", map_array.data_type().clone(), false));
        let struct_array = StructArray::from(vec![
            (int_dt, int_array as ArrowArrayRef),
            (map_dt, map_array as ArrowArrayRef),
        ]);
        let reorder = vec![
            ReorderIndex::identity(1),
            ReorderIndex::nested(
                0,
                vec![
                    ReorderIndex::identity(0),
                    ReorderIndex::nested(
                        1,
                        vec![ReorderIndex::identity(1), ReorderIndex::identity(0)],
                    ),
                ],
            ),
        ];
        let ordered = reorder_struct_array(struct_array, &reorder, None, None).unwrap();
        assert_eq!(ordered.column_names(), vec!["map", "i"]);
        if let ArrowDataType::Map(field, _) = ordered.column(0).data_type() {
            if let ArrowDataType::Struct(fields) = field.data_type() {
                fn assert_col_order(field: &ArrowField, expected: Vec<&str>) {
                    if let ArrowDataType::Struct(fields) = field.data_type() {
                        let names: Vec<&str> =
                            fields.iter().map(|field| field.name().as_str()).collect();
                        assert_eq!(names, expected);
                    } else {
                        panic!("Expected struct field");
                    }
                }
                assert_col_order(&fields[0], vec!["k1", "k2"]);
                assert_col_order(&fields[1], vec!["v2", "v1"]);
            } else {
                panic!("Inner field should have been a struct");
            }
        } else {
            panic!("Column 0 should have been a map");
        }
    }

    #[test]
    fn no_matches() {
        column_mapping_cases().into_iter().for_each(|mode| {
            let requested_schema = schema! {
                (StructField::nullable(logical_name(1), DataType::STRING)
                    .with_metadata(column_mapping_metadata(1, mode))),
                (StructField::nullable(logical_name(2), DataType::INTEGER)
                    .with_metadata(column_mapping_metadata(2, mode))),
            }
            .make_physical(mode)
            .unwrap()
            .into();
            let nots_field =
                ArrowField::new("NOTs", ArrowDataType::Utf8, true).with_metadata(arrow_fid(3));
            let noti2_field =
                ArrowField::new("NOTi2", ArrowDataType::Int32, true).with_metadata(arrow_fid(4));
            let parquet_schema = Arc::new(ArrowSchema::new(vec![
                nots_field.clone(),
                noti2_field.clone(),
            ]));
            let (mask_indices, reorder_indices) =
                get_requested_indices(&requested_schema, &parquet_schema).unwrap();
            let expect_mask: Vec<usize> = vec![];

            // Build expected arrow fields using proper conversion
            let mut fields = requested_schema.fields();
            let expected_field1: Arc<ArrowField> =
                Arc::new(fields.next().unwrap().try_into_arrow().unwrap());
            let expected_field2: Arc<ArrowField> =
                Arc::new(fields.next().unwrap().try_into_arrow().unwrap());

            let expect_reorder = vec![
                ReorderIndex::missing(0, expected_field1),
                ReorderIndex::missing(1, expected_field2),
            ];
            assert_eq!(mask_indices, expect_mask);
            assert_eq!(reorder_indices, expect_reorder);
        });
    }

    #[test]
    fn empty_requested_schema() {
        let requested_schema = schema_ref! {};
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("i", ArrowDataType::Int32, false),
            ArrowField::new("s", ArrowDataType::Utf8, true),
            ArrowField::new("i2", ArrowDataType::Int32, true),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        let expect_mask: Vec<usize> = vec![];
        let expect_reorder = vec![];
        assert_eq!(mask_indices, expect_mask);
        assert_eq!(reorder_indices, expect_reorder);
    }

    #[test]
    fn test_write_json() -> KernelResult<()> {
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "string",
            ArrowDataType::Utf8,
            true,
        )]));
        let data = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["string1", "string2"]))],
        )?;
        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(data));
        let filtered_data = FilteredEngineData::with_all_rows_selected(data);
        let json = to_json_bytes(Box::new(std::iter::once(Ok(filtered_data))))?;
        assert_eq!(
            json,
            "{\"string\":\"string1\"}\n{\"string\":\"string2\"}\n".as_bytes()
        );
        Ok(())
    }

    #[test]
    fn test_to_json_bytes_filters_data() -> KernelResult<()> {
        // Create test data with 4 rows
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "value",
            ArrowDataType::Utf8,
            true,
        )]));
        let record_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                "row0", "row1", "row2", "row3",
            ]))],
        )?;

        // Helper function to create EngineData from the same record batch
        let create_engine_data =
            || -> Box<dyn EngineData> { Box::new(ArrowEngineData::new(record_batch.clone())) };

        // Test case 1: All rows selected (should include all 4 rows)
        let all_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![true, true, true, true])?;
        let json_all = to_json_bytes(Box::new(std::iter::once(Ok(all_selected))))?;
        assert_eq!(
            json_all,
            "{\"value\":\"row0\"}\n{\"value\":\"row1\"}\n{\"value\":\"row2\"}\n{\"value\":\"row3\"}\n".as_bytes()
        );

        // Test case 2: Only first and last rows selected (should include only 2 rows)
        let partial_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![true, false, false, true])?;
        let json_partial = to_json_bytes(Box::new(std::iter::once(Ok(partial_selected))))?;
        assert_eq!(
            json_partial,
            "{\"value\":\"row0\"}\n{\"value\":\"row3\"}\n".as_bytes()
        );

        // Test case 3: Only middle rows selected (should include only 2 rows)
        let middle_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![false, true, true, false])?;
        let json_middle = to_json_bytes(Box::new(std::iter::once(Ok(middle_selected))))?;
        assert_eq!(
            json_middle,
            "{\"value\":\"row1\"}\n{\"value\":\"row2\"}\n".as_bytes()
        );

        // Test case 4: No rows selected (should produce empty output)
        let none_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![false, false, false, false])?;
        let json_none = to_json_bytes(Box::new(std::iter::once(Ok(none_selected))))?;
        assert_eq!(json_none, "".as_bytes());

        // Test case 5: Only one row selected (should include only 1 row)
        let one_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![false, true, false, false])?;
        let json_one = to_json_bytes(Box::new(std::iter::once(Ok(one_selected))))?;
        assert_eq!(json_one, "{\"value\":\"row1\"}\n".as_bytes());

        // Test case 6: Only one row selected implicitly by short vector
        let one_selected =
            FilteredEngineData::try_new(create_engine_data(), vec![false, false, false])?;
        let json_one = to_json_bytes(Box::new(std::iter::once(Ok(one_selected))))?;
        assert_eq!(json_one, "{\"value\":\"row3\"}\n".as_bytes());

        Ok(())
    }

    #[test]
    fn test_arrow_broken_nested_null_masks() {
        // Parse some JSON into a nested schema
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "outer",
            ArrowDataType::Struct(ArrowFields::from(vec![
                ArrowField::new(
                    "inner_nullable",
                    ArrowDataType::Struct(ArrowFields::from(vec![
                        ArrowField::new("leaf_non_null", ArrowDataType::Int32, false),
                        ArrowField::new("leaf_nullable", ArrowDataType::Int32, true),
                    ])),
                    true,
                ),
                ArrowField::new(
                    "inner_non_null",
                    ArrowDataType::Struct(ArrowFields::from(vec![
                        ArrowField::new("leaf_non_null", ArrowDataType::Int32, false),
                        ArrowField::new("leaf_nullable", ArrowDataType::Int32, true),
                    ])),
                    false,
                ),
            ])),
            true,
        )]));
        let json_string = r#"
{ }
{ "outer" : { "inner_non_null" : { "leaf_non_null" : 1 } } }
{ "outer" : { "inner_non_null" : { "leaf_non_null" : 2, "leaf_nullable" : 3 } } }
{ "outer" : { "inner_non_null" : { "leaf_non_null" : 4 }, "inner_nullable" : { "leaf_non_null" : 5 } } }
{ "outer" : { "inner_non_null" : { "leaf_non_null" : 6 }, "inner_nullable" : { "leaf_non_null" : 7, "leaf_nullable": 8 } } }
"#;
        let batch1 = crate::arrow::json::ReaderBuilder::new(schema.clone())
            .build(json_string.as_bytes())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        macro_rules! assert_nulls {
            ( $column: expr, $nulls: expr ) => {
                assert_eq!($column.nulls().unwrap(), &NullBuffer::from(&$nulls[..]));
            };
        }

        // If any of these tests ever fail, it means the arrow JSON reader started producing
        // incomplete nested NULL masks. If that happens, we need to update all JSON reads to call
        // `fix_nested_null_masks`.
        let outer_1 = batch1.column(0).as_struct();
        assert_nulls!(outer_1, [false, true, true, true, true]);
        let inner_nullable_1 = outer_1.column(0).as_struct();
        assert_nulls!(inner_nullable_1, [false, false, false, true, true]);
        let nullable_leaf_non_null_1 = inner_nullable_1.column(0);
        assert_nulls!(nullable_leaf_non_null_1, [false, false, false, true, true]);
        let nullable_leaf_nullable_1 = inner_nullable_1.column(1);
        assert_nulls!(nullable_leaf_nullable_1, [false, false, false, false, true]);
        let inner_non_null_1 = outer_1.column(1).as_struct();
        assert_nulls!(inner_non_null_1, [false, true, true, true, true]);
        let non_null_leaf_non_null_1 = inner_non_null_1.column(0);
        assert_nulls!(non_null_leaf_non_null_1, [false, true, true, true, true]);
        let non_null_leaf_nullable_1 = inner_non_null_1.column(1);
        assert_nulls!(non_null_leaf_nullable_1, [false, false, true, false, false]);

        // Write the batch to a parquet file and read it back
        let mut buffer = vec![];
        let mut writer =
            crate::parquet::arrow::ArrowWriter::try_new(&mut buffer, schema.clone(), None).unwrap();
        writer.write(&batch1).unwrap();
        writer.close().unwrap(); // writer must be closed to write footer
        let batch2 = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buffer))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        // Starting from arrow-53.3, the parquet reader started returning broken nested NULL masks.
        let batch2 = RecordBatch::from(fix_nested_null_masks(batch2.into()));

        // Verify the data survived the round trip
        let outer_2 = batch2.column(0).as_struct();
        assert_eq!(outer_2, outer_1);
        let inner_nullable_2 = outer_2.column(0).as_struct();
        assert_eq!(inner_nullable_2, inner_nullable_1);
        let nullable_leaf_non_null_2 = inner_nullable_2.column(0);
        assert_eq!(nullable_leaf_non_null_2, nullable_leaf_non_null_1);
        let nullable_leaf_nullable_2 = inner_nullable_2.column(1);
        assert_eq!(nullable_leaf_nullable_2, nullable_leaf_nullable_1);
        let inner_non_null_2 = outer_2.column(1).as_struct();
        assert_eq!(inner_non_null_2, inner_non_null_1);
        let non_null_leaf_non_null_2 = inner_non_null_2.column(0);
        assert_eq!(non_null_leaf_non_null_2, non_null_leaf_non_null_1);
        let non_null_leaf_nullable_2 = inner_non_null_2.column(1);
        assert_eq!(non_null_leaf_nullable_2, non_null_leaf_nullable_1);
    }

    // --- Tests for build_json_reorder_indices and json_arrow_schema ---

    const FILE_PATH: &str = "s3://bucket/test.json";

    struct JsonInsertCase {
        /// Full schema; may include a `FilePath` metadata column at any position.
        schema: StructType,
        /// Field names that [`json_arrow_schema`] should expose (metadata columns stripped).
        expected_json_names: &'static [&'static str],
        /// Column names in the final output after [`reorder_struct_array`].
        expected_output_names: &'static [&'static str],
        /// Index of the `_file` column in the output, or `None` when the schema has no FilePath.
        file_path_col: Option<usize>,
    }

    /// Verifies that `json_arrow_schema` + `build_json_reorder_indices` + `reorder_struct_array`
    /// correctly insert (or omit) the `_file` column at the position declared in the schema.
    #[rstest]
    #[case::no_file_path(JsonInsertCase {
        schema: schema! {
            not_null "a": INTEGER,
            nullable "b": INTEGER,
        },
        expected_json_names: &["a", "b"],
        expected_output_names: &["a", "b"],
        file_path_col: None,
    })]
    #[case::file_path_at_start(JsonInsertCase {
        schema: schema! {
            (StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath)),
            not_null "a": INTEGER,
            nullable "b": INTEGER,
        },
        expected_json_names: &["a", "b"],
        expected_output_names: &["_file", "a", "b"],
        file_path_col: Some(0),
    })]
    #[case::file_path_in_middle(JsonInsertCase {
        schema: schema! {
            not_null "a": INTEGER,
            (StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath)),
            nullable "b": INTEGER,
        },
        expected_json_names: &["a", "b"],
        expected_output_names: &["a", "_file", "b"],
        file_path_col: Some(1),
    })]
    #[case::file_path_at_end(JsonInsertCase {
        schema: schema! {
            not_null "a": INTEGER,
            nullable "b": INTEGER,
            (StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath)),
        },
        expected_json_names: &["a", "b"],
        expected_output_names: &["a", "b", "_file"],
        file_path_col: Some(2),
    })]
    fn test_json_file_path_insertion(#[case] case: JsonInsertCase) {
        // json_arrow_schema exposes only the non-metadata fields.
        let json_schema = json_arrow_schema(&case.schema).unwrap();
        let json_names: Vec<_> = json_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(json_names, case.expected_json_names);

        // Build an input batch with the JSON schema (real columns only, each an Int32Array).
        let arrow_schema = Arc::new(json_schema);
        let cols: Vec<ArrowArrayRef> = (0..arrow_schema.fields().len())
            .map(|_| Arc::new(Int32Array::from(vec![1i32, 2, 3])) as _)
            .collect();
        let batch = RecordBatch::try_new(arrow_schema, cols).unwrap();

        // build_json_reorder_indices + reorder_struct_array inserts the _file column.
        let indices = build_json_reorder_indices(&case.schema).unwrap();
        let result = RecordBatch::from(
            reorder_struct_array(batch.into(), &indices, None, Some(FILE_PATH)).unwrap(),
        );

        // Verify output column order and row count.
        let schema = result.schema();
        let output_names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(output_names, case.expected_output_names);
        assert_eq!(result.num_rows(), 3);

        // When FilePath is in the schema, verify a plain StringArray with the path for every row.
        // When absent, verify no _file column leaked into the output.
        if let Some(idx) = case.file_path_col {
            let arr = result
                .column(idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("_file column should be a StringArray");
            assert!(arr.iter().all(|v| v == Some(FILE_PATH)));
        } else {
            assert!(
                result.schema().fields().iter().all(|f| f.name() != "_file"),
                "_file should not appear when not declared in the schema"
            );
        }
    }

    #[test]
    fn test_build_json_reorder_indices_unsupported_metadata_column_errors() {
        // RowIndex is not supported for JSON reads. All metadata column specs are non-nullable,
        // so the Missing transform inserts a null array — reorder_struct_array errors because
        // the field is declared non-nullable.
        let schema = schema! {
            not_null "a": INTEGER,
            (StructField::create_metadata_column(
                "row_index",
                MetadataColumnSpec::RowIndex,
            )),
        };
        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "a",
            ArrowDataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let indices = build_json_reorder_indices(&schema).unwrap();
        assert!(reorder_struct_array(batch.into(), &indices, None, None).is_err());
    }

    #[test]
    fn encodes_map_rows_with_explicit_null_values() {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("str_col", ArrowDataType::Utf8, false),
            ArrowField::new(
                "map_col",
                ArrowDataType::Map(
                    Arc::new(ArrowField::new(
                        "entries",
                        ArrowDataType::Struct(
                            vec![
                                ArrowField::new("key", ArrowDataType::Utf8, false),
                                ArrowField::new("value", ArrowDataType::Utf8, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false, // sorted
                ),
                true,
            ),
        ]);
        let s_array = StringArray::from(vec!["values", "empty", "null", "after_null"]);

        let string_builder = StringBuilder::new();
        let string_builder2 = StringBuilder::new();
        let map_field_names = MapFieldNames {
            entry: "entries".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        };
        let mut map_builder =
            MapBuilder::new(Some(map_field_names), string_builder, string_builder2);

        // Preserve a null value inside a non-null map as `"b": null`.
        map_builder.keys().append_value("a");
        map_builder.values().append_value("1");
        map_builder.keys().append_value("b");
        map_builder.values().append_null();
        map_builder.append(true).unwrap();

        // An empty map emits `"map_col": {}`; a null map omits `map_col`.
        map_builder.append(true).unwrap();
        map_builder.append(false).unwrap();

        // A non-null map after the null row verifies batch encoder reuse.
        map_builder.keys().append_value("c");
        map_builder.values().append_value("3");
        map_builder.append(true).unwrap();

        let map_array: MapArray = map_builder.finish();
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(s_array), Arc::new(map_array)],
        )
        .unwrap();

        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch));
        let filtered_data = FilteredEngineData::with_all_rows_selected(data);
        let json = to_json_bytes(Box::new(std::iter::once(Ok(filtered_data)))).unwrap();
        assert_eq!(
            json,
            concat!(
                "{\"str_col\":\"values\",\"map_col\":{\"a\":\"1\",\"b\":null}}\n",
                "{\"str_col\":\"empty\",\"map_col\":{}}\n",
                "{\"str_col\":\"null\"}\n",
                "{\"str_col\":\"after_null\",\"map_col\":{\"c\":\"3\"}}\n",
            )
            .as_bytes()
        );
    }

    #[test]
    fn omits_map_field_when_all_rows_are_null_and_key_type_is_unsupported() {
        let mut map_builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        map_builder.append(false).unwrap();
        let map_array = map_builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "map_col",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch));
        let filtered_data = FilteredEngineData::with_all_rows_selected(data);
        let json = to_json_bytes(Box::new(std::iter::once(Ok(filtered_data)))).unwrap();

        // This is the outer JSON row; the null `map_col` field is omitted.
        assert_eq!(json, b"{}\n");
    }

    #[rstest]
    fn struct_with_all_nullable_children_unmatched_is_missing(
        #[values(true, false)] struct_nullable: bool,
    ) {
        // When a struct exists in parquet but none of its children match the requested
        // schema, the struct should be treated as missing regardless of its nullability.
        let info_field = if struct_nullable {
            StructField::nullable("info", schema! { nullable "z": LONG })
        } else {
            StructField::not_null("info", schema! { nullable "z": LONG })
        };
        let requested_schema = schema_ref! {
            not_null "a": LONG,
            (info_field),
        };
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int64, true),
            ArrowField::new(
                "info",
                ArrowDataType::Struct(
                    vec![
                        ArrowField::new("x", ArrowDataType::Int64, true),
                        ArrowField::new("y", ArrowDataType::Utf8, true),
                    ]
                    .into(),
                ),
                !struct_nullable,
            ),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        assert_eq!(mask_indices, vec![0]);
        let expected_info_field = Arc::new(
            requested_schema
                .field("info")
                .unwrap()
                .try_into_arrow()
                .unwrap(),
        );
        assert_eq!(
            reorder_indices,
            vec![
                ReorderIndex::identity(0),
                ReorderIndex::missing(1, expected_info_field),
            ]
        );
    }

    #[test]
    fn reorder_non_nullable_missing_struct_produces_non_null_struct() {
        // The Missing transform for a non-nullable struct should produce a struct with
        // null_count == 0 and all-null children.
        let a_array: Arc<dyn ArrowArray> = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let input = StructArray::from(vec![(
            Arc::new(ArrowField::new("a", ArrowDataType::Int64, false)),
            a_array,
        )]);
        let missing_field = Arc::new(ArrowField::new(
            "info",
            ArrowDataType::Struct(vec![ArrowField::new("z", ArrowDataType::Int64, true)].into()),
            false,
        ));
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::missing(1, missing_field),
        ];
        let ordered = reorder_struct_array(input, &reorder, None, None).unwrap();
        assert_eq!(ordered.column_names(), vec!["a", "info"]);
        let info = ordered.column(1).as_struct();
        assert_eq!(info.null_count(), 0);
        assert_eq!(info.column(0).null_count(), 3);
    }

    #[test]
    fn reorder_nested_non_nullable_missing_struct_recurses() {
        // Non-nullable struct containing a non-nullable struct child: both levels should
        // have null_count == 0, with the leaf nullable child being all-null.
        let a_array: Arc<dyn ArrowArray> = Arc::new(Int64Array::from(vec![1, 2]));
        let input = StructArray::from(vec![(
            Arc::new(ArrowField::new("a", ArrowDataType::Int64, false)),
            a_array,
        )]);
        let inner_struct =
            ArrowDataType::Struct(vec![ArrowField::new("leaf", ArrowDataType::Int64, true)].into());
        let missing_field = Arc::new(ArrowField::new(
            "outer",
            ArrowDataType::Struct(vec![ArrowField::new("inner", inner_struct, false)].into()),
            false,
        ));
        let reorder = vec![
            ReorderIndex::identity(0),
            ReorderIndex::missing(1, missing_field),
        ];
        let ordered = reorder_struct_array(input, &reorder, None, None).unwrap();
        let outer = ordered.column(1).as_struct();
        assert_eq!(outer.null_count(), 0);
        let inner = outer.column(0).as_struct();
        assert_eq!(inner.null_count(), 0);
        assert_eq!(inner.column(0).null_count(), 2);
    }

    #[test]
    fn empty_struct_is_matched() {
        // Delta protocol allows empty structs. An empty struct has no children, so no
        // leaf columns are selected, but the struct itself should still be matched.
        let requested_schema = schema_ref! {
            not_null "a": LONG,
            not_null "empty": {},
        };
        let parquet_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int64, true),
            ArrowField::new("empty", ArrowDataType::Struct(ArrowFields::empty()), false),
        ]));
        let (mask_indices, reorder_indices) =
            get_requested_indices(&requested_schema, &parquet_schema).unwrap();
        assert_eq!(mask_indices, vec![0]);
        let expected_empty_field = Arc::new(
            requested_schema
                .field("empty")
                .unwrap()
                .try_into_arrow()
                .unwrap(),
        );
        assert_eq!(
            reorder_indices,
            vec![
                ReorderIndex::identity(0),
                ReorderIndex::missing(1, expected_empty_field),
            ]
        );
    }

    // === fixup_parquet_read coercion behavior ===

    /// Verifies that `fixup_parquet_read` rewrites the batch's nullability flags at every
    /// nesting level (struct field, list element, map value) to match the kernel schema, while
    /// preserving the Arrow-mandated non-nullability of map entries and map keys.
    #[test]
    fn test_fixup_parquet_read_coerces_nullability_at_all_levels() {
        // Source: outer (non-null) {
        //   lst: List<Int32 (non-null)> (non-null),
        //   mp:  Map<Utf8, Int32 (non-null)> (non-null),
        // }
        let src_list_elem = Arc::new(ArrowField::new("element", ArrowDataType::Int32, false));
        let src_list = ArrowField::new("lst", ArrowDataType::List(src_list_elem.clone()), false);
        let src_map_entries = Arc::new(ArrowField::new(
            "entries",
            ArrowDataType::Struct(ArrowFields::from(vec![
                ArrowField::new("key", ArrowDataType::Utf8, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
            ])),
            false,
        ));
        let src_map = ArrowField::new(
            "mp",
            ArrowDataType::Map(src_map_entries.clone(), false),
            false,
        );
        let src_outer = ArrowField::new(
            "outer",
            ArrowDataType::Struct(ArrowFields::from(vec![src_list.clone(), src_map.clone()])),
            false,
        );

        let offsets_1 = || OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1]));
        let list_col: ArrowArrayRef = Arc::new(
            GenericListArray::<i32>::try_new(
                src_list_elem,
                offsets_1(),
                Arc::new(Int32Array::from(vec![1])),
                None,
            )
            .unwrap(),
        );
        let entries_fields = match src_map_entries.data_type() {
            ArrowDataType::Struct(f) => f.clone(),
            _ => unreachable!(),
        };
        let entries = StructArray::try_new(
            entries_fields,
            vec![
                Arc::new(StringArray::from(vec!["a"])) as _,
                Arc::new(Int32Array::from(vec![10])) as _,
            ],
            None,
        )
        .unwrap();
        let map_col: ArrowArrayRef = Arc::new(
            MapArray::try_new(src_map_entries, offsets_1(), entries, None, false).unwrap(),
        );
        let outer_col: ArrowArrayRef = Arc::new(
            StructArray::try_new(
                ArrowFields::from(vec![src_list, src_map]),
                vec![list_col, map_col],
                None,
            )
            .unwrap(),
        );

        let src_schema = Arc::new(ArrowSchema::new(vec![src_outer]));
        let batch = RecordBatch::try_new(src_schema, vec![outer_col]).unwrap();

        // Kernel target: all nullable where Arrow allows it.
        let target_schema: SchemaRef = schema_ref! {
            nullable "outer": {
                nullable "lst": [ nullable INTEGER ],
                nullable "mp": { STRING => nullable INTEGER },
            },
        };

        let ordering = [ReorderIndex::identity(0)];
        let result =
            fixup_parquet_read(batch, &ordering, None, None, Some(&target_schema)).unwrap();
        let result_batch: RecordBatch = result.into();

        let schema = result_batch.schema();
        let outer_field = schema.field(0);
        assert!(outer_field.is_nullable(), "outer should be nullable");

        let outer_children = match outer_field.data_type() {
            ArrowDataType::Struct(f) => f,
            other => panic!("expected Struct, got {other:?}"),
        };

        let lst_field = &outer_children[0];
        assert!(lst_field.is_nullable(), "lst should be nullable");
        let lst_element = match lst_field.data_type() {
            ArrowDataType::List(e) => e,
            other => panic!("expected List, got {other:?}"),
        };
        assert!(lst_element.is_nullable(), "list element should be nullable");

        let mp_field = &outer_children[1];
        assert!(mp_field.is_nullable(), "mp should be nullable");
        let (mp_entries, mp_key, mp_value) = match mp_field.data_type() {
            ArrowDataType::Map(entries, _) => {
                let inner = match entries.data_type() {
                    ArrowDataType::Struct(f) => f,
                    other => panic!("expected Struct entries, got {other:?}"),
                };
                (entries.as_ref(), inner[0].clone(), inner[1].clone())
            }
            other => panic!("expected Map, got {other:?}"),
        };
        assert!(
            !mp_entries.is_nullable(),
            "map entries field must remain non-null per Arrow spec"
        );
        assert!(
            !mp_key.is_nullable(),
            "map key field must remain non-null per Arrow spec"
        );
        assert!(mp_value.is_nullable(), "map value should be nullable");
    }

    /// Verifies that `fixup_parquet_read` rewrites nested struct child names to match the kernel
    /// schema. Complements the engine-level `test_read_parquet_with_field_id_matching` (which
    /// only renames the top-level fields) by exercising the nested rename path directly at the
    /// `fixup_parquet_read` boundary.
    #[test]
    fn test_fixup_parquet_read_renames_nested_struct_fields() {
        // Source: outer { src_x: Int32, src_y: Struct { src_z: Int32 } }
        let src_inner_fields =
            ArrowFields::from(vec![ArrowField::new("src_z", ArrowDataType::Int32, false)]);
        let src_inner = ArrowField::new(
            "src_y",
            ArrowDataType::Struct(src_inner_fields.clone()),
            false,
        );
        let src_outer_fields = ArrowFields::from(vec![
            ArrowField::new("src_x", ArrowDataType::Int32, false),
            src_inner,
        ]);
        let src_outer = ArrowField::new(
            "outer",
            ArrowDataType::Struct(src_outer_fields.clone()),
            false,
        );

        let inner_z: ArrowArrayRef = Arc::new(Int32Array::from(vec![42, 43, 44]));
        let inner_struct: ArrowArrayRef =
            Arc::new(StructArray::try_new(src_inner_fields, vec![inner_z], None).unwrap());
        let outer_x: ArrowArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let outer_col: ArrowArrayRef = Arc::new(
            StructArray::try_new(src_outer_fields, vec![outer_x, inner_struct], None).unwrap(),
        );

        let src_schema = Arc::new(ArrowSchema::new(vec![src_outer]));
        let batch = RecordBatch::try_new(src_schema, vec![outer_col]).unwrap();

        // Kernel target with different names at every level: tgt_x, tgt_y, tgt_z.
        let target_schema: SchemaRef = schema_ref! {
            not_null "outer": {
                not_null "tgt_x": INTEGER,
                not_null "tgt_y": { not_null "tgt_z": INTEGER },
            },
        };

        let ordering = [ReorderIndex::identity(0)];
        let result =
            fixup_parquet_read(batch, &ordering, None, None, Some(&target_schema)).unwrap();
        let result_batch: RecordBatch = result.into();

        let schema = result_batch.schema();
        let outer_field = schema.field(0);
        assert_eq!(outer_field.name(), "outer");

        let outer_children = match outer_field.data_type() {
            ArrowDataType::Struct(f) => f,
            other => panic!("expected Struct, got {other:?}"),
        };
        assert_eq!(outer_children[0].name(), "tgt_x");
        assert_eq!(outer_children[1].name(), "tgt_y");

        let nested_children = match outer_children[1].data_type() {
            ArrowDataType::Struct(f) => f,
            other => panic!("expected nested Struct, got {other:?}"),
        };
        assert_eq!(nested_children[0].name(), "tgt_z");
    }

    #[rstest]
    fn test_nested_null_masks_preserve_empty_struct_length(
        #[values(0, 3)] len: usize,
        #[values(false, true)] parent_nulls: bool,
    ) {
        let empty = Arc::new(StructArray::new_empty_fields(len, None));
        let field = ArrowField::new("empty", empty.data_type().clone(), true);
        let nulls =
            parent_nulls.then(|| NullBuffer::from((0..len).map(|i| i != 0).collect::<Vec<_>>()));
        let outer =
            StructArray::try_new_with_length(vec![field].into(), vec![empty], nulls, len).unwrap();
        let expected_nulls = outer.nulls().cloned();
        let result = fix_nested_null_masks(outer);
        assert_eq!(result.len(), len);
        let child = result.column(0).as_struct();
        assert_eq!(child.len(), len);
        assert_eq!(child.num_columns(), 0);
        assert_eq!(child.nulls(), expected_nulls.as_ref());
    }

    /// Verify that `fix_nested_null_masks` handles a struct with a NullArray child column
    /// (void type) when the parent struct has non-trivial nulls. NullArray does not accept
    /// a null buffer, so the propagation must skip it without panicking.
    #[test]
    fn test_nested_null_masks_with_null_array_child() {
        // Build: struct<val: int32, void_col: null> with 4 rows, parent null at row 0
        let int_field = ArrowField::new("val", ArrowDataType::Int32, true);
        let null_field = ArrowField::new("void_col", ArrowDataType::Null, true);
        let fields = ArrowFields::from(vec![int_field, null_field]);

        let int_col: ArrowArrayRef = Arc::new(Int32Array::from(vec![
            Some(10),
            Some(20),
            Some(30),
            Some(40),
        ]));
        let null_col: ArrowArrayRef = Arc::new(NullArray::new(4));

        // Parent struct has row 0 null
        let parent_nulls = NullBuffer::from(&[false, true, true, true][..]);
        let sa = StructArray::new(fields.clone(), vec![int_col, null_col], Some(parent_nulls));

        // Wrap in an outer struct (as fix_nested_null_masks expects a top-level StructArray)
        let outer_field = ArrowField::new("outer", ArrowDataType::Struct(fields), true);
        let outer = StructArray::new(
            ArrowFields::from(vec![outer_field]),
            vec![Arc::new(sa)],
            None,
        );

        // This should NOT panic — previously it would crash because NullArray rejects null buffers
        let result = fix_nested_null_masks(outer);

        // Verify the NullArray child survived unchanged
        let inner = result.column(0).as_struct();
        assert_eq!(inner.len(), 4);

        let void_col = inner.column(1);
        assert_eq!(*void_col.data_type(), ArrowDataType::Null);
        assert_eq!(void_col.len(), 4);
        // NullArray has no null bitmap, so null_count() returns 0 in Arrow even though
        // all values are conceptually null. Verify the quirk explicitly.
        assert_eq!(void_col.null_count(), 0);

        // Verify the int column got the parent null propagated (row 0 is now null)
        let val_col = inner.column(0);
        assert!(val_col.is_null(0), "row 0 should be null (parent null)");
        assert!(!val_col.is_null(1));
        assert!(!val_col.is_null(2));
        assert!(!val_col.is_null(3));
    }

    // === coerce_columns_to_schema ===

    // Wraps [`TryIntoArrow`] in an `Arc` for brevity at the call sites below. Going through the
    // kernel conversion is the point: that is what names the map entry `key_value` and the array
    // element `element`, which hand-written Arrow fields would not.
    fn kernel_target_schema(schema: StructType) -> ArrowSchemaRef {
        Arc::new((&schema).try_into_arrow().unwrap())
    }

    // A one-entry `{"k": "v"}` map whose entry struct is named `entry`. That struct holds the
    // key/value pair of every entry, and is the field whose name writers disagree on.
    fn map_string_string_with_entry_name(entry: &str) -> MapArray {
        let names = MapFieldNames {
            entry: entry.to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        };
        let mut builder = MapBuilder::new(Some(names), StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("k");
        builder.values().append_value("v");
        builder.append(true).unwrap();
        builder.finish()
    }

    #[test]
    fn test_coerce_columns_renames_entries_map_to_key_value() {
        let map = map_string_string_with_entry_name("entries"); // <-- writer's name
        let ArrowDataType::Map(entry_field, _) = map.data_type() else {
            panic!("expected map");
        };
        assert_eq!(entry_field.name(), "entries");

        let target = kernel_target_schema(schema! { nullable "m": { STRING => nullable STRING } });
        let coerced = coerce_columns_to_schema(vec![Arc::new(map)], &target).unwrap();

        let ArrowDataType::Map(out_entry, _) = coerced[0].data_type() else {
            panic!("expected map");
        };
        assert_eq!(out_entry.name(), "key_value"); // <-- kernel's name
        assert_eq!(coerced[0].data_type(), target.field(0).data_type());
    }

    #[test]
    fn test_coerce_columns_renames_list_item_to_element() {
        // Arrow's `ListArray::from_iter_primitive` names the element field `item`.
        let list: ListArray =
            ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), Some(2)])]);
        let ArrowDataType::List(elem_field) = list.data_type() else {
            panic!("expected list");
        };
        assert_eq!(elem_field.name(), "item"); // <-- writer's name

        let target = kernel_target_schema(schema! { nullable "l": [ nullable INTEGER ] });
        let coerced = coerce_columns_to_schema(vec![Arc::new(list)], &target).unwrap();

        let ArrowDataType::List(out_elem) = coerced[0].data_type() else {
            panic!("expected list");
        };
        assert_eq!(out_elem.name(), "element"); // <-- kernel's name
        assert_eq!(coerced[0].data_type(), target.field(0).data_type());
    }

    #[test]
    fn test_coerce_columns_passes_through_matching_columns() {
        let col: ArrowArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let target = kernel_target_schema(schema! { nullable "i": INTEGER });

        let coerced = coerce_columns_to_schema(vec![col.clone()], &target).unwrap();

        // An already-matching column is returned as the same allocation (no rebuild).
        assert!(Arc::ptr_eq(&col, &coerced[0]));
    }

    // `metaData.configuration` arrives this shape: the map that needs renaming sits one level down,
    // reachable only through the struct-recursion arm.
    #[test]
    fn test_coerce_columns_renames_map_nested_in_struct() {
        let map = map_string_string_with_entry_name("entries"); // <-- writer's name
        let config_field = ArrowField::new("config", map.data_type().clone(), true);
        let outer = StructArray::from(vec![(
            Arc::new(config_field),
            Arc::new(map) as ArrowArrayRef,
        )]);

        let target = kernel_target_schema(schema! {
            nullable "meta": { nullable "config": { STRING => nullable STRING } },
        });
        let coerced = coerce_columns_to_schema(vec![Arc::new(outer)], &target).unwrap();

        assert_eq!(coerced[0].data_type(), target.field(0).data_type());
    }

    // Beyond renaming, this is a real cast: a primitive column converts to the target's type.
    #[test]
    fn test_coerce_columns_casts_primitive_to_target_type() {
        let col: ArrowArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3])); // <-- source: Int32
        let target = kernel_target_schema(schema! { nullable "n": LONG }); // <-- target: Int64

        let coerced = coerce_columns_to_schema(vec![col], &target).unwrap();

        assert_eq!(coerced[0].data_type(), &ArrowDataType::Int64);
    }

    // Casting a child rebuilds the struct around it, which must keep the struct's own null rows.
    #[test]
    fn test_coerce_columns_preserves_struct_null_rows() {
        let child: ArrowArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let fields: ArrowFields = vec![ArrowField::new("n", ArrowDataType::Int32, true)].into();
        let nulls = NullBuffer::from(vec![false, true]); // <-- row 0 is a null struct
        let outer = StructArray::try_new(fields, vec![child], Some(nulls)).unwrap();

        // Widening the child to Int64 forces the struct to be rebuilt.
        let target = kernel_target_schema(schema! { nullable "s": { nullable "n": LONG } });
        let coerced = coerce_columns_to_schema(vec![Arc::new(outer)], &target).unwrap();

        let out = coerced[0].as_struct();
        assert!(out.is_null(0), "null struct row must survive the rebuild");
        assert!(!out.is_null(1));
        assert_eq!(out.column(0).data_type(), &ArrowDataType::Int64);
    }

    #[test]
    fn test_coerce_columns_incompatible_leaf_type_errors() {
        let col: ArrowArrayRef = Arc::new(StringArray::from(vec!["not_a_date"]));
        let target = kernel_target_schema(schema! { nullable "d": DATE });

        assert!(coerce_columns_to_schema(vec![col], &target).is_err());
    }

    // A primitive source against a struct target: the struct arm must reject it, not panic on the
    // `as_struct` downcast.
    #[test]
    fn test_coerce_columns_non_struct_source_to_struct_target_errors() {
        let col: ArrowArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let target = kernel_target_schema(schema! { nullable "s": { nullable "n": INTEGER } });

        let result = coerce_columns_to_schema(vec![col], &target);
        assert_result_error_with_message(result, "to a struct target");
    }

    // A struct source with fewer children than the struct target has fields.
    #[test]
    fn test_coerce_columns_struct_child_count_mismatch_errors() {
        let child: ArrowArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let fields: ArrowFields = vec![ArrowField::new("a", ArrowDataType::Int32, true)].into();
        let source = StructArray::try_new(fields, vec![child], None).unwrap();

        let target = kernel_target_schema(schema! {
            nullable "s": { nullable "a": INTEGER, nullable "b": INTEGER },
        });

        let result = coerce_columns_to_schema(vec![Arc::new(source)], &target);
        assert_result_error_with_message(result, "cannot cast struct with 1 children");
    }

    // Recursion must reach through every container: struct -> list -> map, with `entries`/`item`
    // names at each level, all renamed in one pass.
    #[test]
    fn test_coerce_columns_recurses_through_struct_list_map() {
        let map = map_string_string_with_entry_name("entries"); // <-- writer's name
        let list_field = Arc::new(ArrowField::new("item", map.data_type().clone(), true));
        let list = ListArray::new(
            list_field,
            OffsetBuffer::from_lengths([1]),
            Arc::new(map),
            None,
        );
        let outer = StructArray::from(vec![(
            Arc::new(ArrowField::new("maps", list.data_type().clone(), true)),
            Arc::new(list) as ArrowArrayRef,
        )]);

        let target = kernel_target_schema(schema! {
            nullable "s": { nullable "maps": [ nullable { STRING => nullable STRING } ] },
        });
        let coerced = coerce_columns_to_schema(vec![Arc::new(outer)], &target).unwrap();

        assert_eq!(coerced[0].data_type(), target.field(0).data_type());
    }
}
