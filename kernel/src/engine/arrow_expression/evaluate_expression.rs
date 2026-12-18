//! Expression handling based on arrow-rs compute kernels.
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;

use chrono::Utc;
use itertools::Itertools;
use tracing::warn;

use super::timestamp_timezone::TimestampTimezone;
use crate::arrow::array::types::*;
use crate::arrow::array::{
    self as arrow_array, Array, ArrayBuilder, ArrayData, ArrayRef, AsArray, BooleanArray, Datum,
    LargeStringBuilder, ListArray, MapArray, MutableArrayData, NullBufferBuilder, PrimitiveArray,
    RecordBatch, StringArray, StringArrayType, StringBuilder, StringViewBuilder, StructArray,
    UInt32Array, make_array, new_null_array,
};
use crate::arrow::buffer::{NullBuffer, OffsetBuffer};
use crate::arrow::compute::kernels::cast_utils::{Parser, string_to_datetime};
use crate::arrow::compute::kernels::cmp::{distinct, eq, gt, gt_eq, lt, lt_eq, neq, not_distinct};
use crate::arrow::compute::kernels::comparison::in_list_utf8;
use crate::arrow::compute::kernels::interleave::interleave;
use crate::arrow::compute::kernels::length::length;
use crate::arrow::compute::kernels::numeric::{add, div, mul, sub};
use crate::arrow::compute::{
    CastOptions, and_kleene, can_cast_types, cast, cast_with_options, filter_record_batch,
    is_not_null, is_null, not, nullif, or_kleene, take,
};
use crate::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields, IntervalUnit,
    Schema as ArrowSchema, TimeUnit,
};
use crate::arrow::error::ArrowError;
use crate::arrow::json::StructMode;
use crate::arrow::json::writer::{EncoderOptions, make_encoder};
use crate::arrow::util::display::FormatOptions;
use crate::delta_kernel_derive::internal_api;
use crate::engine::arrow_conversion::{
    LIST_ARRAY_ROOT, MAP_KEY_DEFAULT, MAP_ROOT_DEFAULT, MAP_VALUE_DEFAULT, TryFromKernel,
    TryIntoArrow,
};
use crate::engine::arrow_expression::opaque::{
    ArrowOpaqueExpressionOpAdaptor, ArrowOpaquePredicateOpAdaptor,
};
use crate::engine::arrow_utils::{list_type_with_element, parse_json_to_struct, prim_array_cmp};
use crate::engine::ensure_data_types::{ValidationMode, ensure_data_types};
use crate::error::{KernelError, KernelResult};
use crate::expressions::{
    BinaryExpression, BinaryExpressionOp, BinaryPredicate, BinaryPredicateOp, CaseWhenExpression,
    CastExpression, CastMode, Expression, ExpressionRef, ExpressionStructPatch, JunctionPredicate,
    JunctionPredicateOp, MapData, MapExpression, MumblingBitmapContainsPredicate, OpaqueExpression,
    OpaquePredicate, Predicate, Scalar, UnaryExpression, UnaryExpressionOp, UnaryPredicate,
    UnaryPredicateOp, VariadicExpression, VariadicExpressionOp,
};
use crate::partition::serialization::{
    PARTITION_TIMESTAMP_NTZ_FORMAT, PARTITION_TIMESTAMP_TZ_FORMAT, format_f32, format_f64,
};
use crate::schema::{ArrayType, DataType, PrimitiveType, StructField, StructType};
use crate::uri_reference::{scheme_len, uri_encode_location};
use crate::utils::require;

#[internal_api]
pub(crate) trait ProvidesColumnByName {
    fn schema_fields(&self) -> &ArrowFields;
    fn column_by_name(&self, name: &str) -> Option<&ArrayRef>;
}

impl ProvidesColumnByName for RecordBatch {
    fn schema_fields(&self) -> &ArrowFields {
        self.schema_ref().fields()
    }
    fn column_by_name(&self, name: &str) -> Option<&ArrayRef> {
        self.column_by_name(name)
    }
}

impl ProvidesColumnByName for StructArray {
    fn schema_fields(&self) -> &ArrowFields {
        self.fields()
    }
    fn column_by_name(&self, name: &str) -> Option<&ArrayRef> {
        self.column_by_name(name)
    }
}

// Given a RecordBatch or StructArray, recursively probe for a nested column path and return the
// corresponding column, or Err if the path is invalid. For example, given the following schema:
// ```text
// root: {
//   a: int32,
//   b: struct {
//     c: int32,
//     d: struct {
//       e: int32,
//       f: int64,
//     },
//   },
// }
// ```
// The path ["b", "d", "f"] would retrieve the int64 column while ["a", "b"] would produce an error.
#[internal_api]
pub(crate) fn extract_column(
    parent: &dyn ProvidesColumnByName,
    col: &[impl AsRef<str>],
) -> KernelResult<ArrayRef> {
    Ok(extract_column_ref(parent, col)?.clone())
}

/// Like [`extract_column`], but returns a borrowed [`ArrayRef`] reference.
#[internal_api]
pub(crate) fn extract_column_ref<'a>(
    mut parent: &'a dyn ProvidesColumnByName,
    col: &[impl AsRef<str>],
) -> KernelResult<&'a ArrayRef> {
    let mut field_names = col.iter();
    let mut field_name = match field_names.next() {
        Some(name) => name.as_ref(),
        None => return Err(ArrowError::SchemaError("Empty column path".to_string()))?,
    };
    loop {
        let child = parent
            .column_by_name(field_name)
            .ok_or_else(|| ArrowError::SchemaError(format!("No such field: {field_name}")))?;
        field_name = match field_names.next() {
            Some(name) => name.as_ref(),
            None => return Ok(child),
        };
        parent = child
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| ArrowError::SchemaError(format!("Not a struct: {field_name}")))?;
    }
}

/// Evaluates a struct expression with given field expressions and output schema
fn evaluate_struct_expression(
    fields: &[ExpressionRef],
    batch: &RecordBatch,
    output_schema: &StructType,
    nullability_predicate: Option<&ExpressionRef>,
) -> KernelResult<ArrayRef> {
    if fields.len() != output_schema.num_fields() {
        return Err(KernelError::generic(format!(
            "Struct expression field count mismatch: {} fields in expression but {} in schema",
            fields.len(),
            output_schema.num_fields()
        )));
    }

    let output_cols: Vec<ArrayRef> = fields
        .iter()
        .zip(output_schema.fields())
        .map(|(expr, field)| evaluate_expression(expr, batch, Some(field.data_type())))
        .try_collect()?;
    let output_fields: Vec<ArrowField> = output_cols
        .iter()
        .zip(output_schema.fields())
        .map(|(output_col, output_field)| {
            ArrowField::new(
                output_field.name(),
                output_col.data_type().clone(),
                output_field.nullable, /* Use schema's nullability; Arrow will validate any
                                        * mismatch */
            )
        })
        .collect();
    let null_buffer = if let Some(predicate_expr) = nullability_predicate {
        let predicate_array = evaluate_expression(predicate_expr, batch, Some(&DataType::BOOLEAN))?;
        let bool_array = predicate_array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                KernelError::generic("Nullability predicate must evaluate to boolean")
            })?;
        let values = bool_array.values();
        let combined = match bool_array.nulls() {
            Some(nulls) => values & nulls.inner(),
            None => values.clone(),
        };
        Some(NullBuffer::new(combined))
    } else {
        None
    };
    // Empty structs have no child arrays from which Arrow can infer the batch length.
    let data = StructArray::try_new_with_length(
        output_fields.into(),
        output_cols,
        null_buffer,
        batch.num_rows(),
    )?;
    Ok(Arc::new(data))
}

/// Evaluates a struct patch expression by building expressions in input schema order.
fn evaluate_struct_patch_expression(
    patch: &ExpressionStructPatch,
    batch: &RecordBatch,
    output_schema: &StructType,
) -> KernelResult<ArrayRef> {
    let mut used_field_patches = 0;

    // Collect output columns directly to avoid creating intermediate Expr::Column instances.
    let mut output_cols = Vec::with_capacity(output_schema.num_fields());

    // Helper lambda to get the next output field type
    let mut output_schema_iter = output_schema.fields();
    let mut next_output_type = || {
        output_schema_iter
            .next()
            .map(|field| field.data_type())
            .ok_or_else(|| KernelError::generic("Too few fields in output schema"))
    };

    // Handle prepends (insertions before any field)
    for expr in &patch.prepended_fields {
        output_cols.push(evaluate_expression(expr, batch, Some(next_output_type()?))?);
    }

    // Extract the input path, if any
    let source_array = patch
        .input_path()
        .map(|path| extract_column(batch, path))
        .transpose()?;

    let source_data: &dyn ProvidesColumnByName = match source_array {
        Some(ref array) => array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| KernelError::generic("Input path must point to a struct"))?,
        None => batch,
    };

    // Process each input field in order
    for input_field in source_data.schema_fields() {
        let field_name: &str = input_field.name();

        let field_patch = patch.field_patches.get(field_name);
        if field_patch.is_none_or(|patch| patch.keep_input) {
            output_cols.push(extract_column(source_data, &[field_name])?);
            let _ = next_output_type()?; // consume and discard the output schema field
        }

        // Process any insertions that come at or after this field's output position.
        if let Some(field_patch) = field_patch {
            for expr in &field_patch.insertions {
                output_cols.push(evaluate_expression(expr, batch, Some(next_output_type()?))?);
            }
            used_field_patches += 1;
        }
    }

    // Verify that all non-optional field patches were used
    let required_count = patch
        .field_patches
        .values()
        .filter(|ft| !ft.optional)
        .count();
    if used_field_patches < required_count {
        return Err(KernelError::generic(
            "Some non-optional field patches reference invalid input field names",
        ));
    }

    // Handle appends (insertions after all input fields and field-specific insertions)
    for expr in &patch.appended_fields {
        output_cols.push(evaluate_expression(expr, batch, Some(next_output_type()?))?);
    }

    // Verify we consumed all output schema fields
    if output_schema_iter.next().is_some() {
        return Err(KernelError::generic("Too many fields in output schema"));
    }

    // Build the final struct, preserving null bitmap for nested patches
    let output_fields: Vec<ArrowField> = output_cols
        .iter()
        .zip(output_schema.fields())
        .map(|(output_col, output_field)| {
            ArrowField::new(
                output_field.name(),
                output_col.data_type().clone(),
                output_field.nullable,
            )
        })
        .collect();

    // For nested patches, get the source struct's null bitmap to preserve null rows
    let source_null_buffer = source_array.as_ref().and_then(|arr| {
        arr.as_any()
            .downcast_ref::<StructArray>()
            .and_then(|s| s.nulls().cloned())
    });

    let data = StructArray::try_new(output_fields.into(), output_cols, source_null_buffer)?;
    Ok(Arc::new(data))
}

/// Evaluates a kernel expression over a record batch
pub fn evaluate_expression(
    expression: &Expression,
    batch: &RecordBatch,
    result_type: Option<&DataType>,
) -> KernelResult<ArrayRef> {
    use BinaryExpressionOp::*;
    use Expression::*;
    use UnaryExpressionOp::*;
    use VariadicExpressionOp::*;
    match (expression, result_type) {
        (Literal(scalar), _) => {
            validate_array_type(scalar.to_array(batch.num_rows())?, result_type)
        }
        (Column(name), _) => validate_array_type(extract_column(batch, name)?, result_type),
        (Struct(fields, nullability), Some(DataType::Struct(output_schema))) => {
            evaluate_struct_expression(fields, batch, output_schema, nullability.as_ref())
        }
        (Struct(..), dt) => Err(KernelError::Generic(format!(
            "Struct expression expects a DataType::Struct result, but got {dt:?}"
        ))),
        (StructPatch(patch), Some(DataType::Struct(output_schema))) => {
            evaluate_struct_patch_expression(patch, batch, output_schema)
        }
        (StructPatch(_), _) => Err(KernelError::generic(
            "Data type is required to evaluate struct patch expressions",
        )),
        (Predicate(pred), None | Some(&DataType::BOOLEAN)) => {
            let result = evaluate_predicate(pred, batch, false)?;
            Ok(Arc::new(result))
        }
        (Predicate(_), Some(data_type)) => Err(KernelError::generic(format!(
            "Predicate evaluation produces boolean output, but caller expects {data_type:?}"
        ))),
        (Unary(UnaryExpression { op, expr }), result_type) => {
            let output_type = match op {
                ToJson { .. } | UriEncodeFileLocation | PartitionValueToString => DataType::STRING,
                MapLen => DataType::INTEGER,
            };
            if let Some(expected) = result_type
                && *expected != output_type
            {
                return Err(KernelError::invalid_expression(format!(
                    "{op} operator produces {output_type}, but caller expects {expected}"
                )));
            }
            let input = evaluate_expression(expr, batch, None)?;
            match op {
                ToJson {
                    full_precision_timestamps,
                } => {
                    let formats = if *full_precision_timestamps {
                        STATS_TIMESTAMP_MICROS_FORMATS
                    } else {
                        STATS_TIMESTAMP_MILLIS_FORMATS
                    };
                    Ok(to_json_with_timestamp_formats(&input, formats)?)
                }
                UriEncodeFileLocation => map_changed_strings(&input, op, uri_encode_location),
                MapLen => {
                    as_map_array(&input, "MapLen")?;
                    Ok(length(&input)?)
                }
                PartitionValueToString => partition_value_to_string(&input),
            }
        }
        (Binary(BinaryExpression { op, left, right }), _) => {
            let left_arr = evaluate_expression(left.as_ref(), batch, None)?;
            let right_arr = evaluate_expression(right.as_ref(), batch, None)?;

            type Operation = fn(&dyn Datum, &dyn Datum) -> KernelResult<ArrayRef, ArrowError>;
            let eval: Operation = match op {
                Plus => add,
                Minus => sub,
                Multiply => mul,
                Divide => div,
            };

            validate_array_type(eval(&left_arr, &right_arr)?, result_type)
        }
        (
            Variadic(VariadicExpression {
                op: Coalesce,
                exprs,
            }),
            result_type,
        ) => {
            let mut arrays: Vec<ArrayRef> = Vec::with_capacity(exprs.len());

            for expr in exprs {
                let array = evaluate_expression(expr, batch, result_type)?;
                let null_count = array.null_count();
                arrays.push(array);
                // Short-circuit: if this array has no nulls, we can stop evaluating
                // remaining expressions since no more values are needed.
                if null_count == 0 {
                    break;
                }
            }

            // Coalesce accumulated arrays
            Ok(coalesce_arrays(&arrays, result_type)?)
        }
        (Variadic(VariadicExpression { op: Array, exprs }), result_type) => {
            evaluate_array_expression(exprs, batch, result_type, Ok)
        }
        (Map(map), result_type) => evaluate_map_expression(map, batch, result_type),
        (Opaque(OpaqueExpression { op, exprs }), _) => {
            match op
                .any_ref()
                .downcast_ref::<ArrowOpaqueExpressionOpAdaptor>()
            {
                Some(op) => op.eval_expr(exprs, batch, result_type),
                None => Err(KernelError::unsupported(format!(
                    "Unsupported opaque expression: {op:?}"
                ))),
            }
        }
        (ParseJson(p), _) => {
            let json_arr = evaluate_expression(&p.json_expr, batch, Some(&DataType::STRING))?;
            // Coarser backstop for genuinely malformed JSON (incomplete records, unmatched
            // braces, etc.). Cell-level type-parse failures in failure-prone leaves
            // (Timestamp/Date/Decimal) are handled inside `parse_json_to_struct` itself, which
            // converts them to per-cell NULL rather than failing the batch.
            match parse_json_to_struct(json_arr.as_ref(), p.output_schema.clone()) {
                Ok(parsed) => Ok(Arc::new(parsed) as ArrayRef),
                Err(e) => {
                    warn!(
                        "Failed to parse JSON stats as {}: {e}. Using null stats.",
                        p.output_schema,
                    );
                    let arrow_schema = ArrowSchema::try_from_kernel(p.output_schema.as_ref())?;
                    Ok(new_null_array(
                        &ArrowDataType::Struct(arrow_schema.fields().clone()),
                        json_arr.len(),
                    ))
                }
            }
        }
        (MapToStruct(m), Some(DataType::Struct(output_schema))) => {
            let map_arr = evaluate_expression(&m.map_expr, batch, None)?;
            let timestamp_timezone = TimestampTimezone::try_from_options(&m.options)?;
            let result = evaluate_map_to_struct(&map_arr, output_schema, timestamp_timezone)?;
            Ok(Arc::new(result) as ArrayRef)
        }
        (MapToStruct(_), dt) => Err(KernelError::Generic(format!(
            "MapToStruct expression requires a DataType::Struct result type, but got {dt:?}"
        ))),
        (Cast(c), result_type) => {
            let input = evaluate_expression(&c.expr, batch, None)?;
            let output = evaluate_cast(c, &input)?;
            validate_array_type(output, result_type)
        }
        (CaseWhen(case_when), result_type) => evaluate_case_when(case_when, batch, result_type),
        (Unknown(name), _) => Err(KernelError::unsupported(format!(
            "Unknown expression: {name:?}"
        ))),
    }
}

/// Evaluate an `ARRAY(e0, e1, ..., eN-1)` constructor expression into an Arrow `ListArray`.
///
/// Each input expression produces one column of length M (rows in the batch); the output
/// is an `Array<element_type>` column of length M where row i holds
/// `[arr_0[i], ..., arr_{N-1}[i]]`. The element type is inferred from the inputs (which must
/// all evaluate to the same Arrow element type); at least one input is required.
///
/// When provided, `result_type` must be a [`DataType::Array`]. Its element type is forwarded
/// to the children as a schema hint (struct/nested-array elements need their schema to
/// evaluate, the same way a bare struct expression does), and when it declares the element
/// field non-nullable, no input may contain nulls. See [`VariadicExpressionOp::Array`] for
/// the expression contract. `transform` is applied to each evaluated input before checking
/// element types and nullability.
fn evaluate_array_expression<'a>(
    exprs: impl IntoIterator<Item = &'a Expression>,
    batch: &RecordBatch,
    result_type: Option<&DataType>,
    transform: impl Fn(ArrayRef) -> KernelResult<ArrayRef>,
) -> KernelResult<ArrayRef> {
    let num_rows = batch.num_rows();

    let array_type = match result_type {
        Some(DataType::Array(arr_ty)) => Some(arr_ty.as_ref()),
        Some(other) => {
            return Err(KernelError::generic(format!(
                "Array expression requires a DataType::Array result type, but got {other:?}"
            )));
        }
        None => None,
    };
    let element_kernel_type = array_type.map(|a| a.element_type());
    let contains_null = array_type.is_none_or(|a| a.contains_null());

    let element_arrays: Vec<ArrayRef> = exprs
        .into_iter()
        .map(|expr| -> KernelResult<ArrayRef> {
            transform(evaluate_expression(expr, batch, element_kernel_type)?)
        })
        .try_collect()?;

    let element_type = element_arrays
        .first()
        .ok_or_else(|| KernelError::generic("Array expression requires at least one element"))?
        .data_type()
        .clone();
    // Single pass over the evaluated inputs: every input must evaluate to the shared element
    // type, and (when the element field is declared non-nullable) must not contain nulls --
    // otherwise the output's field metadata would lie about the values it holds.
    for (i, arr) in element_arrays.iter().enumerate() {
        if arr.data_type() != &element_type {
            return Err(KernelError::generic(format!(
                "Array expression inputs must share the same element type; input 0 evaluates \
                 to {element_type:?} but input {i} evaluates to {:?}",
                arr.data_type()
            )));
        }
        if !contains_null && arr.null_count() > 0 {
            return Err(KernelError::generic(format!(
                "Array expression declares non-nullable elements (result_type contains_null \
                 is false) but input {i} contains {} null value(s)",
                arr.null_count()
            )));
        }
    }

    let n = element_arrays.len();
    // Build the flat values buffer in row-major order: row r is [arr_0[r], ..., arr_{n-1}[r]].
    // `MutableArrayData` is type-erased (works for any element type) and avoids the
    // (num_rows * n)-sized indices buffer that `arrow_select::interleave` would require.
    let array_data: Vec<ArrayData> = element_arrays.iter().map(|a| a.to_data()).collect();
    let total_len = num_rows.checked_mul(n).ok_or_else(|| {
        KernelError::generic(format!(
            "Array expression length overflows usize: num_rows={num_rows} * inputs={n}"
        ))
    })?;
    let mut mutable = MutableArrayData::new(array_data.iter().collect(), false, total_len);
    for row in 0..num_rows {
        for col in 0..n {
            mutable.try_extend(col, row, row + 1)?;
        }
    }
    let values = make_array(mutable.freeze());

    // Every row's list has exactly `n` elements. `from_lengths` builds `[0, n, 2n, ..., M*n]`
    // but panics on i32 overflow, so guard first (`LargeListArray` would be needed beyond
    // i32::MAX). `total_len == num_rows * n` was overflow-checked as usize above.
    i32::try_from(total_len).map_err(|_| {
        KernelError::generic(format!(
            "Array expression offsets overflow i32: num_rows={num_rows} * inputs={n}; \
             LargeListArray would be required"
        ))
    })?;
    let offsets = OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(n, num_rows));
    let field = Arc::new(ArrowField::new(
        LIST_ARRAY_ROOT,
        element_type,
        contains_null,
    ));
    let list = ListArray::try_new(field, offsets, values, None)?;
    // Validate the assembled array's element type against the caller-declared result type,
    // consistent with the other expression arms. (Element nullability is enforced above, since
    // `validate_array_type` runs in TypesAndNames mode where nullability checks are a no-op.)
    validate_array_type(Arc::new(list), result_type)
}

fn normalize_map_strings(array: ArrayRef) -> KernelResult<ArrayRef> {
    if !matches!(
        array.data_type(),
        ArrowDataType::Utf8View | ArrowDataType::LargeUtf8
    ) {
        return Ok(array);
    }
    // Arrow checks LargeUtf8 offset overflow, but its Utf8View builder can panic.
    if let Some(views) = array.as_string_view_opt() {
        let bytes = views.iter().flatten().try_fold(0usize, |size, value| {
            size.checked_add(value.len())
                .filter(|size| *size <= i32::MAX as usize)
        });
        require!(
            bytes.is_some(),
            KernelError::generic("Map strings exceed Utf8 offset capacity")
        );
    }
    Ok(cast(&array, &ArrowDataType::Utf8)?)
}

fn evaluate_map_expression(
    map: &MapExpression,
    batch: &RecordBatch,
    result_type: Option<&DataType>,
) -> KernelResult<ArrayRef> {
    let map_type = &map.map_type;
    require!(
        map_type.key_type() == &DataType::STRING && map_type.value_type() == &DataType::STRING,
        KernelError::unsupported("Map expressions currently require string keys and values")
    );
    let declared_type = DataType::from(map_type.clone());
    require!(
        result_type.is_none_or(|ty| ty == &declared_type),
        KernelError::generic("Map result type does not match its declared map type")
    );
    if map.entries.is_empty() {
        return Scalar::Map(MapData::try_new(
            map_type.clone(),
            std::iter::empty::<(Scalar, Scalar)>(),
        )?)
        .to_array(batch.num_rows());
    }
    let key_type = DataType::from(ArrayType::new(map_type.key_type().clone(), false));
    let value_type = DataType::from(ArrayType::new(
        map_type.value_type().clone(),
        map_type.value_contains_null(),
    ));
    let (keys, values): (Vec<_>, Vec<_>) =
        map.entries.iter().map(|(key, value)| (key, value)).unzip();
    let keys = evaluate_array_expression(keys, batch, Some(&key_type), normalize_map_strings)?;
    let values =
        evaluate_array_expression(values, batch, Some(&value_type), normalize_map_strings)?;
    let keys = keys
        .as_list_opt::<i32>()
        .ok_or_else(|| KernelError::internal_error("Map key operands must assemble to a List"))?;
    let values = values
        .as_list_opt::<i32>()
        .ok_or_else(|| KernelError::internal_error("Map value operands must assemble to a List"))?;
    let key_rows = map_string_rows(keys.values(), "MAP", |key| key)?;
    require!(
        key_rows
            .chunks(map.entries.len())
            .all(|row| row.iter().all_unique()),
        KernelError::generic("Map expression contains duplicate keys")
    );
    let entries = StructArray::try_new(
        vec![
            ArrowField::new(MAP_KEY_DEFAULT, keys.values().data_type().clone(), false),
            ArrowField::new(
                MAP_VALUE_DEFAULT,
                values.values().data_type().clone(),
                map_type.value_contains_null(),
            ),
        ]
        .into(),
        vec![keys.values().clone(), values.values().clone()],
        None,
    )?;
    let field = Arc::new(ArrowField::new(
        MAP_ROOT_DEFAULT,
        entries.data_type().clone(),
        false,
    ));
    let map = MapArray::try_new(field, keys.offsets().clone(), entries, None, false)?;
    validate_array_type(Arc::new(map), Some(&declared_type))
}

fn evaluate_case_when(
    case_when: &CaseWhenExpression,
    batch: &RecordBatch,
    result_type: Option<&DataType>,
) -> KernelResult<ArrayRef> {
    let mut remaining_batch = batch.clone();
    let mut remaining_rows: Vec<_> = (0..batch.num_rows()).collect();
    // arrays holds each evaluated branch's results. For each original row, output_row_sources
    // stores (array_index, row_index), identifying its value in arrays[array_index] at row_index.
    // interleave uses this mapping to restore the original row order.
    let mut arrays: Vec<ArrayRef> = Vec::new();
    let mut output_row_sources = vec![(0, 0); batch.num_rows()];
    let mut append_result =
        |expr: &Expression, input: &RecordBatch, output_rows: &mut dyn Iterator<Item = usize>| {
            let values = evaluate_expression(expr, input, result_type)?;
            if values.len() != input.num_rows() && values.len() != 1 {
                return Err(KernelError::internal_error(format!(
                    "CASE WHEN result has {} rows, expected {} or 1",
                    values.len(),
                    input.num_rows(),
                )));
            }
            let array_index = arrays.len();
            let is_scalar = values.len() == 1;
            arrays.push(values);
            // A single-row result is treated as a scalar: every output row reads source row 0.
            for (row, original_row) in output_rows.enumerate() {
                output_row_sources[original_row] = (array_index, if is_scalar { 0 } else { row });
            }
            Ok(())
        };

    for (condition, result) in &case_when.branches {
        if remaining_rows.is_empty() {
            break;
        }
        let condition = evaluate_predicate(condition, &remaining_batch, false)?;
        let true_count = condition.true_count();
        if true_count == 0 {
            continue;
        }
        // Every remaining row is TRUE, so skip filtering: either a full-length all-TRUE mask or
        // a single-row condition treated as a scalar TRUE (FALSE and NULL scalars were skipped
        // above).
        if condition.len() == 1
            || (condition.len() == remaining_rows.len() && true_count == remaining_rows.len())
        {
            append_result(
                result,
                &remaining_batch,
                &mut remaining_rows.iter().copied(),
            )?;
            remaining_rows.clear();
            break;
        }
        let selected =
            BooleanArray::from_iter(condition.iter().map(|value| Some(value == Some(true))));
        let selected_batch = filter_record_batch(&remaining_batch, &selected)?;
        let mut selected_rows = remaining_rows
            .iter()
            .enumerate()
            .filter_map(|(row, &original_row)| selected.value(row).then_some(original_row));
        append_result(result, &selected_batch, &mut selected_rows)?;

        // Later conditions and results see only rows not selected by an earlier WHEN.
        // For example, remaining_rows = [2, 5, 8] and selected = [false, true, false]
        // leaves [2, 8]: original row 5 was handled by this WHEN.
        remaining_rows = remaining_rows
            .into_iter()
            .enumerate()
            .filter_map(|(row, original_row)| (!selected.value(row)).then_some(original_row))
            .collect();
        if !remaining_rows.is_empty() {
            remaining_batch = filter_record_batch(&remaining_batch, &not(&selected)?)?;
        }
    }

    // Empty batches still evaluate ELSE to establish the result type.
    if batch.num_rows() == 0 || !remaining_rows.is_empty() {
        append_result(
            &case_when.else_expr,
            &remaining_batch,
            &mut remaining_rows.iter().copied(),
        )?;
    }

    if arrays.len() == 1 && arrays[0].len() == batch.num_rows() {
        return validate_array_type(arrays.remove(0), result_type);
    }
    let data_type = arrays[0].data_type();
    if arrays.iter().any(|values| values.data_type() != data_type) {
        return Err(KernelError::generic(
            "CASE WHEN branches must have the same type",
        ));
    }
    let values = arrays.iter().map(|array| array.as_ref()).collect_vec();
    validate_array_type(interleave(&values, &output_row_sources)?, result_type)
}

/// Direction for casting between Arrow view and non-view string/binary types.
#[derive(Clone, Copy)]
enum ViewCast {
    ToView,
    ToNonView,
}

/// Casts `input` to `cast_expr.target`, following its [`CastMode`].
fn evaluate_cast(cast_expr: &CastExpression, input: &ArrayRef) -> KernelResult<ArrayRef> {
    let target = ArrowDataType::try_from_kernel(&cast_expr.target)?;
    match cast_expr.options.mode() {
        // Arrow errors (rather than nulls per-value) on a type pair it cannot cast; degrade
        // that to an all-NULL column so an unsupported cast keeps the file.
        CastMode::Safe if !can_cast_types(input.data_type(), &target) => {
            Ok(new_null_array(&target, input.len()))
        }
        CastMode::Safe => Ok(cast(input, &target)?),
        CastMode::Strict => {
            let options = CastOptions {
                safe: false,
                ..Default::default()
            };
            cast_with_options(input, &target, &options).map_err(|err| {
                KernelError::invalid_expression(format!(
                    "Strict cast of {} to {} failed: {err}",
                    input.data_type(),
                    cast_expr.target
                ))
            })
        }
    }
}

/// Casts list element types between view and non-view string/binary variants.
///
/// When [`ViewCast::ToView`], non-view string/binary element types are converted to their view
/// equivalents (e.g. `List<Utf8>` -> `List<Utf8View>`). View container types (`ListView`,
/// `LargeListView`) are preserved.
///
/// When [`ViewCast::ToNonView`], view element types are converted to their non-view equivalents
/// (e.g. `List<Utf8View>` -> `List<Utf8>`). Additionally, view container types are always
/// converted to their non-view equivalents (e.g. `ListView<Int32>` -> `List<Int32>`), even
/// when the element type does not change.
///
/// Nested type conversion is not supported.
fn cast_list_elements(
    vals: &Arc<dyn Array>,
    field: &Arc<ArrowField>,
    dir: ViewCast,
) -> KernelResult<Arc<dyn Array>> {
    let to_type = match dir {
        ViewCast::ToView => match field.data_type() {
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 => ArrowDataType::Utf8View,
            ArrowDataType::Binary | ArrowDataType::LargeBinary => ArrowDataType::BinaryView,
            _ => return Ok(vals.clone()),
        },
        ViewCast::ToNonView => match field.data_type() {
            ArrowDataType::Utf8View => ArrowDataType::Utf8,
            ArrowDataType::BinaryView => ArrowDataType::Binary,
            other => {
                if !matches!(
                    vals.data_type(),
                    ArrowDataType::ListView(_) | ArrowDataType::LargeListView(_)
                ) {
                    return Ok(vals.clone());
                }
                // Container is a view type but element is not -- preserve element type,
                // cast only the container (ListView -> List, LargeListView -> LargeList).
                other.clone()
            }
        },
    };
    let new_field = Arc::new(field.as_ref().clone().with_data_type(to_type));
    let container = list_type_with_element(vals.data_type(), new_field)?;
    let container = match (container, dir) {
        (ArrowDataType::ListView(field), ViewCast::ToNonView) => ArrowDataType::List(field),
        (ArrowDataType::LargeListView(field), ViewCast::ToNonView) => {
            ArrowDataType::LargeList(field)
        }
        (container, _) => container,
    };
    Ok(cast(vals, &container)?)
}

/// This function converts ArrowView types to their non-view type equivalents. This is used for
/// [`evaluate_predicate`] conversion, currently does not support nested conversion. This only
/// supports limited conversions (see code for exactly which).
fn arrow_convert_to_non_view_type(vals: Arc<dyn Array>) -> KernelResult<Arc<dyn Array>> {
    match vals.data_type() {
        ArrowDataType::List(field) => cast_list_elements(&vals, field, ViewCast::ToNonView),
        ArrowDataType::LargeList(field) => cast_list_elements(&vals, field, ViewCast::ToNonView),
        ArrowDataType::ListView(field) => cast_list_elements(&vals, field, ViewCast::ToNonView),
        ArrowDataType::LargeListView(field) => {
            cast_list_elements(&vals, field, ViewCast::ToNonView)
        }
        ArrowDataType::Utf8View => Ok(cast(&vals, &ArrowDataType::Utf8)?),
        ArrowDataType::BinaryView => Ok(cast(&vals, &ArrowDataType::Binary)?),
        _ => Ok(vals),
    }
}

/// Returns, for each row, whether the row's map contains the row's key.
///
/// `map` and `key` are columns with the same number of rows. Row `i` of the result is true when
/// map `i` has key `i`, false otherwise, and NULL when the map or the key is NULL. For example,
/// maps `[{a: 1, b: 2}, {a: 1}, NULL]` with keys `["b", "z", "a"]` give `[true, false, NULL]`.
fn map_has_key(map: &ArrayRef, key: &ArrayRef) -> KernelResult<BooleanArray> {
    let map = as_map_array(map, "MapHasKey")?;
    check_map_has_key_inputs(map, key)?;

    // Give every map entry the key of its row, so one comparison covers all entries.
    let offsets = map.value_offsets();
    let first_entry = offsets[0] as usize;
    let entries_in_row = |row: usize| (offsets[row + 1] - offsets[row]) as usize;
    let row_of_each_entry: UInt32Array = (0..map.len())
        .flat_map(|row| std::iter::repeat_n(row as u32, entries_in_row(row)))
        .collect();
    // View layouts share their bytes, so `take` repeats each key without copying it per entry.
    let entry_keys =
        arrow_convert_to_view_type(map.keys().slice(first_entry, row_of_each_entry.len()))?;
    let key = arrow_convert_to_view_type(key.clone())?;
    let key_for_each_entry = take(key.as_ref(), &row_of_each_entry, None)?;

    // Compare all entries at once, then check each row for at least one match.
    let entry_matches = eq(&entry_keys, &key_for_each_entry)?;
    let has_key = (0..map.len()).map(|row| {
        if map.is_null(row) || key.is_null(row) {
            return None;
        }
        let row_start = offsets[row] as usize - first_entry;
        let row_matches = entry_matches.slice(row_start, entries_in_row(row));
        Some(row_matches.true_count() > 0)
    });
    Ok(has_key.collect())
}

/// Checks that `map_has_key` can compare `key` with the keys of `map`.
///
/// `key` must have one row per map row and the same type as the map keys. String and binary keys
/// may use a different Arrow layout than the map keys, such as `Utf8` against `Utf8View`. Maps
/// with nested key types are rejected.
fn check_map_has_key_inputs(map: &MapArray, key: &ArrayRef) -> KernelResult<()> {
    if key.len() != map.len() {
        return Err(KernelError::invalid_expression(format!(
            "MapHasKey requires one key per map row, but got {} keys for {} rows",
            key.len(),
            map.len()
        )));
    }
    let map_key_type = map.keys().data_type();
    if map_key_type.is_nested() {
        return Err(KernelError::invalid_expression(format!(
            "MapHasKey does not support nested map key type {map_key_type:?}"
        )));
    }
    if key.data_type() != map_key_type && !is_layout_only_difference(key.data_type(), map_key_type)
    {
        return Err(KernelError::invalid_expression(format!(
            "MapHasKey requires a key of the map key type {map_key_type:?}, but got {:?}",
            key.data_type()
        )));
    }
    Ok(())
}

/// When the operand types differ, converts string and binary operands, including list elements, to
/// view layouts. Casting a non-view layout to a view layout is faster than the reverse.
fn align_comparison_operands(
    left: ArrayRef,
    right: ArrayRef,
) -> KernelResult<(ArrayRef, ArrayRef)> {
    if left.data_type() == right.data_type() {
        return Ok((left, right));
    }
    Ok((
        arrow_convert_to_view_type(left)?,
        arrow_convert_to_view_type(right)?,
    ))
}

/// True when both types are string layouts or both are binary layouts. A cast between them keeps
/// every value.
fn is_layout_only_difference(a: &ArrowDataType, b: &ArrowDataType) -> bool {
    use ArrowDataType::*;
    matches!(
        (a, b),
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View)
            | (
                Binary | LargeBinary | BinaryView,
                Binary | LargeBinary | BinaryView
            )
    )
}

fn as_map_array<'a>(array: &'a ArrayRef, op: &str) -> KernelResult<&'a MapArray> {
    array.as_map_opt().ok_or_else(|| {
        KernelError::invalid_expression(format!(
            "{op} requires a map input, but got {:?}",
            array.data_type()
        ))
    })
}

/// Converts Arrow string/binary arrays and their list elements to view representations.
/// Other nested types are preserved.
fn arrow_convert_to_view_type(vals: Arc<dyn Array>) -> KernelResult<Arc<dyn Array>> {
    match vals.data_type() {
        ArrowDataType::List(field) => cast_list_elements(&vals, field, ViewCast::ToView),
        ArrowDataType::LargeList(field) => cast_list_elements(&vals, field, ViewCast::ToView),
        ArrowDataType::ListView(field) => cast_list_elements(&vals, field, ViewCast::ToView),
        ArrowDataType::LargeListView(field) => cast_list_elements(&vals, field, ViewCast::ToView),
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 => {
            Ok(cast(&vals, &ArrowDataType::Utf8View)?)
        }
        ArrowDataType::Binary | ArrowDataType::LargeBinary => {
            Ok(cast(&vals, &ArrowDataType::BinaryView)?)
        }
        _ => Ok(vals),
    }
}

/// Evaluates a (possibly inverted) kernel predicate over a record batch
pub fn evaluate_predicate(
    predicate: &Predicate,
    batch: &RecordBatch,
    inverted: bool,
) -> KernelResult<BooleanArray> {
    use BinaryPredicateOp::*;
    use Predicate::*;

    // Helper to conditionally invert results of arrow operations if we couldn't push down the NOT.
    let maybe_inverted = |result: Cow<'_, BooleanArray>| match inverted {
        true => not(&result),
        false => Ok(result.into_owned()),
    };

    match predicate {
        BooleanExpression(expr) => {
            // Grr -- there's no way to cast an `Arc<dyn Array>` back to its native type, so we
            // can't use `Arc::into_inner` here and must clone instead. At least the inner `Buffer`
            // instances are still cheaply clonable.
            let arr = evaluate_expression(expr, batch, Some(&DataType::BOOLEAN))?;
            match arr.as_any().downcast_ref::<BooleanArray>() {
                Some(arr) => Ok(maybe_inverted(Cow::Borrowed(arr))?),
                None => Err(KernelError::generic("expected boolean array")),
            }
        }
        Not(pred) => evaluate_predicate(pred, batch, !inverted),
        Unary(UnaryPredicate { op, expr }) => {
            let arr = evaluate_expression(expr.as_ref(), batch, None)?;
            match (op, inverted) {
                (UnaryPredicateOp::IsNull, false) => Ok(is_null(&arr)?),
                (UnaryPredicateOp::IsNull, true) => Ok(is_not_null(&arr)?),
                (UnaryPredicateOp::HasUriScheme, _) => {
                    Ok(maybe_inverted(Cow::Owned(has_uri_scheme(&arr)?))?)
                }
            }
        }
        Binary(BinaryPredicate { op, left, right }) => {
            let (left, right) = (left.as_ref(), right.as_ref());

            // IN is different from all the others, and also quite complex, so factor it out.
            //
            // TODO: Factor out as a stand-alone function instead of a closure?
            let eval_in = || match (left, right) {
                (Expression::Literal(_), Expression::Column(_)) => {
                    let left = evaluate_expression(left, batch, None)?;
                    let left = arrow_convert_to_non_view_type(left)?;

                    let right = evaluate_expression(right, batch, None)?;
                    let right = arrow_convert_to_non_view_type(right)?;
                    if let Some(string_arr) = left.as_string_opt::<i32>()
                        && let Some(list_arr) = right.as_list_opt::<i32>()
                        && list_arr.value_type() == ArrowDataType::Utf8
                    {
                        let result = in_list_utf8(string_arr, list_arr)?;
                        return Ok(result);
                    }

                    use ArrowDataType::*;
                    prim_array_cmp! {
                        left, right,
                        (Int8, Int8Type),
                        (Int16, Int16Type),
                        (Int32, Int32Type),
                        (Int64, Int64Type),
                        (UInt8, UInt8Type),
                        (UInt16, UInt16Type),
                        (UInt32, UInt32Type),
                        (UInt64, UInt64Type),
                        (Float16, Float16Type),
                        (Float32, Float32Type),
                        (Float64, Float64Type),
                        (Timestamp(TimeUnit::Second, _), TimestampSecondType),
                        (Timestamp(TimeUnit::Millisecond, _), TimestampMillisecondType),
                        (Timestamp(TimeUnit::Microsecond, _), TimestampMicrosecondType),
                        (Timestamp(TimeUnit::Nanosecond, _), TimestampNanosecondType),
                        (Date32, Date32Type),
                        (Date64, Date64Type),
                        (Time32(TimeUnit::Second), Time32SecondType),
                        (Time32(TimeUnit::Millisecond), Time32MillisecondType),
                        (Time64(TimeUnit::Microsecond), Time64MicrosecondType),
                        (Time64(TimeUnit::Nanosecond), Time64NanosecondType),
                        (Duration(TimeUnit::Second), DurationSecondType),
                        (Duration(TimeUnit::Millisecond), DurationMillisecondType),
                        (Duration(TimeUnit::Microsecond), DurationMicrosecondType),
                        (Duration(TimeUnit::Nanosecond), DurationNanosecondType),
                        (Interval(IntervalUnit::DayTime), IntervalDayTimeType),
                        (Interval(IntervalUnit::YearMonth), IntervalYearMonthType),
                        (Interval(IntervalUnit::MonthDayNano), IntervalMonthDayNanoType),
                        (Decimal128(_, _), Decimal128Type),
                        (Decimal256(_, _), Decimal256Type)
                    }
                }
                (Expression::Literal(lit), Expression::Literal(Scalar::Array(ad))) => {
                    // Logical (SQL) equality, so a NULL never matches another NULL. Struct, array,
                    // and map elements/needles are unsupported: `logical_eq` returns `false` for
                    // them, so they never match, not even a structurally identical value.
                    let exists = ad.array_elements().iter().any(|e| lit.logical_eq(e));
                    Ok(BooleanArray::from(vec![exists; batch.num_rows()]))
                }
                (l, r) => Err(KernelError::invalid_expression(format!(
                    "Invalid right value for (NOT) IN comparison, left is: {l} right is: {r}"
                ))),
            };

            let eval_fn = match (op, inverted) {
                (LessThan, false) => lt,
                (LessThan, true) => gt_eq,
                (GreaterThan, false) => gt,
                (GreaterThan, true) => lt_eq,
                (Equal, false) => eq,
                (Equal, true) => neq,
                (Distinct, false) => distinct,
                (Distinct, true) => not_distinct,
                (In, _) => return Ok(maybe_inverted(Cow::Owned(eval_in()?))?),
                (MapHasKey, _) => {
                    let map = evaluate_expression(left, batch, None)?;
                    let key = evaluate_expression(right, batch, None)?;
                    return Ok(maybe_inverted(Cow::Owned(map_has_key(&map, &key)?))?);
                }
            };

            let left = evaluate_expression(left, batch, None)?;
            let right = evaluate_expression(right, batch, None)?;

            let (left, right) = align_comparison_operands(left, right)?;
            Ok(eval_fn(&left, &right)?)
        }
        Junction(JunctionPredicate { op, preds }) => {
            // Leverage de Morgan's laws (invert the children and swap the operator):
            // NOT(AND(A, B)) = OR(NOT(A), NOT(B))
            // NOT(OR(A, B)) = AND(NOT(A), NOT(B))
            //
            // In case of an empty junction, we return a default value of TRUE (FALSE) for AND (OR),
            // as a "hidden" extra child: AND(TRUE, ...) = AND(...) and OR(FALSE, ...) = OR(...).
            use JunctionPredicateOp::*;
            type Operation =
                fn(&BooleanArray, &BooleanArray) -> KernelResult<BooleanArray, ArrowError>;
            let (reducer, default): (Operation, _) = match (op, inverted) {
                (And, false) | (Or, true) => (and_kleene, true),
                (Or, false) | (And, true) => (or_kleene, false),
            };
            preds
                .iter()
                .map(|pred| evaluate_predicate(pred, batch, inverted))
                .reduce(|l, r| Ok(reducer(&l?, &r?)?))
                .unwrap_or_else(|| Ok(BooleanArray::from(vec![default; batch.num_rows()])))
        }
        MumblingBitmapContains(pred) => {
            let contains = evaluate_mumbling_bitmap_contains(pred, batch)?;
            Ok(if inverted { not(&contains)? } else { contains })
        }
        Opaque(OpaquePredicate { op, exprs }) => {
            match op.any_ref().downcast_ref::<ArrowOpaquePredicateOpAdaptor>() {
                Some(op) => op.eval_pred(exprs, batch, inverted),
                None => Err(KernelError::unsupported(format!(
                    "Unsupported opaque predicate: {op:?}"
                ))),
            }
        }
        Unknown(name) => Err(KernelError::unsupported(format!(
            "Unknown predicate: {name:?}"
        ))),
    }
}

/// Evaluates [`UnaryExpressionOp::PartitionValueToString`]: the Delta partition value string of
/// each row of a primitive `input`.
fn partition_value_to_string(input: &ArrayRef) -> KernelResult<ArrayRef> {
    let op = UnaryExpressionOp::PartitionValueToString;
    let to_utf8 = |array: &ArrayRef, options: CastOptions<'_>| -> KernelResult<ArrayRef> {
        Ok(cast_with_options(array, &ArrowDataType::Utf8, &options)?)
    };
    let format_timestamps = |array: &ArrayRef| {
        to_utf8(
            array,
            CastOptions {
                safe: false,
                format_options: FormatOptions::new()
                    .with_timestamp_format(Some(PARTITION_TIMESTAMP_FORMATS.ntz))
                    .with_timestamp_tz_format(Some(PARTITION_TIMESTAMP_FORMATS.tz)),
            },
        )
    };
    match input.data_type() {
        // Normalize to an Arrow type handled by the arms below.
        ArrowDataType::Dictionary(_, value_type) => {
            partition_value_to_string(&cast(input, value_type)?)
        }
        ArrowDataType::Date64 => partition_value_to_string(&cast(input, &ArrowDataType::Date32)?),
        ArrowDataType::FixedSizeBinary(_) => {
            partition_value_to_string(&cast(input, &ArrowDataType::Binary)?)
        }
        // Arrow formats a timezone-aware value in its own zone, which would print local wall-clock
        // time under the literal `Z`. Relabeling as UTC keeps the instant.
        ArrowDataType::Timestamp(unit, Some(_)) => {
            let utc = ArrowDataType::Timestamp(*unit, Some(Arc::from("UTC")));
            format_timestamps(&cast(input, &utc)?)
        }
        ArrowDataType::Timestamp(_, None) => format_timestamps(input),
        ArrowDataType::Boolean
        | ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64
        | ArrowDataType::Date32
        | ArrowDataType::Decimal128(..) => to_utf8(
            input,
            CastOptions {
                safe: false,
                ..Default::default()
            },
        ),
        ArrowDataType::Float32 => {
            floats_to_strings(input.as_primitive::<Float32Type>(), format_f32)
        }
        ArrowDataType::Float64 => {
            floats_to_strings(input.as_primitive::<Float64Type>(), format_f64)
        }
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            empty_strings_to_null(input, op)
        }
        ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::BinaryView => {
            let strings = to_utf8(
                input,
                CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )?;
            empty_strings_to_null(&strings, op)
        }
        other => Err(KernelError::unsupported(format!(
            "{op} does not support {other} input"
        ))),
    }
}

/// Sets every empty row of a string array of any representation to NULL, keeping the
/// representation. Returns `input` itself when no row is empty.
fn empty_strings_to_null(input: &ArrayRef, op: impl Display) -> KernelResult<ArrayRef> {
    let is_empty = BooleanArray::from(map_string_rows(input, op, str::is_empty)?);
    if is_empty.true_count() == 0 {
        return Ok(input.clone());
    }
    Ok(nullif(input, &is_empty)?)
}

/// Formats each float with `format` in one pass.
fn floats_to_strings<T: ArrowPrimitiveType>(
    values: &PrimitiveArray<T>,
    format: impl Fn(T::Native) -> String,
) -> KernelResult<ArrayRef> {
    // Rendered floats are at most 24 bytes, so this keeps the i32 value offsets from overflowing.
    require!(
        values.len() <= i32::MAX as usize / 32,
        KernelError::generic("Too many rows to serialize floats as partition values")
    );
    let mut builder = StringBuilder::with_capacity(values.len(), values.len() * 8);
    for value in values.iter() {
        builder.append_option(value.map(&format));
    }
    Ok(Arc::new(builder.finish()))
}

/// Applies `f` to every non-NULL row of a string array, keeping NULLs and the input's string
/// representation. Returns `input` itself when `f` borrows every row unchanged. Other array types
/// are an error naming `op`.
fn map_changed_strings(
    input: &ArrayRef,
    op: impl Display,
    f: impl for<'r> Fn(&'r str) -> Cow<'r, str>,
) -> KernelResult<ArrayRef> {
    let mapped = match input.data_type() {
        ArrowDataType::Utf8 => {
            let rows = input.as_string::<i32>();
            let builder = || LargeStringBuilder::with_capacity(rows.len(), rows.values().len());
            // Large offsets keep the build from overflowing; the cast back to Utf8 then returns an
            // error where building a Utf8 array directly would panic.
            replay_changed_rows(rows, builder, f)
                .map(|mapped| cast(&mapped, &ArrowDataType::Utf8))
                .transpose()?
        }
        ArrowDataType::LargeUtf8 => {
            let rows = input.as_string::<i64>();
            let builder = || LargeStringBuilder::with_capacity(rows.len(), rows.values().len());
            replay_changed_rows(rows, builder, f)
        }
        ArrowDataType::Utf8View => {
            let rows = input.as_string_view();
            replay_changed_rows(rows, || StringViewBuilder::with_capacity(rows.len()), f)
        }
        other => {
            return Err(KernelError::invalid_expression(format!(
                "{op} requires a string input, got {other}"
            )));
        }
    };
    Ok(mapped.unwrap_or_else(|| input.clone()))
}

/// `rows` with `f` applied, built with a builder from `make_builder`, or `None` when `f` borrows
/// every row unchanged. Finding the first changed row costs one call of `f` per earlier row and
/// allocates nothing; the rows before it are then copied as they are.
fn replay_changed_rows<'a, B>(
    rows: impl StringArrayType<'a>,
    make_builder: impl FnOnce() -> B,
    f: impl Fn(&'a str) -> Cow<'a, str>,
) -> Option<ArrayRef>
where
    B: ArrayBuilder + Extend<Option<Cow<'a, str>>>,
{
    let first_changed = rows
        .iter()
        .position(|row| row.is_some_and(|row| matches!(f(row), Cow::Owned(_))))?;
    let mut builder = make_builder();
    builder.extend(
        rows.iter()
            .take(first_changed)
            .map(|row| row.map(Cow::Borrowed)),
    );
    builder.extend(rows.iter().skip(first_changed).map(|row| row.map(&f)));
    Some(builder.finish())
}

/// Evaluates [`UnaryPredicateOp::HasUriScheme`] over any string representation.
fn has_uri_scheme(input: &ArrayRef) -> KernelResult<BooleanArray> {
    let has_scheme = map_string_rows(input, "HasUriScheme", |r| scheme_len(r).is_some())?;
    Ok(BooleanArray::from(has_scheme))
}

/// Applies `f` to every non-NULL row of a string array of any representation, keeping NULLs.
/// Other array types are an error naming `op`.
fn map_string_rows<'a, T>(
    input: &'a ArrayRef,
    op: impl Display,
    f: impl FnMut(&'a str) -> T,
) -> KernelResult<Vec<Option<T>>> {
    fn map_rows<'a, T>(
        rows: impl StringArrayType<'a>,
        mut f: impl FnMut(&'a str) -> T,
    ) -> Vec<Option<T>> {
        rows.iter().map(|row| row.map(&mut f)).collect()
    }
    match input.data_type() {
        ArrowDataType::Utf8 => Ok(map_rows(input.as_string::<i32>(), f)),
        ArrowDataType::LargeUtf8 => Ok(map_rows(input.as_string::<i64>(), f)),
        ArrowDataType::Utf8View => Ok(map_rows(input.as_string_view(), f)),
        other => Err(KernelError::invalid_expression(format!(
            "{op} requires a string input, got {other}"
        ))),
    }
}

/// Evaluates [`MumblingBitmapContainsPredicate`] for each row of `batch`.
fn evaluate_mumbling_bitmap_contains(
    pred: &MumblingBitmapContainsPredicate,
    batch: &RecordBatch,
) -> KernelResult<BooleanArray> {
    let value_array = evaluate_expression(pred.value(), batch, Some(&DataType::LONG))?;
    let values = value_array.as_primitive_opt::<Int64Type>().ok_or_else(|| {
        KernelError::invalid_expression(format!(
            "MUMBLING_BITMAP_CONTAINS value must be LONG, got {}",
            value_array.data_type()
        ))
    })?;
    let bitmap = pred.bitmap();
    let contains = |value: i64| u32::try_from(value).is_ok_and(|pos| bitmap.contains(pos));
    Ok(values.iter().map(|value| value.map(contains)).collect())
}

/// `chrono` formats for `TIMESTAMP_NTZ` and `TIMESTAMP` values in JSON stats.
struct TimestampFormats {
    ntz: &'static str,
    tz: &'static str,
}

/// The timestamp encoding [`UnaryExpressionOp::ToJson`] requires by default.
///
/// `%.3f` truncates rather than rounds, and floors below the epoch. Reader subtracts .000999
/// from the query value before comparing it to the max stat so it doesn't skip the wrong files.
///
/// The Delta protocol does not specify how a timestamp stat is rendered, only that it is truncated
/// to milliseconds. Writers may print an offset, a `Z` suffix or no timezone at all. Not printing a
/// timezone is highly discouraged, as parsing may depend on the session local timezone.
///
/// We emit a literal `Z` rather than `%:z`, which would spell `+00:00`. Hardcoding it is correct
/// because the values are formatted in UTC: `arrow_conversion` accepts a timezone-annotated array
/// only when the annotation is UTC.
const STATS_TIMESTAMP_MILLIS_FORMATS: TimestampFormats = TimestampFormats {
    ntz: "%Y-%m-%dT%H:%M:%S%.3f",
    tz: "%Y-%m-%dT%H:%M:%S%.3fZ",
};

/// The timestamp encoding [`UnaryExpressionOp::ToJson`] requires with `full_precision_timestamps`:
/// the same as
/// [`STATS_TIMESTAMP_MILLIS_FORMATS`], but with every microsecond digit.
const STATS_TIMESTAMP_MICROS_FORMATS: TimestampFormats = TimestampFormats {
    ntz: "%Y-%m-%dT%H:%M:%S%.6f",
    tz: "%Y-%m-%dT%H:%M:%S%.6fZ",
};

/// The timestamp encoding of [`UnaryExpressionOp::PartitionValueToString`].
const PARTITION_TIMESTAMP_FORMATS: TimestampFormats = TimestampFormats {
    ntz: PARTITION_TIMESTAMP_NTZ_FORMAT,
    tz: PARTITION_TIMESTAMP_TZ_FORMAT,
};

/// Converts a StructArray to JSON-encoded strings, as [`UnaryExpressionOp::TO_JSON`] does.
#[internal_api]
pub(crate) fn to_json(input: &dyn Datum) -> KernelResult<ArrayRef, ArrowError> {
    to_json_with_timestamp_formats(input, STATS_TIMESTAMP_MILLIS_FORMATS)
}

fn to_json_with_timestamp_formats(
    input: &dyn Datum,
    timestamp_formats: TimestampFormats,
) -> KernelResult<ArrayRef, ArrowError> {
    let (array_ref, _is_scalar) = input.get();
    match array_ref.data_type() {
        ArrowDataType::Struct(_) => {
            let struct_array = array_ref.as_struct_opt().ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "Failed to convert {} to StructArray",
                    array_ref.data_type(),
                ))
            })?;

            let num_rows = struct_array.len();
            if num_rows == 0 {
                return Ok(Arc::new(StringArray::from(Vec::<Option<String>>::new())));
            }

            // Create the encoder using make_encoder with "struct mode" (not "list mode")
            let field = Arc::new(ArrowField::new_struct(
                "root",
                struct_array.fields().iter().cloned().collect_vec(),
                true,
            ));
            let options = EncoderOptions::default()
                .with_struct_mode(StructMode::ObjectOnly)
                .with_timestamp_format(timestamp_formats.ntz.to_string())
                .with_timestamp_tz_format(timestamp_formats.tz.to_string());
            let mut encoder = make_encoder(&field, struct_array, &options)?;

            // Pre-allocate the various buffers
            const ROW_SIZE_ESTIMATE: usize = 64;
            let mut data = Vec::with_capacity(num_rows * ROW_SIZE_ESTIMATE);
            let mut offsets = Vec::with_capacity(num_rows + 1);
            offsets.push(0);
            let mut nulls = NullBufferBuilder::new(num_rows);

            for i in 0..num_rows {
                if struct_array.is_null(i) {
                    nulls.append_null();
                } else {
                    encoder.encode(i, &mut data);
                    nulls.append_non_null();
                }

                // We have to set a valid physical offset even if the entry was null.
                // But it will refer to a 0-byte slice, since we didn't encode any new data.
                let offset = i32::try_from(data.len()).map_err(|_| {
                    ArrowError::InvalidArgumentError("Failed to convert offset".to_string())
                })?;
                offsets.push(offset);
            }

            let array = StringArray::try_new(
                OffsetBuffer::new(offsets.into()),
                data.into(),
                nulls.finish(),
            )?;
            Ok(Arc::new(array))
        }
        _ => Err(ArrowError::InvalidArgumentError(format!(
            "TO_JSON can only be applied to struct arrays, got {:?}",
            array_ref.data_type()
        ))),
    }
}

/// Coalesce multiple arrays into one by selecting the first non-null value from each row.
///
/// This function implements SQL COALESCE semantics: for each row, it iterates through
/// the input arrays from left to right and returns the first non-null value found. If all values
/// are null for a given row, the result will be null for that row.
///
/// # Parameters
/// - `arrays`: Slice of Arrow arrays to coalesce. Must not be empty and all arrays must have the
///   same data type.
/// - `result_type`: Optional expected result type. If provided, must match the arrays' data type.
///
/// # Returns
/// An `ArrayRef` containing the coalesced values with the same number of rows as the input arrays.
///
/// # Errors
/// This function returns an `ArrowError` in the following cases:
/// - **Empty input**: The default engine currently does not support empty COALESCE statements.
/// - **Mismatched row counts**: Not all arrays have the same number of rows.
/// - **Mismatched data types**: Not all arrays have exactly the same data type.
/// - **Invalid result type**: If `result_type` is provided but doesn't match the arrays' data type.
fn coalesce_arrays(
    arrays: &[ArrayRef],
    result_type: Option<&DataType>,
) -> KernelResult<ArrayRef, ArrowError> {
    let Some((first, rest)) = arrays.split_first() else {
        return Err(ArrowError::InvalidArgumentError(
            "The default engine currently does not support empty COALESCE statements".into(),
        ));
    };

    // Validate against the expected output type, if provided
    if let Some(result_type) = result_type {
        let result_type = result_type.try_into_arrow()?;
        if first.data_type() != &result_type {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Requested result type {result_type:?} does not match arrays' data type {:?}",
                first.data_type()
            )));
        }
    }

    // Early exit for single array case
    if rest.is_empty() {
        return Ok(first.clone());
    }

    // Verify all arrays have the same length and data type
    for (i, arr) in rest.iter().enumerate() {
        if arr.len() != first.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Array at index {} has length {}, expected {}",
                i + 1,
                arr.len(),
                first.len()
            )));
        }
        if arr.data_type() != first.data_type() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Array at index {} has type {:?}, but expected {:?}",
                i + 1,
                arr.data_type(),
                first.data_type()
            )));
        }
    }

    // Collect ArrayData for MutableArrayData
    let array_data: Vec<ArrayData> = arrays.iter().map(|arr| arr.to_data()).collect();

    // Build result
    let mut mutable = MutableArrayData::new(array_data.iter().collect(), false, first.len());
    for row in 0..first.len() {
        // Find first non-null value for this row
        match arrays.iter().enumerate().find(|(_, arr)| arr.is_valid(row)) {
            Some((array_idx, _)) => mutable.try_extend(array_idx, row, row + 1)?,
            None => mutable.try_extend_nulls(1)?,
        };
    }

    Ok(make_array(mutable.freeze()))
}

/// Parses one raw partition-value string into its target [`Scalar`], or `None` for a null value.
///
/// An empty string casts via [`PrimitiveType::empty_string_partition_cast`].
/// `timestamp_timezone` applies only to `TIMESTAMP` values without an embedded offset or named
/// timezone; it does not affect `DATE` or `TIMESTAMP_NTZ`.
fn parse_partition_scalar(
    prim: &PrimitiveType,
    raw: &str,
    timestamp_timezone: TimestampTimezone,
) -> KernelResult<Option<Scalar>> {
    if raw.is_empty() {
        return Ok(prim.empty_string_partition_cast());
    }
    match prim {
        PrimitiveType::Date => {
            let days = Date32Type::parse(raw).ok_or_else(|| {
                KernelError::ParseError(raw.to_string(), DataType::Primitive(prim.clone()))
            })?;
            return Ok(Some(Scalar::Date(days)));
        }
        PrimitiveType::Timestamp => {
            let micros = timestamp_timezone.parse_timestamp(raw).ok_or_else(|| {
                KernelError::ParseError(raw.to_string(), DataType::Primitive(prim.clone()))
            })?;
            return Ok(Some(Scalar::Timestamp(micros)));
        }
        PrimitiveType::TimestampNtz => {
            let micros = string_to_datetime(&Utc, raw)
                .map_err(|_| {
                    KernelError::ParseError(raw.to_string(), DataType::Primitive(prim.clone()))
                })?
                .timestamp_micros();
            return Ok(Some(Scalar::TimestampNtz(micros)));
        }
        _ => {}
    }
    let scalar = prim.parse_scalar(raw)?;
    Ok((!matches!(scalar, Scalar::Null(_))).then_some(scalar))
}

/// Evaluates `MAP_TO_STRUCT(map_col, output_schema)`: extracts keys from a `Map<String, String>`
/// and parses each value into its target type, producing a `StructArray`. An empty-string value
/// casts via [`PrimitiveType::empty_string_partition_cast`].
/// `timestamp_timezone` controls `TIMESTAMP` values without an embedded offset or named timezone.
///
/// - Missing keys produce null values
/// - Parse errors are propagated (indicating a broken table)
/// - Duplicate keys are invalid input and their result is undefined
fn evaluate_map_to_struct(
    map_arr: &ArrayRef,
    output_schema: &StructType,
    timestamp_timezone: TimestampTimezone,
) -> KernelResult<StructArray> {
    let map_array = as_map_array(map_arr, "MapToStruct")?;

    let map_keys = map_array
        .keys()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| KernelError::generic("MapToStruct requires maps with string keys"))?;
    let map_values = map_array
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| KernelError::generic("MapToStruct requires maps with string values"))?;

    let num_rows = map_array.len();
    let fields: Vec<&StructField> = output_schema.fields().collect();

    // Pre-build a builder and resolve the PrimitiveType for each output field.
    let mut builders: Vec<Box<dyn ArrayBuilder>> = Vec::with_capacity(fields.len());
    let mut target_types: Vec<&PrimitiveType> = Vec::with_capacity(fields.len());
    for field in &fields {
        let prim = match field.data_type() {
            DataType::Primitive(p) => p,
            other => {
                return Err(KernelError::generic(format!(
                    "MapToStruct only supports primitive target types, got {other:?}"
                )));
            }
        };
        target_types.push(prim);
        let arrow_type = ArrowDataType::try_from_kernel(field.data_type())?;
        builders.push(arrow_array::make_builder(&arrow_type, num_rows));
    }

    // Reverse lookup from field name to field index. Each map key is compared against this once
    // per row, avoiding repeated string comparisons and storing only entries we care about.
    let field_indices: HashMap<&str, usize> = HashMap::from_iter(
        fields
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i)),
    );

    // Per-field index into the flat `map_keys`/`map_values` arrays, tracking the most recently
    // matched map entry for each output field. For a given row with entry range
    // `[entry_start, entry_end)`, checking `matched_entry_idx[i] >= entry_start` tells us whether
    // field `i` was found in that row's map. Because Arrow enforces monotonically increasing
    // offsets, stale matches from earlier rows are naturally below the current row's `entry_start`,
    // so we never need to clear or reinitialize this vector between rows.
    let mut matched_entry_idx: Vec<i32> = vec![-1; fields.len()];

    let offsets = map_array.value_offsets();
    let mut entry_end = offsets[0];

    for row in 0..num_rows {
        let entry_start = entry_end;
        entry_end = offsets[row + 1];

        // Scan this row's map entries (skipped entirely for null rows since offsets still
        // increase monotonically — the empty range means no matches are recorded).
        if map_array.is_valid(row) {
            for entry_idx in entry_start..entry_end {
                let key = map_keys.value(entry_idx as usize);
                if let Some(&i) = field_indices.get(key) {
                    matched_entry_idx[i] = entry_idx;
                }
            }
        }

        for (i, field) in fields.iter().enumerate() {
            let entry_idx = matched_entry_idx[i];
            let builder = builders[i].as_mut();

            // Only process values belonging to the current row (entry_idx >= entry_start)
            // and where the value is non-null.
            if entry_idx >= entry_start && map_values.is_valid(entry_idx as usize) {
                let raw = map_values.value(entry_idx as usize);
                match parse_partition_scalar(target_types[i], raw, timestamp_timezone)? {
                    Some(scalar) => scalar.append_to(builder, 1)?,
                    None => Scalar::append_null(builder, field.data_type(), 1)?,
                }
            } else {
                Scalar::append_null(builder, field.data_type(), 1)?;
            }
        }
    }

    let output_columns: Vec<ArrayRef> = builders.iter_mut().map(|b| b.finish()).collect();
    let arrow_fields: Vec<ArrowField> = fields
        .iter()
        .map(|f| ArrowField::try_from_kernel(*f))
        .try_collect()?;

    // Propagate the input map's null bitmap to the output struct. This is critical:
    // when a map row is null, the loop above appends null to every child builder
    // (since no keys match). Without this null bitmap, the output struct row appears
    // valid (non-null) to Arrow, but its children contain nulls. If any child field
    // is non-nullable, Arrow rejects this as "Found unmasked nulls for non-nullable
    // StructArray field". With the bitmap, the struct row is marked null, which masks
    // the child nulls and satisfies Arrow's validation.
    //
    // This matters during checkpoint creation: the COALESCE expression evaluates
    // MAP_TO_STRUCT for all rows including non-add actions (remove, metadata, protocol)
    // where the partition values map is null. Partition columns declared NOT NULL would
    // cause the checkpoint to fail without this propagation.
    Ok(StructArray::try_new(
        arrow_fields.into(),
        output_columns,
        map_array.nulls().cloned(),
    )?)
}

fn validate_array_type(array: ArrayRef, expected: Option<&DataType>) -> KernelResult<ArrayRef> {
    if let Some(expected) = expected {
        ensure_data_types(expected, array.data_type(), ValidationMode::TypesAndNames)?;
    }
    Ok(array)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::super::expected_timestamp_micros;
    use super::*;
    use crate::EvaluationHandler as _;
    use crate::arrow::array::{
        ArrayData as ArrowArrayData, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray,
        Date32Array, Date64Array, DictionaryArray, FixedSizeBinaryArray, Float32Array,
        Float64Array, Int32Array, Int64Array, IntervalYearMonthArray, LargeBinaryArray,
        LargeStringArray, ListArray, MapBuilder, StringArray, StringBuilder, StringViewArray,
        StructArray, TimestampMicrosecondArray, TimestampMillisecondArray, UInt8Array, UInt16Array,
        UInt32Array, UInt64Array,
    };
    use crate::arrow::buffer::{BooleanBuffer, OffsetBuffer, ScalarBuffer};
    use crate::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Fields, Schema as ArrowSchema,
        TimestampMicrosecondType,
    };
    use crate::engine::arrow_conversion::TryIntoKernel;
    use crate::engine::arrow_expression::ArrowEvaluationHandler;
    use crate::expressions::{
        ArrayData, BinaryExpressionOp, BinaryPredicateOp, Expression as Expr,
        ExpressionStructPatchBuilder, JunctionPredicateOp, MapData, MapToStructOptions,
        Predicate as Pred, StructData, col, column_expr_ref, column_pred, expr, lit, null_lit,
    };
    use crate::mumbling::tests::encode_positions;
    use crate::partition::serialization::serialize_partition_value;
    use crate::schema::{
        ArrayType, DataType, IntervalDayToSecondType, IntervalYearToMonthType, MapType, SchemaRef,
        StructField, StructType, schema, schema_ref,
    };
    use crate::unit_test_utils::assert_result_error_with_message;

    fn create_test_batch() -> RecordBatch {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, false),
            ArrowField::new("b", ArrowDataType::Int32, false),
            ArrowField::new("c", ArrowDataType::Int32, false),
        ]);
        let a_values = Int32Array::from(vec![1, 2, 3]);
        let b_values = Int32Array::from(vec![10, 20, 30]);
        let c_values = Int32Array::from(vec![100, 200, 300]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(a_values), Arc::new(b_values), Arc::new(c_values)],
        )
        .unwrap()
    }

    /// Helper function to validate Int32Array columns in test results
    fn validate_i32_column(result: &StructArray, idx: usize, expected: &[i32]) {
        let col = result
            .column(idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(col.values(), expected);
    }

    fn create_nested_test_batch() -> RecordBatch {
        let inner_schema = ArrowSchema::new(vec![
            ArrowField::new("x", ArrowDataType::Int32, false),
            ArrowField::new("y", ArrowDataType::Int32, false),
        ]);
        let nested_type = ArrowDataType::Struct(inner_schema.fields().clone());
        let schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, false),
            ArrowField::new("nested", nested_type, false),
        ]);

        let x_values = Int32Array::from(vec![1, 2, 3]);
        let y_values = Int32Array::from(vec![10, 20, 30]);
        let nested_struct = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("x", ArrowDataType::Int32, false)),
                Arc::new(x_values) as ArrayRef,
            ),
            (
                Arc::new(ArrowField::new("y", ArrowDataType::Int32, false)),
                Arc::new(y_values) as ArrayRef,
            ),
        ]);

        let a_values = Int32Array::from(vec![100, 200, 300]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(a_values), Arc::new(nested_struct)],
        )
        .unwrap()
    }

    #[test]
    fn test_identity_transforms() {
        let batch = create_test_batch();

        // Test 1: Empty patch (identity) - should be exactly equal to input
        let patch = ExpressionStructPatchBuilder::new();
        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };

        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema))).unwrap();

        // For empty patch, output should be identical to input
        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();

        // Compare each column directly with original batch columns
        for i in 0..3 {
            assert_eq!(struct_result.column(i).as_ref(), batch.column(i).as_ref());
        }

        // Test 2: Nested path identity (struct relocation without modification)
        let nested_batch = create_nested_test_batch();
        let nested_patch = ExpressionStructPatchBuilder::new_nested(["nested"]);

        let nested_output_schema = schema! {
            not_null "x": INTEGER,
            not_null "y": INTEGER,
        };

        let expr_nested = Expr::struct_patch(nested_patch).unwrap();
        let result_nested = evaluate_expression(
            &expr_nested,
            &nested_batch,
            Some(&DataType::from(nested_output_schema)),
        )
        .unwrap();

        // Extract the original nested struct for comparison
        let original_nested = test_utils::get_column!(nested_batch, "nested", StructArray);
        let nested_result = result_nested
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();

        // Compare each column from nested struct directly
        for i in 0..2 {
            assert_eq!(
                nested_result.column(i).as_ref(),
                original_nested.column(i).as_ref()
            );
        }
    }

    #[test]
    fn test_field_operations_and_multiple_insertions() {
        let batch = create_test_batch();

        let patch = ExpressionStructPatchBuilder::new()
            .replace("a", col!("b"))
            .drop("b")
            .prepend(lit(1))
            .prepend(lit(2))
            .prepend(col!("c"))
            .insert_after("c", lit(42))
            .insert_after("c", col!("a"))
            .insert_after("c", lit(99))
            .append(lit(7));

        let output_schema = schema! {
            not_null "pre1": INTEGER,
            not_null "pre2": INTEGER,
            not_null "pre3": INTEGER,
            not_null "a": INTEGER,
            not_null "c": INTEGER,
            not_null "after_c1": INTEGER,
            not_null "after_c2": INTEGER,
            not_null "after_c3": INTEGER,
            not_null "append1": INTEGER,
        };

        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema))).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 9);
        assert_eq!(struct_result.len(), 3);

        // Verify multiple prepends (in order)
        validate_i32_column(struct_result, 0, &[1, 1, 1]);
        validate_i32_column(struct_result, 1, &[2, 2, 2]);
        validate_i32_column(struct_result, 2, &[100, 200, 300]); // column c

        // Verify replaced field 'a' (should be column b values: [10, 20, 30])
        validate_i32_column(struct_result, 3, &[10, 20, 30]);

        // Verify passthrough field 'c' (should be original c values: [100, 200, 300])
        validate_i32_column(struct_result, 4, &[100, 200, 300]);

        // Verify multiple insertions after c (in order)
        validate_i32_column(struct_result, 5, &[42, 42, 42]);
        validate_i32_column(struct_result, 6, &[1, 2, 3]); // original column a
        validate_i32_column(struct_result, 7, &[99, 99, 99]);

        // Verify true appends come after field-specific insertions
        validate_i32_column(struct_result, 8, &[7, 7, 7]);
    }

    #[test]
    fn test_replacement_position_is_independent_of_registration_order() {
        let batch = create_test_batch();

        let patch = ExpressionStructPatchBuilder::new()
            .insert_after("a", lit(42))
            .replace("a", col!("b"));

        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "after_a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };

        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema))).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        validate_i32_column(struct_result, 0, &[10, 20, 30]); // replacement column b
        validate_i32_column(struct_result, 1, &[42, 42, 42]); // insertion after replacement
        validate_i32_column(struct_result, 2, &[10, 20, 30]); // original column b
        validate_i32_column(struct_result, 3, &[100, 200, 300]); // original column c
    }

    #[test]
    fn test_nested_path_transforms() {
        let nested_batch = create_nested_test_batch();

        // Test 1: Simple struct relocation (copy nested struct to top level unchanged)
        let copy_patch = ExpressionStructPatchBuilder::new_nested(["nested"]);

        let copy_output_schema = schema! {
            not_null "x": INTEGER,
            not_null "y": INTEGER,
        };

        let expr_copy = Expr::struct_patch(copy_patch).unwrap();
        let result_copy = evaluate_expression(
            &expr_copy,
            &nested_batch,
            Some(&DataType::from(copy_output_schema)),
        )
        .unwrap();

        // Verify the copy is identical to original nested struct
        let copy_result = result_copy.as_any().downcast_ref::<StructArray>().unwrap();
        let original_nested = test_utils::get_column!(nested_batch, "nested", StructArray);

        for i in 0..2 {
            assert_eq!(
                copy_result.column(i).as_ref(),
                original_nested.column(i).as_ref()
            );
        }

        // Test 2: Modify nested struct and relocate it
        let modify_patch = ExpressionStructPatchBuilder::new_nested(["nested"])
            .replace("x", lit(777))
            .insert_after("y", lit(555));

        let modify_output_schema = schema! {
            not_null "x": INTEGER,
            not_null "y": INTEGER,
            not_null "new_field": INTEGER,
        };

        let expr_modify = Expr::struct_patch(modify_patch).unwrap();
        let result_modify = evaluate_expression(
            &expr_modify,
            &nested_batch,
            Some(&DataType::from(modify_output_schema)),
        )
        .unwrap();

        let modify_result = result_modify
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(modify_result.num_columns(), 3);
        assert_eq!(modify_result.len(), 3);

        // Verify replaced 'x' field (literal 777)
        validate_i32_column(modify_result, 0, &[777, 777, 777]);

        // Verify passthrough 'y' field (original nested.y: [10, 20, 30])
        validate_i32_column(modify_result, 1, &[10, 20, 30]);

        // Verify inserted field (literal 555)
        validate_i32_column(modify_result, 2, &[555, 555, 555]);
    }

    #[test]
    fn test_transform_validation() {
        let batch = create_test_batch();

        // Test unused replacement keys
        let patch = ExpressionStructPatchBuilder::new().replace("missing", lit(1));
        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };

        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema.clone())));
        assert_result_error_with_message(result, "reference invalid input field names");

        // Test unused insertion keys
        let insertion_patch =
            ExpressionStructPatchBuilder::new().insert_after("nonexistent", lit(1));

        let expr2 = Expr::struct_patch(insertion_patch).unwrap();
        let result2 =
            evaluate_expression(&expr2, &batch, Some(&DataType::from(output_schema.clone())));
        assert_result_error_with_message(result2, "reference invalid input field names");

        // Test column count mismatch -- too many output schema fields
        let drop_patch = ExpressionStructPatchBuilder::new().drop("a");

        let wrong_output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };

        let expr3 = Expr::struct_patch(drop_patch).unwrap();
        let result3 =
            evaluate_expression(&expr3, &batch, Some(&DataType::from(wrong_output_schema)));
        assert_result_error_with_message(result3, "Too many fields in output schema");

        // Test column count mismatch -- too few output schema fields
        let drop_patch = ExpressionStructPatchBuilder::new().drop("a");

        let wrong_output_schema = schema! { not_null "c": INTEGER };

        let expr3 = Expr::struct_patch(drop_patch).unwrap();
        let result3 =
            evaluate_expression(&expr3, &batch, Some(&DataType::from(wrong_output_schema)));
        assert_result_error_with_message(result3, "Too few fields in output schema");

        // Test missing output schema
        let patch = ExpressionStructPatchBuilder::new();
        let expr4 = Expr::struct_patch(patch).unwrap();
        let result4 = evaluate_expression(&expr4, &batch, None);
        assert_result_error_with_message(result4, "Data type is required");
    }

    #[test]
    fn test_replacement_occupies_field_position() {
        let batch = create_test_batch();
        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };

        let patch = ExpressionStructPatchBuilder::new().replace("a", lit(1));
        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema.clone())))
                .unwrap();
        let result = result.as_any().downcast_ref::<StructArray>().unwrap();
        validate_i32_column(result, 0, &[1, 1, 1]);
        validate_i32_column(result, 1, &[10, 20, 30]);
        validate_i32_column(result, 2, &[100, 200, 300]);
    }

    #[test]
    fn test_drop_field_if_exists_present() {
        let batch = create_test_batch();
        let patch = ExpressionStructPatchBuilder::new().drop_if_exists("a");
        let output_schema = schema! {
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };
        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema))).unwrap();
        let result = result.as_any().downcast_ref::<StructArray>().unwrap();
        validate_i32_column(result, 0, &[10, 20, 30]);
        validate_i32_column(result, 1, &[100, 200, 300]);
    }

    #[test]
    fn test_drop_field_if_exists_missing() {
        let batch = create_test_batch();
        let patch = ExpressionStructPatchBuilder::new().drop_if_exists("nonexistent");
        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };
        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema))).unwrap();
        let result = result.as_any().downcast_ref::<StructArray>().unwrap();
        validate_i32_column(result, 0, &[1, 2, 3]);
        validate_i32_column(result, 1, &[10, 20, 30]);
        validate_i32_column(result, 2, &[100, 200, 300]);
    }

    #[test]
    fn test_drop_field_non_optional_missing_still_errors() {
        let batch = create_test_batch();
        let patch = ExpressionStructPatchBuilder::new().drop("nonexistent");
        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "b": INTEGER,
            not_null "c": INTEGER,
        };
        let expr = Expr::struct_patch(patch).unwrap();
        let result = evaluate_expression(&expr, &batch, Some(&DataType::from(output_schema)));
        assert_result_error_with_message(result, "reference invalid input field names");
    }

    #[test]
    fn test_struct_expression_schema_validation() {
        let batch = create_test_batch();

        let test_cases = vec![
            (
                "too many schema fields",
                Expr::struct_from([column_expr_ref!("a"), column_expr_ref!("b")]),
                schema! {
                    not_null "a": INTEGER,
                    not_null "b": INTEGER,
                    not_null "c": INTEGER,
                },
            ),
            (
                "too few schema fields",
                Expr::struct_from([
                    column_expr_ref!("a"),
                    column_expr_ref!("b"),
                    column_expr_ref!("c"),
                ]),
                schema! {
                    not_null "a": INTEGER,
                    not_null "b": INTEGER,
                },
            ),
        ];

        for (name, expr, schema) in test_cases {
            let result = evaluate_expression(&expr, &batch, Some(&DataType::from(schema)));
            assert!(result.is_err(), "Test case '{name}' should fail");
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("field count mismatch"),
                "Test case '{name}' should contain 'field count mismatch' error"
            );
        }
    }

    #[test]
    fn test_coalesce_arrays_same_type() {
        // Test with Int32 arrays
        let arr1 = Int32Array::from(vec![Some(1), None, Some(3), None, None, Some(8), None]);
        let arr2 = Int32Array::from(vec![None, Some(2), Some(4), None, Some(6), None, None]);
        let arr3 = Int32Array::from(vec![None, None, None, Some(5), Some(7), Some(9), None]);

        let result =
            coalesce_arrays(&[Arc::new(arr1), Arc::new(arr2), Arc::new(arr3)], None).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(result_array.len(), 7);
        assert_eq!(result_array.value(0), 1); // From arr1
        assert_eq!(result_array.value(1), 2); // From arr2
        assert_eq!(result_array.value(2), 3); // From arr1
        assert_eq!(result_array.value(3), 5); // From arr3
        assert_eq!(result_array.value(4), 6); // From arr2
        assert_eq!(result_array.value(5), 8); // From arr1
        assert!(result_array.is_null(6));

        // Test with String arrays
        let str_arr1 = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]));
        let str_arr2 = Arc::new(StringArray::from(vec![None, Some("b"), None]));

        let str_result = coalesce_arrays(&[str_arr1, str_arr2], None).unwrap();
        let str_result_array = str_result.as_any().downcast_ref::<StringArray>().unwrap();

        assert_eq!(str_result_array.len(), 3);
        assert_eq!(str_result_array.value(0), "a"); // From str_arr1
        assert_eq!(str_result_array.value(1), "b"); // From str_arr2
        assert_eq!(str_result_array.value(2), "c"); // From str_arr1
    }

    #[test]
    fn test_coalesce_arrays_all_nulls() {
        let arr1 = Arc::new(Int32Array::from(vec![None, None, None]));
        let arr2 = Arc::new(Int32Array::from(vec![None, None, None]));

        let result = coalesce_arrays(&[arr1, arr2], None).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(result_array.len(), 3);
        assert!(result_array.is_null(0));
        assert!(result_array.is_null(1));
        assert!(result_array.is_null(2));
    }

    #[test]
    fn test_coalesce_arrays_single_array() {
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let result = coalesce_arrays(std::slice::from_ref(&arr), None).unwrap();

        // Should return the same array
        assert_eq!(result.as_ref(), arr.as_ref());
    }

    #[test]
    fn test_coalesce_arrays_type_mismatch_error() {
        // Test Int32 vs Int64 - should fail
        let int32_arr = Arc::new(Int32Array::from(vec![Some(1), None]));
        let int64_arr = Arc::new(Int64Array::from(vec![None, Some(2)]));

        let result = coalesce_arrays(&[int32_arr, int64_arr], None);
        assert_result_error_with_message(
            result,
            "Array at index 1 has type Int64, but expected Int32",
        );

        // Test Int32 vs String - should fail
        let int_arr = Arc::new(Int32Array::from(vec![Some(1)]));
        let str_arr = Arc::new(StringArray::from(vec![Some("hello")]));

        let result2 = coalesce_arrays(&[int_arr, str_arr], None);
        assert_result_error_with_message(
            result2,
            "Array at index 1 has type Utf8, but expected Int32",
        );
    }

    #[test]
    fn test_coalesce_arrays_length_mismatch_error() {
        // Test arrays with different lengths - should fail
        let arr1 = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let arr2 = Arc::new(Int32Array::from(vec![Some(3), Some(4), Some(5)]));

        let result = coalesce_arrays(&[arr1, arr2], None);
        assert_result_error_with_message(result, "Array at index 1 has length 3, expected 2");
    }

    #[test]
    fn test_coalesce_arrays_empty_input_error() {
        // Test with empty arrays slice - should fail
        let result = coalesce_arrays(&[], None);
        assert_result_error_with_message(result, "empty COALESCE statements");
    }

    #[test]
    fn test_coalesce_arrays_result_type_validation() {
        let arr1 = Arc::new(Int32Array::from(vec![Some(1), None]));
        let arr2 = Arc::new(Int32Array::from(vec![None, Some(2)]));

        // Test with matching result type - should succeed
        let result = coalesce_arrays(&[arr1.clone(), arr2.clone()], Some(&DataType::INTEGER));
        assert!(result.is_ok());

        // Test with mismatched result type - should fail
        let result2 = coalesce_arrays(&[arr1, arr2], Some(&DataType::STRING));
        assert_result_error_with_message(
            result2,
            "Requested result type Utf8 does not match arrays' data type Int32",
        );
    }

    #[test]
    fn test_coalesce_arrays_first_no_nulls() {
        // First array has no nulls - coalesce_arrays still works correctly
        let arr1 = Arc::new(Int32Array::from(vec![1, 2, 3])); // No nulls
        let arr2 = Arc::new(Int32Array::from(vec![10, 20, 30]));

        let result = coalesce_arrays(&[arr1.clone(), arr2], None).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();

        // Result should be arr1's values (first non-null for each row)
        assert_eq!(result_array.len(), 3);
        assert_eq!(result_array.value(0), 1);
        assert_eq!(result_array.value(1), 2);
        assert_eq!(result_array.value(2), 3);
    }

    #[test]
    fn test_coalesce_arrays_second_no_nulls() {
        // First array has nulls, second has none
        let arr1 = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let arr2 = Arc::new(Int32Array::from(vec![10, 20, 30])); // No nulls

        let result = coalesce_arrays(&[arr1, arr2], None).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();

        // Row 0: 1 (from arr1), Row 1: 20 (from arr2), Row 2: 3 (from arr1)
        assert_eq!(result_array.len(), 3);
        assert_eq!(result_array.value(0), 1);
        assert_eq!(result_array.value(1), 20);
        assert_eq!(result_array.value(2), 3);
    }

    #[test]
    fn test_coalesce_expression_short_circuit_first() {
        // Test the short-circuit optimization when first array has no nulls
        let schema = ArrowSchema::new(vec![ArrowField::new("a", ArrowDataType::Int32, false)]);
        let a_values = Int32Array::from(vec![1, 2, 3]); // No nulls
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(a_values)]).unwrap();

        // Create coalesce expression with column that has no nulls, followed by
        // a reference to a non-existent column. If short-circuit works, the
        // non-existent column is never evaluated and no error occurs.
        let expr = expr!(coalesce(col("a"), col("nonexistent")));

        // Should return column "a" directly (short-circuit skips evaluating "nonexistent")
        let result = evaluate_expression(&expr, &batch, Some(&DataType::INTEGER)).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(result_array.values(), &[1, 2, 3]);
    }

    #[test]
    fn test_coalesce_expression_short_circuit_second() {
        // Test short-circuit when second array has no nulls (still needs coalesce)
        let schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, true),
            ArrowField::new("b", ArrowDataType::Int32, false),
        ]);
        let a_values = Int32Array::from(vec![Some(1), None, Some(3)]); // Has nulls
        let b_values = Int32Array::from(vec![10, 20, 30]); // No nulls
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(a_values), Arc::new(b_values)],
        )
        .unwrap();

        // Create coalesce expression: a has nulls, b has none, c doesn't exist.
        // Short-circuit should stop after evaluating b.
        let expr = expr!(coalesce(col("a"), col("b"), col("nonexistent")));

        // Should coalesce a and b, never evaluate "nonexistent"
        let result = evaluate_expression(&expr, &batch, Some(&DataType::INTEGER)).unwrap();
        let result_array = result.as_any().downcast_ref::<Int32Array>().unwrap();
        // Row 0: 1 (from a), Row 1: 20 (from b), Row 2: 3 (from a)
        assert_eq!(result_array.len(), 3);
        assert_eq!(result_array.value(0), 1);
        assert_eq!(result_array.value(1), 20);
        assert_eq!(result_array.value(2), 3);
    }

    #[test]
    fn test_coalesce_expression_short_circuit_type_mismatch() {
        // Verify type validation works when short-circuiting
        let schema = ArrowSchema::new(vec![ArrowField::new("a", ArrowDataType::Int32, false)]);
        let a_values = Int32Array::from(vec![1, 2, 3]); // No nulls - would short-circuit
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(a_values)]).unwrap();

        let expr = expr!(coalesce(col("a")));

        // Request STRING type but array is INT32 - should fail even with short-circuit
        let result = evaluate_expression(&expr, &batch, Some(&DataType::STRING));
        assert!(result.is_err());
    }

    #[test]
    fn test_nested_patches() {
        let nested_batch = create_nested_test_batch();

        let patch = ExpressionStructPatchBuilder::new().replace_at(["nested"], "x", lit(999));

        let output_schema = schema! {
            not_null "a": INTEGER,
            not_null "nested": {
                not_null "x": INTEGER,
                not_null "y": INTEGER,
            },
        };

        let expr = Expr::struct_patch(patch).unwrap();
        let result =
            evaluate_expression(&expr, &nested_batch, Some(&DataType::from(output_schema)))
                .unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 2);
        assert_eq!(struct_result.len(), 3);

        // Verify original field 'a' (should be [100, 200, 300])
        validate_i32_column(struct_result, 0, &[100, 200, 300]);

        // Verify nested patch replaced 'x' with literal 999 and passed through 'y' unchanged.
        let nested_struct_result = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        validate_i32_column(nested_struct_result, 0, &[999, 999, 999]);
        validate_i32_column(nested_struct_result, 1, &[10, 20, 30]);
    }

    #[test]
    fn test_literal_type_validation() {
        let batch = create_test_batch();

        // Valid: literal matches expected type
        let result = evaluate_expression(&lit(42), &batch, Some(&DataType::INTEGER));
        assert!(result.is_ok());

        // Error: literal type mismatch
        let result = evaluate_expression(&lit(42), &batch, Some(&DataType::STRING));
        assert_result_error_with_message(result, "Incorrect datatype");
    }

    #[test]
    fn test_column_type_validation() {
        let batch = create_test_batch();

        // Valid: column matches expected type
        let result = evaluate_expression(&column_expr_ref!("a"), &batch, Some(&DataType::INTEGER));
        assert!(result.is_ok());

        // Error: column type mismatch
        let result = evaluate_expression(&column_expr_ref!("a"), &batch, Some(&DataType::STRING));
        assert_result_error_with_message(result, "Incorrect datatype");
    }

    #[test]
    fn test_binary_type_validation() {
        let batch = create_test_batch();
        let add_expr = Expr::binary(BinaryExpressionOp::Plus, col!("a"), col!("b"));

        // Valid: binary result matches expected type
        let result = evaluate_expression(&add_expr, &batch, Some(&DataType::INTEGER));
        assert!(result.is_ok());

        // Error: binary result type mismatch
        let result = evaluate_expression(&add_expr, &batch, Some(&DataType::STRING));
        assert_result_error_with_message(result, "Incorrect datatype");
    }

    #[rstest]
    #[case::float_double(lit(6_f32), lit(2_f64), DataType::DOUBLE)]
    #[case::double_float(lit(6_f64), lit(2_f32), DataType::DOUBLE)]
    #[case::integer_long(lit(6_i32), lit(2_i64), DataType::LONG)]
    #[case::long_integer(lit(6_i64), lit(2_i32), DataType::LONG)]
    fn test_arithmetic_rejects_mixed_numeric_types(
        #[case] left: Expr,
        #[case] right: Expr,
        #[case] common_type: DataType,
        #[values(
            BinaryExpressionOp::Plus,
            BinaryExpressionOp::Minus,
            BinaryExpressionOp::Multiply,
            BinaryExpressionOp::Divide
        )]
        op: BinaryExpressionOp,
        #[values(false, true)] declare_result_type: bool,
    ) {
        let batch = create_test_batch();
        let expr = Expr::binary(op, left, right);
        // A requested result type validates the output; it does not cast either operand.
        let result_type = declare_result_type.then_some(&common_type);
        assert_result_error_with_message(
            evaluate_expression(&expr, &batch, result_type),
            "Invalid arithmetic operation",
        );
    }

    fn numeric_type_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "f32",
                Arc::new(Float32Array::from(vec![
                    Some(6.0),
                    None,
                    Some(2.0),
                    Some(-2.0),
                ])) as ArrayRef,
            ),
            (
                "f64",
                Arc::new(Float64Array::from(vec![
                    Some(6.0),
                    None,
                    Some(2.0),
                    Some(-2.0),
                ])),
            ),
            (
                "i32",
                Arc::new(Int32Array::from(vec![Some(6), None, Some(2), Some(-2)])),
            ),
            (
                "i64",
                Arc::new(Int64Array::from(vec![Some(6), None, Some(2), Some(-2)])),
            ),
        ])
        .unwrap()
    }

    #[rstest]
    #[case::float(col!("f32"), lit(2_f32), DataType::FLOAT)]
    #[case::double(col!("f64"), lit(2_f64), DataType::DOUBLE)]
    #[case::integer(col!("i32"), lit(2_i32), DataType::INTEGER)]
    #[case::long(col!("i64"), lit(2_i64), DataType::LONG)]
    #[case::float_to_double(Expr::cast(col!("f32"), DataType::DOUBLE), lit(2_f64), DataType::DOUBLE)]
    #[case::integer_to_long(Expr::cast(col!("i32"), DataType::LONG), lit(2_i64), DataType::LONG)]
    fn test_numeric_arithmetic_same_types_and_explicit_casts(
        #[case] left: Expr,
        #[case] right: Expr,
        #[case] result_type: DataType,
    ) {
        let batch = numeric_type_batch();
        let arrow_type = (&result_type).try_into_arrow().unwrap();
        for (op, first, third, last) in [
            (BinaryExpressionOp::Plus, 8.0, 4.0, 0.0),
            (BinaryExpressionOp::Minus, 4.0, 0.0, -4.0),
            (BinaryExpressionOp::Multiply, 12.0, 4.0, -4.0),
            (BinaryExpressionOp::Divide, 3.0, 1.0, -1.0),
        ] {
            let expr = Expr::binary(op, left.clone(), right.clone());
            let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
            let expected = Float64Array::from(vec![Some(first), None, Some(third), Some(last)]);
            let expected = cast(&expected, &arrow_type).unwrap();
            assert_eq!(result.as_ref(), expected.as_ref(), "{expr}");
        }
    }

    #[rstest]
    #[case::float_double(lit(6_f32), lit(2_f64))]
    #[case::double_float(lit(6_f64), lit(2_f32))]
    #[case::integer_long(lit(6_i32), lit(2_i64))]
    #[case::long_integer(lit(6_i64), lit(2_i32))]
    fn test_comparison_rejects_mixed_numeric_types(
        #[case] left: Expr,
        #[case] right: Expr,
        #[values(
            BinaryPredicateOp::Equal,
            BinaryPredicateOp::LessThan,
            BinaryPredicateOp::GreaterThan
        )]
        op: BinaryPredicateOp,
    ) {
        let batch = create_test_batch();
        let pred = Pred::binary(op, left, right);
        assert_result_error_with_message(
            evaluate_predicate(&pred, &batch, false),
            "Invalid comparison operation",
        );
    }

    #[rstest]
    #[case::float(col!("f32"), lit(2_f32))]
    #[case::double(col!("f64"), lit(2_f64))]
    #[case::integer(col!("i32"), lit(2_i32))]
    #[case::long(col!("i64"), lit(2_i64))]
    #[case::float_to_double(Expr::cast(col!("f32"), DataType::DOUBLE), lit(2_f64))]
    #[case::integer_to_long(Expr::cast(col!("i32"), DataType::LONG), lit(2_i64))]
    fn test_numeric_comparison_same_types_and_explicit_casts(
        #[case] left: Expr,
        #[case] right: Expr,
    ) {
        let batch = numeric_type_batch();
        for (op, first, third, last) in [
            (BinaryPredicateOp::Equal, false, true, false),
            (BinaryPredicateOp::LessThan, false, false, true),
            (BinaryPredicateOp::GreaterThan, true, false, false),
        ] {
            let pred = Pred::binary(op, left.clone(), right.clone());
            let result = evaluate_predicate(&pred, &batch, false).unwrap();
            let expected = BooleanArray::from(vec![Some(first), None, Some(third), Some(last)]);
            assert_eq!(result, expected, "{pred}");
        }
    }

    fn divide(left: Expr, right: Expr) -> Expr {
        Expr::binary(BinaryExpressionOp::Divide, left, right)
    }

    #[rstest]
    #[case::equal_non_null(Some(1), Some(1), false)]
    #[case::unequal_non_null(Some(1), Some(2), true)]
    #[case::both_null(None, None, false)]
    #[case::left_null(None, Some(1), true)]
    #[case::right_null(Some(1), None, true)]
    fn test_distinct_is_null_safe(
        #[case] left: Option<i32>,
        #[case] right: Option<i32>,
        #[case] expected: bool,
    ) {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("l", ArrowDataType::Int32, true),
            ArrowField::new("r", ArrowDataType::Int32, true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![left])),
                Arc::new(Int32Array::from(vec![right])),
            ],
        )
        .unwrap();

        let pred = Pred::from_expr(expr!(distinct(col("l"), col("r"))));
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        assert_eq!(result.null_count(), 0);
        assert_eq!(result.value(0), expected);
    }

    /// The two element sources `IN` accepts, both holding `elements`: a literal `Array` scalar
    /// and a single-row `list` column. The batch also carries an `n` column (always `1`) so the
    /// needle can be a column in the operand-shape rejection test.
    fn in_element_sources(elements: &[Option<i32>]) -> (Expr, Expr, RecordBatch) {
        let scalars = elements
            .iter()
            .map(|e| e.map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer));
        let literal = Expr::Literal(Scalar::Array(
            ArrayData::try_new(ArrayType::new(DataType::INTEGER, true), scalars).unwrap(),
        ));

        let item = Arc::new(ArrowField::new("item", ArrowDataType::Int32, true));
        let list = ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, elements.len() as i32])),
            Arc::new(Int32Array::from(elements.to_vec())),
            None,
        );
        let schema = ArrowSchema::new(vec![
            ArrowField::new("n", ArrowDataType::Int32, true),
            ArrowField::new("list", ArrowDataType::List(item), true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![1])), Arc::new(list)],
        )
        .unwrap();
        (literal, col!("list"), batch)
    }

    /// NULL never matches because logical equality treats it as incomparable, including to itself.
    #[rstest]
    #[case::present(Some(2), &[Some(1), Some(2)], true)]
    #[case::absent(Some(9), &[Some(1), Some(2)], false)]
    #[case::null_needle(None, &[Some(1), Some(2)], false)]
    #[case::null_needle_with_null_element(None, &[Some(1), None], false)]
    #[case::null_needle_with_only_null_element(None, &[None], false)]
    #[case::present_alongside_null_element(Some(1), &[Some(1), None], true)]
    #[case::absent_alongside_null_element(Some(9), &[Some(1), None], false)]
    fn test_in_membership_never_nulls(
        #[case] needle: Option<i32>,
        #[case] elements: &[Option<i32>],
        #[case] expected: bool,
    ) {
        let (literal_source, column_source, batch) = in_element_sources(elements);
        let needle = match needle {
            Some(n) => lit(n),
            None => null_lit(DataType::INTEGER),
        };
        for elements in [literal_source, column_source] {
            let pred = Pred::binary(BinaryPredicateOp::In, needle.clone(), elements);
            let result = evaluate_predicate(&pred, &batch, false).unwrap();
            assert_eq!(result.null_count(), 0);
            assert_eq!(result.value(0), expected);

            // `IN` never produces NULL, so `NOT IN` is always its exact complement.
            let result = evaluate_predicate(&Pred::not(pred), &batch, false).unwrap();
            assert_eq!(result.null_count(), 0);
            assert_eq!(result.value(0), !expected);
        }
    }

    /// Nested elements (struct, array, map) have no logical comparison, See
    /// [`Scalar::logical_partial_cmp`].
    #[rstest]
    #[case::struct_element(Scalar::Struct(
        StructData::try_new(
            schema_ref! { nullable "a": INTEGER },
            vec![Scalar::Integer(1)],
        )
        .unwrap(),
    ))]
    #[case::array_element(Scalar::Array(
        ArrayData::try_new(ArrayType::new(DataType::INTEGER, true), vec![1, 2]).unwrap(),
    ))]
    #[case::map_element(Scalar::Map(
        MapData::try_new(
            MapType::new(DataType::STRING, DataType::INTEGER, false),
            vec![("k", 1)],
        )
        .unwrap(),
    ))]
    fn test_in_nested_element_never_matches(#[case] needle: Scalar) {
        // A single-element literal array holding a structurally identical copy of the needle.
        let elements = ArrayData::try_new(
            ArrayType::new(needle.data_type(), true),
            vec![needle.clone()],
        )
        .unwrap();

        let (_, _, batch) = in_element_sources(&[Some(1)]);
        let pred = Pred::binary(
            BinaryPredicateOp::In,
            Expr::Literal(needle),
            Expr::Literal(Scalar::Array(elements)),
        );
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        assert_eq!(result.null_count(), 0);
        assert!(!result.value(0));
    }

    /// Only a literal left operand is supported, so a column needle is rejected regardless of where
    /// the elements come from, as is a right operand that holds no elements at all.
    #[rstest]
    #[case::column_in_literal_array(in_element_sources(&[Some(1), Some(2)]).0)]
    #[case::column_in_column(in_element_sources(&[Some(1), Some(2)]).1)]
    #[case::non_array_right_operand(lit(1))]
    fn test_in_rejects_unsupported_operand_shapes(#[case] right: Expr) {
        let (.., batch) = in_element_sources(&[Some(1), Some(2)]);
        let pred = Pred::binary(BinaryPredicateOp::In, col!("n"), right);
        assert_result_error_with_message(
            evaluate_predicate(&pred, &batch, false),
            "Invalid right value for (NOT) IN comparison",
        );
    }

    fn bitmap_values_batch() -> RecordBatch {
        let positions = Int64Array::from(vec![
            Some(0),
            Some(1),
            Some(2),
            None,
            Some(-1),
            Some(1 << 33),
        ]);
        RecordBatch::try_from_iter([("pos", Arc::new(positions) as ArrayRef)]).unwrap()
    }

    fn bitmap_lookup(positions: &[u32], value: Expr) -> Pred {
        Pred::try_mumbling_bitmap_contains(encode_positions(positions), value).unwrap()
    }

    /// NULL values stay NULL; values no bitmap can hold are never contained.
    #[rstest]
    #[case::contains_one(
        false,
        &[Some(false), Some(true), Some(false), None, Some(false), Some(false)]
    )]
    #[case::inverted(true, &[Some(true), Some(false), Some(true), None, Some(true), Some(true)])]
    fn test_mumbling_bitmap_contains(#[case] inverted: bool, #[case] expected: &[Option<bool>]) {
        let pred = bitmap_lookup(&[1], col!("pos"));
        let result = evaluate_predicate(&pred, &bitmap_values_batch(), inverted).unwrap();
        assert_eq!(result, BooleanArray::from(expected.to_vec()));
    }

    /// The largest position a bitmap can hold is found; positions beyond it are never contained.
    #[rstest]
    #[case::max_position_set(&[2_097_151], &[Some(true), Some(false), Some(false)])]
    #[case::empty_bitmap(&[], &[Some(false); 3])]
    fn test_mumbling_bitmap_contains_range_edges(
        #[case] positions: &[u32],
        #[case] expected: &[Option<bool>],
    ) {
        let values = Int64Array::from(vec![2_097_151, 2_097_152, i64::from(u32::MAX)]);
        let batch = RecordBatch::try_from_iter([("pos", Arc::new(values) as ArrayRef)]).unwrap();
        let pred = bitmap_lookup(positions, col!("pos"));
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        assert_eq!(result, BooleanArray::from(expected.to_vec()));
    }

    #[test]
    fn test_mumbling_bitmap_contains_rejects_non_long_value() {
        assert_result_error_with_message(
            evaluate_predicate(
                &bitmap_lookup(&[1], lit(1i32)),
                &bitmap_values_batch(),
                false,
            ),
            "value must be LONG",
        );
    }

    #[rstest]
    #[case::is_null(false, &[false, true])]
    #[case::is_not_null(true, &[true, false])]
    fn test_is_null_never_yields_null(#[case] inverted: bool, #[case] expected: &[bool]) {
        let schema = ArrowSchema::new(vec![ArrowField::new("n", ArrowDataType::Int32, true)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
        )
        .unwrap();

        let pred = Pred::from_expr(expr!(is_null(col("n"))));
        let result = evaluate_predicate(&pred, &batch, inverted).unwrap();
        assert_eq!(result.null_count(), 0);
        assert_eq!(result.values().iter().collect::<Vec<_>>(), expected);
    }

    /// Builds a string array of each representation kernel reads as STRING.
    type MakeStringArray = fn(Vec<Option<&'static str>>) -> ArrayRef;
    const STRING_ARRAYS: [MakeStringArray; 3] = [
        |l| Arc::new(StringArray::from(l)),
        |l| Arc::new(LargeStringArray::from(l)),
        |l| Arc::new(StringViewArray::from(l)),
    ];

    /// The output keeps the input's representation. Rows before the first one needing encoding
    /// are copied as they are. A slice whose preceding row needs encoding is read only within its
    /// bounds.
    #[rstest]
    #[case::mixed(
        &[
            Some("data/a.parquet"),
            None,
            Some("data/a b.parquet"),
            Some("s3://bucket/a#1.parquet"),
            Some("s3://bucket/b.parquet"),
            None,
        ],
        &[
            Some("data/a.parquet"),
            None,
            Some("data/a%20b.parquet"),
            Some("s3://bucket/a%231.parquet"),
            Some("s3://bucket/b.parquet"),
            None,
        ],
    )]
    #[case::only_a_lone_escape_changes(
        &[Some("data/a.parquet"), None, Some(" ")],
        &[Some("data/a.parquet"), None, Some("%20")],
    )]
    fn test_uri_encode_file_location(
        #[case] locations: &[Option<&'static str>],
        #[case] expected: &[Option<&'static str>],
        #[values(0, 1, 2)] representation: usize,
        #[values(None, Some(&DataType::STRING))] result_type: Option<&'static DataType>,
        #[values(false, true)] sliced: bool,
    ) {
        let make_array = STRING_ARRAYS[representation];
        let input = if sliced {
            let rows = [Some("a b.parquet")]
                .into_iter()
                .chain(locations.iter().copied());
            make_array(rows.collect()).slice(1, locations.len())
        } else {
            make_array(locations.to_vec())
        };
        let batch = RecordBatch::try_from_iter([("l", input.clone())]).unwrap();
        let expr = Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("l"));
        let result = evaluate_expression(&expr, &batch, result_type).unwrap();
        assert_eq!(result.data_type(), input.data_type());
        let result = cast(&result, &ArrowDataType::Utf8).unwrap();
        assert_eq!(
            result.as_string::<i32>(),
            &StringArray::from(expected.to_vec())
        );
    }

    /// An input with nothing to encode is returned as is. A slice is checked only within its
    /// bounds, so a row before it that needs encoding does not matter.
    #[rstest]
    fn test_uri_encode_file_location_returns_unchanged_input(
        #[values(0, 1, 2)] representation: usize,
        #[values(false, true)] sliced: bool,
    ) {
        let unchanged = [Some("data/a.parquet"), None, Some("s3://bucket/a.parquet")];
        let make_array = STRING_ARRAYS[representation];
        let input = if sliced {
            make_array([Some("a b.parquet")].into_iter().chain(unchanged).collect()).slice(1, 3)
        } else {
            make_array(unchanged.to_vec())
        };
        let batch = RecordBatch::try_from_iter([("l", input.clone())]).unwrap();
        let expr = Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("l"));
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        assert!(Arc::ptr_eq(&result, &input));
    }

    #[test]
    fn test_uri_encode_file_location_rejects_non_string_input() {
        let batch =
            RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        let expr = Expr::unary(UnaryExpressionOp::UriEncodeFileLocation, col!("n"));
        let err = evaluate_expression(&expr, &batch, None).unwrap_err();
        assert!(
            matches!(err, KernelError::InvalidExpressionEvaluation(_)),
            "{err}"
        );
    }

    #[rstest]
    fn test_unary_expression_rejects_non_string_output(
        #[values(
            UnaryExpressionOp::TO_JSON,
            UnaryExpressionOp::UriEncodeFileLocation,
            UnaryExpressionOp::PartitionValueToString
        )]
        op: UnaryExpressionOp,
    ) {
        let batch =
            RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(vec!["a"])) as ArrayRef)])
                .unwrap();
        let expr = Expr::unary(op, col!("s"));
        let err = evaluate_expression(&expr, &batch, Some(&DataType::INTEGER)).unwrap_err();
        assert!(
            matches!(err, KernelError::InvalidExpressionEvaluation(_)),
            "{err}"
        );
    }

    fn partition_value_strings(input: ArrayRef) -> KernelResult<Vec<Option<String>>> {
        let batch = RecordBatch::try_from_iter([("v", input)]).unwrap();
        let expr = Expr::partition_value_to_string(col!("v"));
        let result = evaluate_expression(&expr, &batch, Some(&DataType::STRING))?;
        let rows = result.as_string::<i32>();
        Ok(rows.iter().map(|row| row.map(str::to_string)).collect())
    }

    fn scalars_array(scalars: &[Scalar]) -> ArrayRef {
        let arrays: Vec<_> = scalars.iter().map(|s| s.to_array(1).unwrap()).collect();
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        crate::arrow::compute::concat(&refs).unwrap()
    }

    fn decimal(bits: i128, precision: u8, scale: u8) -> Scalar {
        Scalar::decimal(bits, precision, scale).unwrap()
    }

    #[rstest]
    #[case::string(
        vec![Scalar::from("US/East"), Scalar::from(""), Scalar::Null(DataType::STRING)],
        vec![Some("US/East"), None, None],
    )]
    #[case::boolean(
        vec![Scalar::Boolean(true), Scalar::Boolean(false), Scalar::Null(DataType::BOOLEAN)],
        vec![Some("true"), Some("false"), None],
    )]
    #[case::byte(
        vec![Scalar::Byte(i8::MIN), Scalar::Byte(0), Scalar::Byte(i8::MAX)],
        vec![Some("-128"), Some("0"), Some("127")],
    )]
    #[case::short(
        vec![Scalar::Short(i16::MIN), Scalar::Short(7), Scalar::Null(DataType::SHORT)],
        vec![Some("-32768"), Some("7"), None],
    )]
    #[case::integer(
        vec![Scalar::Integer(i32::MIN), Scalar::Integer(42), Scalar::Integer(i32::MAX)],
        vec![Some("-2147483648"), Some("42"), Some("2147483647")],
    )]
    #[case::long(
        vec![Scalar::Long(i64::MIN), Scalar::Long(-1), Scalar::Long(i64::MAX)],
        vec![Some("-9223372036854775808"), Some("-1"), Some("9223372036854775807")],
    )]
    #[case::date(
        vec![Scalar::Date(0), Scalar::Date(19_000), Scalar::Date(-1), Scalar::Date(-25_567)],
        vec![Some("1970-01-01"), Some("2022-01-08"), Some("1969-12-31"), Some("1900-01-01")],
    )]
    #[case::timestamp(
        vec![
            Scalar::Timestamp(0),
            Scalar::Timestamp(1_700_000_000_123_456),
            Scalar::Timestamp(1_700_000_000_000_000),
            Scalar::Timestamp(-1),
            Scalar::Timestamp(-86_400_000_000),
            Scalar::Timestamp(-2_208_988_800_000_001),
            Scalar::Null(DataType::TIMESTAMP),
        ],
        vec![
            Some("1970-01-01T00:00:00.000000Z"),
            Some("2023-11-14T22:13:20.123456Z"),
            Some("2023-11-14T22:13:20.000000Z"),
            Some("1969-12-31T23:59:59.999999Z"),
            Some("1969-12-31T00:00:00.000000Z"),
            Some("1899-12-31T23:59:59.999999Z"),
            None,
        ],
    )]
    #[case::timestamp_ntz(
        vec![
            Scalar::TimestampNtz(0),
            Scalar::TimestampNtz(1_700_000_000_123_456),
            Scalar::TimestampNtz(1_700_000_000_000_000),
            Scalar::TimestampNtz(-1),
            Scalar::Null(DataType::TIMESTAMP_NTZ),
        ],
        vec![
            Some("1970-01-01 00:00:00.000000"),
            Some("2023-11-14 22:13:20.123456"),
            Some("2023-11-14 22:13:20.000000"),
            Some("1969-12-31 23:59:59.999999"),
            None,
        ],
    )]
    #[case::float(
        vec![
            Scalar::Float(1.0),
            Scalar::Float(0.5),
            Scalar::Float(1.0e20),
            Scalar::Float(1.5e-5),
            Scalar::Float(0.001),
            Scalar::Float(9_999_999.0),
            Scalar::Float(10_000_000.0),
            Scalar::Float(f32::MAX),
            Scalar::Float(f32::MIN_POSITIVE),
            Scalar::Float(f32::INFINITY),
            Scalar::Float(f32::NEG_INFINITY),
            Scalar::Float(f32::NAN),
            Scalar::Float(0.0),
            Scalar::Float(-0.0),
            Scalar::Null(DataType::FLOAT),
        ],
        vec![
            Some("1.0"),
            Some("0.5"),
            Some("1.0E20"),
            Some("1.5E-5"),
            Some("0.001"),
            Some("9999999.0"),
            Some("1.0E7"),
            Some("3.4028235E38"),
            Some("1.1754944E-38"),
            Some("Infinity"),
            Some("-Infinity"),
            Some("NaN"),
            Some("0.0"),
            Some("-0.0"),
            None,
        ],
    )]
    #[case::double(
        vec![
            Scalar::Double(1.0),
            Scalar::Double(-2.5),
            Scalar::Double(1.0e20),
            Scalar::Double(1.5e-5),
            Scalar::Double(f64::MAX),
            Scalar::Double(f64::MIN_POSITIVE),
            Scalar::Double(f64::INFINITY),
            Scalar::Double(f64::NEG_INFINITY),
            Scalar::Double(f64::NAN),
            Scalar::Double(0.0),
            Scalar::Double(-0.0),
            Scalar::Null(DataType::DOUBLE),
        ],
        vec![
            Some("1.0"),
            Some("-2.5"),
            Some("1.0E20"),
            Some("1.5E-5"),
            Some("1.7976931348623157E308"),
            Some("2.2250738585072014E-308"),
            Some("Infinity"),
            Some("-Infinity"),
            Some("NaN"),
            Some("0.0"),
            Some("-0.0"),
            None,
        ],
    )]
    #[case::decimal_scale_0(
        vec![decimal(42, 10, 0), decimal(-7, 10, 0)],
        vec![Some("42"), Some("-7")],
    )]
    #[case::decimal_scale_2(
        vec![decimal(4200, 10, 2), decimal(-5, 10, 2), decimal(0, 10, 2), decimal(123, 10, 2)],
        vec![Some("42.00"), Some("-0.05"), Some("0.00"), Some("1.23")],
    )]
    #[case::decimal_max_precision_with_scale(
        vec![
            decimal(10_i128.pow(38) - 1, 38, 18),
            decimal(-(10_i128.pow(38) - 1), 38, 18),
            Scalar::Null(DataType::decimal(38, 18).unwrap()),
        ],
        vec![
            Some("99999999999999999999.999999999999999999"),
            Some("-99999999999999999999.999999999999999999"),
            None,
        ],
    )]
    #[case::decimal_max_precision_scale_0(
        vec![decimal(-(10_i128.pow(38) - 1), 38, 0)],
        vec![Some("-99999999999999999999999999999999999999")],
    )]
    #[case::decimal_max_precision_all_fraction(
        vec![decimal(1, 38, 38)],
        vec![Some("0.00000000000000000000000000000000000001")],
    )]
    #[case::binary(
        vec![
            Scalar::Binary(b"HI".to_vec()),
            Scalar::Binary(vec![]),
            Scalar::Binary("Mu\u{308}nchen".as_bytes().to_vec()),
            Scalar::Null(DataType::BINARY),
        ],
        vec![Some("HI"), None, Some("Mu\u{308}nchen"), None],
    )]
    fn test_partition_value_to_string_matches_serialization(
        #[case] scalars: Vec<Scalar>,
        #[case] expected: Vec<Option<&str>>,
    ) {
        let actual = partition_value_strings(scalars_array(&scalars)).unwrap();
        let serialized: Vec<_> = scalars
            .iter()
            .map(|s| serialize_partition_value(s).unwrap())
            .collect();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|e| e.map(str::to_string))
            .collect();
        assert_eq!(serialized, expected, "serialize_partition_value");
        assert_eq!(actual, expected, "PartitionValueToString");
    }

    #[rstest]
    fn test_partition_value_to_string_keeps_string_representation(
        #[values(0, 1, 2)] representation: usize,
    ) {
        let make_array = STRING_ARRAYS[representation];
        let input = make_array(vec![Some("a"), Some(""), None, Some("b")]);
        let expected_type = input.data_type().clone();
        let batch = RecordBatch::try_from_iter([("v", input)]).unwrap();
        let expr = Expr::partition_value_to_string(col!("v"));
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        assert_eq!(result.data_type(), &expected_type);
        assert_eq!(result.null_count(), 2);
        assert!(result.is_null(1) && result.is_null(2));
    }

    #[test]
    fn test_partition_value_to_string_returns_unchanged_strings_without_empty_rows() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]));
        let batch = RecordBatch::try_from_iter([("v", input.clone())]).unwrap();
        let expr = Expr::partition_value_to_string(col!("v"));
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        assert!(Arc::ptr_eq(&result, &input));
    }

    #[rstest]
    #[case::unix_micros_utc(
        Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]).with_timezone("UTC")),
        vec![Scalar::Timestamp(-1), Scalar::Null(DataType::TIMESTAMP)],
        vec![Some("1969-12-31T23:59:59.999999Z"), None],
    )]
    #[case::non_utc_offset_timezone(
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
                .with_timezone("+05:00"),
        ),
        vec![Scalar::Timestamp(1_700_000_000_123_456), Scalar::Null(DataType::TIMESTAMP)],
        vec![Some("2023-11-14T22:13:20.123456Z"), None],
    )]
    #[case::named_timezone(
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
                .with_timezone("America/Los_Angeles"),
        ),
        vec![Scalar::Timestamp(1_700_000_000_123_456), Scalar::Null(DataType::TIMESTAMP)],
        vec![Some("2023-11-14T22:13:20.123456Z"), None],
    )]
    #[case::millis_ntz(
        Arc::new(TimestampMillisecondArray::from(vec![Some(1_500)])),
        vec![Scalar::TimestampNtz(1_500_000)],
        vec![Some("1970-01-01 00:00:01.500000")],
    )]
    #[case::date64(
        Arc::new(Date64Array::from(vec![Some(0), Some(19_000 * 86_400_000), None])),
        vec![Scalar::Date(0), Scalar::Date(19_000), Scalar::Null(DataType::DATE)],
        vec![Some("1970-01-01"), Some("2022-01-08"), None],
    )]
    #[case::dictionary_string(
        Arc::new(DictionaryArray::<Int32Type>::from_iter([Some("US/East"), Some(""), None])),
        vec![Scalar::from("US/East"), Scalar::from(""), Scalar::Null(DataType::STRING)],
        vec![Some("US/East"), None, None],
    )]
    #[case::dictionary_date(
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(1), None, Some(0)]),
                Arc::new(Date32Array::from(vec![0, 19_000])),
            )
            .unwrap(),
        ),
        vec![Scalar::Date(19_000), Scalar::Null(DataType::DATE), Scalar::Date(0)],
        vec![Some("2022-01-08"), None, Some("1970-01-01")],
    )]
    #[case::fixed_size_binary(
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(b"HI".as_slice()), None, Some(b"Mu".as_slice())].into_iter(),
                2,
            )
            .unwrap(),
        ),
        vec![
            Scalar::Binary(b"HI".to_vec()),
            Scalar::Null(DataType::BINARY),
            Scalar::Binary(b"Mu".to_vec()),
        ],
        vec![Some("HI"), None, Some("Mu")],
    )]
    #[case::uint8(
        Arc::new(UInt8Array::from(vec![Some(0), Some(255), None])),
        vec![Scalar::Short(0), Scalar::Short(255), Scalar::Null(DataType::SHORT)],
        vec![Some("0"), Some("255"), None],
    )]
    #[case::uint16(
        Arc::new(UInt16Array::from(vec![Some(65_535), None])),
        vec![Scalar::Integer(65_535), Scalar::Null(DataType::INTEGER)],
        vec![Some("65535"), None],
    )]
    #[case::uint32(
        Arc::new(UInt32Array::from(vec![Some(4_294_967_295), None])),
        vec![Scalar::Long(4_294_967_295), Scalar::Null(DataType::LONG)],
        vec![Some("4294967295"), None],
    )]
    #[case::uint64(
        Arc::new(UInt64Array::from(vec![Some(i64::MAX as u64), None])),
        vec![Scalar::Long(i64::MAX), Scalar::Null(DataType::LONG)],
        vec![Some("9223372036854775807"), None],
    )]
    #[case::large_binary(
        Arc::new(LargeBinaryArray::from(vec![Some(b"ab".as_slice()), None])),
        vec![Scalar::Binary(b"ab".to_vec()), Scalar::Null(DataType::BINARY)],
        vec![Some("ab"), None],
    )]
    #[case::binary_view(
        Arc::new(BinaryViewArray::from(vec![Some(b"ab".as_slice()), Some(b"".as_slice())])),
        vec![Scalar::Binary(b"ab".to_vec()), Scalar::Binary(vec![])],
        vec![Some("ab"), None],
    )]
    fn test_partition_value_to_string_other_arrow_representations_match_serialization(
        #[case] input: ArrayRef,
        #[case] scalars: Vec<Scalar>,
        #[case] expected: Vec<Option<&str>>,
    ) {
        let expected: Vec<Option<String>> = expected
            .into_iter()
            .map(|e| e.map(str::to_string))
            .collect();
        let serialized: Vec<_> = scalars
            .iter()
            .map(|s| serialize_partition_value(s).unwrap())
            .collect();
        assert_eq!(serialized, expected, "serialize_partition_value");
        assert_eq!(partition_value_strings(input).unwrap(), expected);
    }

    #[test]
    fn test_partition_value_to_string_rejects_invalid_utf8_binary() {
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&[0xFF_u8, 0xFE][..])]));
        let err = partition_value_strings(input).unwrap_err();
        assert!(
            matches!(err.without_backtrace(), KernelError::Arrow(_)),
            "{err}"
        );
    }

    #[rstest]
    #[case::year_month_interval(
        Arc::new(IntervalYearMonthArray::from(vec![12])) as ArrayRef
    )]
    #[case::list(
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(1)])])) as ArrayRef
    )]
    fn test_partition_value_to_string_rejects_unsupported_types(#[case] input: ArrayRef) {
        let err = partition_value_strings(input).unwrap_err();
        assert!(
            matches!(err.without_backtrace(), KernelError::Unsupported(_)),
            "{err}"
        );
    }

    #[rstest]
    #[case::year_month_column(
        StructType::try_new([StructField::nullable(
            "i",
            DataType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth),
        )])
        .unwrap(),
        col!("i"),
    )]
    #[case::day_time_nested_column(
        StructType::try_new([StructField::nullable(
            "s",
            StructType::try_new([StructField::nullable(
                "d",
                DataType::interval_day_time(IntervalDayToSecondType::IntervalDay),
            )])
            .unwrap(),
        )])
        .unwrap(),
        col!("s.d"),
    )]
    #[case::year_month_literal(
        StructType::try_new([StructField::nullable("v", DataType::STRING)]).unwrap(),
        lit(Scalar::interval_year_month(12, IntervalYearToMonthType::IntervalYear).unwrap()),
    )]
    #[case::day_time_literal(
        StructType::try_new([StructField::nullable("v", DataType::STRING)]).unwrap(),
        lit(
            Scalar::interval_day_time(86_400_000_000, IntervalDayToSecondType::IntervalDay)
                .unwrap()
        ),
    )]
    fn test_partition_value_to_string_rejects_interval_operands(
        #[case] schema: StructType,
        #[case] operand: Expr,
    ) {
        // GIVEN: a PARTITION_VALUE_TO_STRING whose operand is an interval column or literal
        // WHEN: the evaluator is constructed
        let expr = Expr::partition_value_to_string(operand);
        let result = ArrowEvaluationHandler.new_expression_evaluator(
            Arc::new(schema),
            Arc::new(expr),
            DataType::STRING,
        );
        // THEN: construction fails with Unsupported, before any batch is evaluated
        let err = result.err().expect("interval operand must be rejected");
        assert!(
            matches!(err.without_backtrace(), KernelError::Unsupported(_)),
            "{err}"
        );
    }

    #[test]
    fn test_partition_value_to_string_predicate_rejects_interval_column() {
        // GIVEN: a predicate comparing PARTITION_VALUE_TO_STRING of an interval column
        let schema = StructType::try_new([StructField::nullable(
            "i",
            DataType::interval_year_month(IntervalYearToMonthType::IntervalYearToMonth),
        )])
        .unwrap();
        let pred = Expr::partition_value_to_string(col!("i")).eq(lit("1-0"));
        // WHEN: the predicate evaluator is constructed
        let result =
            ArrowEvaluationHandler.new_predicate_evaluator(Arc::new(schema), Arc::new(pred));
        // THEN: construction fails with Unsupported
        let err = result.err().expect("interval operand must be rejected");
        assert!(
            matches!(err.without_backtrace(), KernelError::Unsupported(_)),
            "{err}"
        );
    }

    /// Each reference paired with whether it has a URI scheme.
    const HAS_URI_SCHEME_CASES: &[(Option<&str>, Option<bool>)] = &[
        (Some("s3://bucket/a.parquet"), Some(true)),
        (
            Some("abfss://c@a.dfs.core.windows.net/t/a b.parquet"),
            Some(true),
        ),
        (Some("C:/data"), Some(true)),
        (Some("x+y.z-1:rest"), Some(true)),
        (Some("data/a.parquet"), Some(false)),
        (Some("data/a:b.parquet"), Some(false)),
        (Some("1abc:/a"), Some(false)),
        (Some(":a"), Some(false)),
        (Some(""), Some(false)),
        (None, None),
    ];

    #[rstest]
    fn test_has_uri_scheme(
        #[values(
            |r| Arc::new(StringArray::from(r)) as ArrayRef,
            |r| Arc::new(LargeStringArray::from(r)) as ArrayRef,
            |r| Arc::new(StringViewArray::from(r)) as ArrayRef
        )]
        make_array: fn(Vec<Option<&'static str>>) -> ArrayRef,
        #[values(false, true)] inverted: bool,
    ) {
        let references = HAS_URI_SCHEME_CASES.iter().map(|(r, _)| *r).collect();
        let batch = RecordBatch::try_from_iter([("r", make_array(references))]).unwrap();
        let result =
            evaluate_predicate(&Pred::has_uri_scheme(col!("r")), &batch, inverted).unwrap();
        let expected: BooleanArray = HAS_URI_SCHEME_CASES
            .iter()
            .map(|(_, has_scheme)| has_scheme.map(|h| h != inverted))
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_has_uri_scheme_rejects_non_string_input() {
        let batch =
            RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        let err = evaluate_predicate(&Pred::has_uri_scheme(col!("n")), &batch, false).unwrap_err();
        assert!(
            matches!(err, KernelError::InvalidExpressionEvaluation(_)),
            "{err}"
        );
    }

    #[rstest]
    #[case::and_false_beats_null(JunctionPredicateOp::And, Some(false), None, Some(false))]
    #[case::and_null_left_false_right(JunctionPredicateOp::And, None, Some(false), Some(false))]
    #[case::and_true_with_null_is_null(JunctionPredicateOp::And, Some(true), None, None)]
    #[case::and_both_null_is_null(JunctionPredicateOp::And, None, None, None)]
    #[case::or_true_beats_null(JunctionPredicateOp::Or, Some(true), None, Some(true))]
    #[case::or_null_left_true_right(JunctionPredicateOp::Or, None, Some(true), Some(true))]
    #[case::or_false_with_null_is_null(JunctionPredicateOp::Or, Some(false), None, None)]
    #[case::or_both_null_is_null(JunctionPredicateOp::Or, None, None, None)]
    fn test_junction_uses_kleene_logic(
        #[case] op: JunctionPredicateOp,
        #[case] left: Option<bool>,
        #[case] right: Option<bool>,
        #[case] expected: Option<bool>,
    ) {
        let schema = ArrowSchema::new(vec![ArrowField::new("x", ArrowDataType::Int32, false)]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();

        let operand = |v: Option<bool>| match v {
            Some(b) => Pred::literal(b),
            None => Pred::NULL,
        };
        let pred = Pred::junction(op, [operand(left), operand(right)]);

        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        let actual = result.is_valid(0).then(|| result.value(0));
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_divide_integer_truncates_and_rejects_zero_divisor() {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("n", ArrowDataType::Int32, false),
            ArrowField::new("d", ArrowDataType::Int32, false),
            ArrowField::new("zero", ArrowDataType::Int32, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(Int32Array::from(vec![0])),
            ],
        )
        .unwrap();

        let quotient = evaluate_expression(
            &divide(col!("n"), col!("d")),
            &batch,
            Some(&DataType::INTEGER),
        )
        .unwrap();
        assert_eq!(
            quotient.as_any().downcast_ref::<Int32Array>().unwrap(),
            &Int32Array::from(vec![3])
        );

        let result = evaluate_expression(
            &divide(col!("n"), col!("zero")),
            &batch,
            Some(&DataType::INTEGER),
        );
        assert_result_error_with_message(result, "Divide by zero");
    }

    #[test]
    fn test_divide_float_by_zero_yields_infinity_and_nan() {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("n", ArrowDataType::Float64, false),
            ArrowField::new("zero", ArrowDataType::Float64, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Float64Array::from(vec![7.0])),
                Arc::new(Float64Array::from(vec![0.0])),
            ],
        )
        .unwrap();

        let eval = |expr| {
            let array = evaluate_expression(&expr, &batch, Some(&DataType::DOUBLE)).unwrap();
            assert_eq!(array.null_count(), 0);
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
        };

        assert!(eval(divide(col!("n"), col!("zero"))).is_infinite());
        assert!(eval(divide(col!("zero"), col!("zero"))).is_nan());
    }

    fn create_json_batch() -> RecordBatch {
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings = StringArray::from(vec![
            Some(r#"{"a": 1, "b": "hello"}"#),
            Some(r#"{"a": 2, "b": "world"}"#),
            Some(r#"{"a": 3, "b": "test"}"#),
        ]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap()
    }

    #[rstest]
    #[case::keeps_on_true(Some(true), false)]
    #[case::nulls_on_false(Some(false), true)]
    #[case::nulls_on_null(None, true)]
    fn test_struct_nullability_predicate_keeps_only_true_rows(
        #[case] predicate: Option<bool>,
        #[case] expect_null_struct: bool,
    ) {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("v", ArrowDataType::Int32, true),
            ArrowField::new("p", ArrowDataType::Boolean, true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(BooleanArray::from(vec![predicate])),
            ],
        )
        .unwrap();

        let output_type = DataType::from(schema! { nullable "v": INTEGER });
        let expr = Expr::struct_with_nullability_from(
            [Arc::new(col!("v"))],
            Arc::new(Expr::from_pred(Pred::from_expr(col!("p")))),
        );

        let result = evaluate_expression(&expr, &batch, Some(&output_type)).unwrap();
        let result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(result.is_null(0), expect_null_struct);
    }

    /// Delta truncates timestamp stats down to milliseconds, so `ToJson` must emit exactly three
    /// fractional digits, floored: a max stat above the true value lets readers prune a file that
    /// still holds a matching row. `full_precision_timestamps` keeps all six microsecond digits.
    /// `Timestamp` carries a `Z` suffix, `TimestampNtz` none.
    #[rstest]
    // Sub-millisecond digits are dropped, not rounded (.298677 -> .298).
    #[case::micros_dropped(
        1_783_007_755_298_677,
        "2026-07-02T15:55:55.298",
        "2026-07-02T15:55:55.298677"
    )]
    // A value that would carry to the next second if the formatter rounded instead of truncating.
    #[case::no_round_up(
        1_783_007_755_999_900,
        "2026-07-02T15:55:55.999",
        "2026-07-02T15:55:55.999900"
    )]
    // Pre-epoch: -1500us must floor to -2ms (.998), not truncate toward zero to -1ms (.999).
    #[case::pre_epoch_floors(-1_500, "1969-12-31T23:59:59.998", "1969-12-31T23:59:59.998500")]
    // Whole milliseconds keep their trailing zeros rather than collapsing to fewer digits.
    #[case::exact_millis(
        1_783_007_755_000_000,
        "2026-07-02T15:55:55.000",
        "2026-07-02T15:55:55.000000"
    )]
    fn test_to_json_timestamp_precision(
        #[case] micros: i64,
        #[case] expected_millis: &str,
        #[case] expected_micros: &str,
        #[values(None, Some("UTC"))] timezone: Option<&str>,
        #[values(false, true)] full_precision_timestamps: bool,
    ) {
        let array = TimestampMicrosecondArray::from(vec![micros]);
        let array: ArrayRef = match timezone {
            Some(tz) => Arc::new(array.with_timezone(tz)),
            None => Arc::new(array),
        };
        let field = ArrowField::new("ts", array.data_type().clone(), true);
        let value = StructArray::from(vec![(Arc::new(field), array)]);

        let expected = if full_precision_timestamps {
            expected_micros
        } else {
            expected_millis
        };
        // A UTC-annotated array renders the protocol's `Z` suffix; NTZ has no offset at all.
        let suffix = if timezone.is_some() { "Z" } else { "" };
        assert_eq!(
            to_json_string(full_precision_timestamps, value),
            format!(r#"{{"ts":"{expected}{suffix}"}}"#)
        );
    }

    /// Every spelling of the UTC annotation must render the same literal `Z` form rather than a
    /// numeric offset. Nested too, since arrow applies the format per array at any depth.
    #[rstest]
    fn test_to_json_renders_utc_timestamps_with_a_z_suffix(
        #[values("UTC", "Etc/UTC", "+00:00")] timezone: &str,
    ) {
        let expected = "2026-07-02T15:55:55.298Z";
        let ts = Arc::new(
            TimestampMicrosecondArray::from(vec![1_783_007_755_298_677i64]).with_timezone(timezone),
        ) as ArrayRef;
        let leaf = ArrowField::new("ts", ts.data_type().clone(), true);
        let inner = StructArray::from(vec![(Arc::new(leaf), ts)]);

        let nested_field = ArrowField::new("minValues", inner.data_type().clone(), true);
        let outer = StructArray::from(vec![(
            Arc::new(nested_field),
            Arc::new(inner.clone()) as ArrayRef,
        )]);

        for (value, expected) in [
            (inner, format!(r#"{{"ts":"{expected}"}}"#)),
            (outer, format!(r#"{{"minValues":{{"ts":"{expected}"}}}}"#)),
        ] {
            assert_eq!(
                to_json_string(false, value),
                expected,
                "timezone {timezone}"
            );
        }
    }

    /// `ParseJson` recovers what `ToJson` wrote with `full_precision_timestamps` exactly, and
    /// recovers its default output only down to the millisecond.
    #[rstest]
    #[case::full_precision(true, 1_783_007_755_298_677)]
    #[case::millis(false, 1_783_007_755_298_000)]
    fn test_parse_json_round_trips_timestamp_json(
        #[case] full_precision_timestamps: bool,
        #[case] expected_micros: i64,
    ) {
        let micros = 1_783_007_755_298_677;
        let ts = Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC"))
            as ArrayRef;
        let ntz = Arc::new(TimestampMicrosecondArray::from(vec![micros])) as ArrayRef;
        let value = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("ts", ts.data_type().clone(), true)),
                ts,
            ),
            (
                Arc::new(ArrowField::new("ntz", ntz.data_type().clone(), true)),
                ntz,
            ),
        ]);
        let schema = ArrowSchema::new(vec![ArrowField::new("s", value.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(value)]).unwrap();

        let output_schema = schema_ref! {
            nullable "ts": TIMESTAMP,
            nullable "ntz": TIMESTAMP_NTZ,
        };
        let op = UnaryExpressionOp::ToJson {
            full_precision_timestamps,
        };
        let expr = Expr::parse_json(Expr::unary(op, col!("s")), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        let result = result.as_struct();
        for name in ["ts", "ntz"] {
            let parsed = result
                .column_by_name(name)
                .unwrap()
                .as_primitive::<TimestampMicrosecondType>();
            assert_eq!(parsed.value(0), expected_micros, "{name}");
        }
    }

    #[rstest]
    #[case::non_string_output(Some(&DataType::INTEGER), "but caller expects integer")]
    #[case::non_struct_input(Some(&DataType::STRING), "TO_JSON can only be applied to struct")]
    fn test_to_json_rejects_invalid_types(
        #[case] result_type: Option<&DataType>,
        #[case] expected_error: &str,
        #[values(false, true)] full_precision_timestamps: bool,
    ) {
        let op = UnaryExpressionOp::ToJson {
            full_precision_timestamps,
        };
        let expr = Expr::unary(op, col!("a"));
        let result = evaluate_expression(&expr, &create_test_batch(), result_type);
        assert_result_error_with_message(result, expected_error);
    }

    /// Evaluates `ToJson` over a one-column batch wrapping `value` and returns the encoded row.
    fn to_json_string(full_precision_timestamps: bool, value: StructArray) -> String {
        let schema = ArrowSchema::new(vec![ArrowField::new("s", value.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(value)]).unwrap();
        let op = UnaryExpressionOp::ToJson {
            full_precision_timestamps,
        };
        let expr = Expr::unary(op, col!("s"));
        let result = evaluate_expression(&expr, &batch, Some(&DataType::STRING)).unwrap();
        let result = result.as_any().downcast_ref::<StringArray>().unwrap();
        result.value(0).to_string()
    }

    /// Base64 would render `0xABCD` as `q80=`.
    #[test]
    fn test_to_json_encodes_binary_as_hex_and_nests_structs_and_arrays() {
        let item = Arc::new(ArrowField::new("item", ArrowDataType::Int32, true));
        let list = ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2])),
            Arc::new(Int32Array::from(vec![1, 2])),
            None,
        );
        let inner = Fields::from(vec![Arc::new(ArrowField::new(
            "z",
            ArrowDataType::Int32,
            true,
        ))]);
        let nested = StructArray::new(
            inner.clone(),
            vec![Arc::new(Int32Array::from(vec![7]))],
            None,
        );
        let fields = Fields::from(vec![
            Arc::new(ArrowField::new("b", ArrowDataType::Binary, true)),
            Arc::new(ArrowField::new("l", ArrowDataType::List(item), true)),
            Arc::new(ArrowField::new("n", ArrowDataType::Struct(inner), true)),
        ]);
        let value = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(BinaryArray::from(vec![&[0xABu8, 0xCDu8][..]])),
                Arc::new(list),
                Arc::new(nested),
            ],
            None,
        );
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "s",
            ArrowDataType::Struct(fields),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(value)]).unwrap();

        let expr = Expr::unary(UnaryExpressionOp::TO_JSON, col!("s"));
        let result = evaluate_expression(&expr, &batch, Some(&DataType::STRING)).unwrap();
        let result = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(result.value(0), r#"{"b":"abcd","l":[1,2],"n":{"z":7}}"#);
    }

    /// An empty string is not valid JSON, so it does not parse to an empty struct.
    ///
    /// Nulling the whole batch for one unparseable row is a limitation rather than a guarantee: the
    /// `arrow-json` error names no row, so the fallback can only blanket the array it was given,
    /// discarding stats from rows that parsed fine.
    #[rstest]
    #[case::empty_string(vec![Some("")], 1)]
    #[case::malformed(vec![Some("{not json")], 1)]
    #[case::one_bad_input_nulls_whole_batch(vec![Some(""), Some(r#"{"a":1}"#)], 2)]
    fn test_parse_json_permissively_nulls_unparseable_batches(
        #[case] input: Vec<Option<&str>>,
        #[case] expected_null_count: usize,
    ) {
        let output_schema = schema_ref! {
            nullable "a": LONG,
        };
        let schema = ArrowSchema::new(vec![ArrowField::new("s", ArrowDataType::Utf8, true)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringArray::from(input.clone()))],
        )
        .unwrap();

        let expr = Expr::parse_json(col!("s"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).expect("parses permissively");
        assert_eq!(result.len(), input.len());
        assert_eq!(result.null_count(), expected_null_count);
    }

    #[test]
    fn test_parse_json_basic() {
        let batch = create_json_batch();

        // Define the output schema for parsing
        let output_schema = schema_ref! {
            nullable "a": LONG,
            nullable "b": STRING,
        };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 2);
        assert_eq!(struct_result.len(), 3);

        // Verify 'a' column (Long values)
        let a_col = struct_result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a_col.values(), &[1, 2, 3]);

        // Verify 'b' column (String values)
        let b_col = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(b_col.value(0), "hello");
        assert_eq!(b_col.value(1), "world");
        assert_eq!(b_col.value(2), "test");
    }

    #[rstest]
    fn test_extract_variant_column_preserves_binary_representation(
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
        let variant_arrow_type = ArrowDataType::Struct(fields.clone());
        let variant = StructArray::try_new(fields, vec![metadata, value], None).unwrap();
        let schema = ArrowSchema::new(vec![ArrowField::new("v", variant_arrow_type.clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(variant)]).unwrap();

        let result =
            evaluate_expression(&col!("v"), &batch, Some(&DataType::unshredded_variant())).unwrap();

        assert_eq!(result.data_type(), &variant_arrow_type);
    }

    #[test]
    fn test_parse_json_large_string_array() {
        // See issue#1923: parse_json should handle LargeStringArray (64-bit offsets)
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "json_col",
            ArrowDataType::LargeUtf8,
            true,
        )]);
        let json_strings = LargeStringArray::from(vec![
            Some(r#"{"a": 1, "b": "hello"}"#),
            Some(r#"{"a": 2, "b": "world"}"#),
            Some(r#"{"a": 3, "b": "test"}"#),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap();

        let output_schema = schema_ref! {
            nullable "a": LONG,
            nullable "b": STRING,
        };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 2);
        assert_eq!(struct_result.len(), 3);

        let a_col = struct_result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a_col.values(), &[1, 2, 3]);

        let b_col = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(b_col.value(0), "hello");
        assert_eq!(b_col.value(1), "world");
        assert_eq!(b_col.value(2), "test");
    }

    #[test]
    fn test_parse_json_nested_struct() {
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings = StringArray::from(vec![
            Some(r#"{"outer": 10, "inner": {"x": 1, "y": 2}}"#),
            Some(r#"{"outer": 20, "inner": {"x": 3, "y": 4}}"#),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap();

        // Define nested output schema
        let output_schema = schema_ref! {
            nullable "outer": LONG,
            nullable "inner": {
                nullable "x": LONG,
                nullable "y": LONG,
            },
        };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 2);
        assert_eq!(struct_result.len(), 2);

        // Verify 'outer' column
        let outer_col = struct_result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(outer_col.values(), &[10, 20]);

        // Verify nested 'inner' struct
        let inner_struct = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let x_col = inner_struct
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let y_col = inner_struct
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(x_col.values(), &[1, 3]);
        assert_eq!(y_col.values(), &[2, 4]);
    }

    #[rstest]
    fn test_parse_json_preserves_null_inputs(
        #[values(ArrowDataType::Utf8, ArrowDataType::LargeUtf8, ArrowDataType::Utf8View)]
        input_type: ArrowDataType,
        #[values(0, 1)] offset: usize,
    ) {
        let json_strings = StringArray::from(vec![
            Some(r#"{"a":1}"#),
            None,
            Some("{}"),
            Some(r#"{"a":null}"#),
            Some(r#"{"a":3}"#),
            None,
        ]);
        let json_strings = cast(&json_strings, &input_type).unwrap().slice(offset, 5);
        let batch = RecordBatch::try_from_iter([("json_col", json_strings)]).unwrap();
        let output_schema = schema_ref! { nullable "a": LONG };
        let expr = Expr::parse_json(col!("json_col"), output_schema.clone());
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        let result = result.as_struct();
        assert_eq!(result.len(), 5);
        let values = [Some(1), None, None, None, Some(3), None];
        assert_eq!(
            result.column(0).as_ref(),
            &Int64Array::from(values[offset..offset + 5].to_vec()),
        );

        let nulls = BooleanArray::from(vec![false, true, false, false, false, true]);
        let is_null = evaluate_predicate(&Pred::is_null(expr.clone()), &batch, false).unwrap();
        assert_eq!(is_null, nulls.slice(offset, 5));

        let fallback = Expr::parse_json(lit(r#"{"a":42}"#), output_schema);
        let coalesced =
            evaluate_expression(&Expr::coalesce([expr, fallback]), &batch, None).unwrap();
        let values = [Some(1), Some(42), None, None, Some(3), Some(42)];
        assert_eq!(coalesced.null_count(), 0);
        assert_eq!(
            coalesced.as_struct().column(0).as_ref(),
            &Int64Array::from(values[offset..offset + 5].to_vec()),
        );
    }

    #[rstest]
    #[case::required_long(schema_ref! { not_null "a": LONG }, r#"{"a":1}"#,
        Arc::new(Int64Array::from(vec![1])))]
    #[case::required_date(schema_ref! { not_null "a": DATE }, r#"{"a":"1970-01-02"}"#,
        Arc::new(Date32Array::from(vec![1])))]
    fn test_parse_json_null_root_preserves_required_field(
        #[case] output_schema: SchemaRef,
        #[case] valid: &str,
        #[case] expected: ArrayRef,
    ) {
        let batch = RecordBatch::try_from_iter([(
            "json_col",
            Arc::new(StringArray::from(vec![None, Some("null"), Some(valid)])) as ArrayRef,
        )])
        .unwrap();
        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).expect("parses permissively");
        let parsed = result.as_struct();
        assert_eq!(parsed.len(), 3);
        assert!(parsed.is_null(0) && parsed.is_null(1) && parsed.is_valid(2));
        assert_eq!(parsed.column(0).slice(2, 1).as_ref(), expected.as_ref());
    }

    #[rstest]
    #[case::required_long(schema_ref! { not_null "a": LONG }, r#"{"a":1}"#)]
    #[case::required_date(schema_ref! { not_null "a": DATE }, r#"{"a":"1970-01-02"}"#)]
    fn test_parse_json_invalid_required_field_nulls_batch(
        #[case] output_schema: SchemaRef,
        #[case] valid: &str,
        #[values("{}", r#"{"a":null}"#, r#"{"a":"invalid"}"#)] invalid: &str,
    ) {
        let batch = RecordBatch::try_from_iter([(
            "json_col",
            Arc::new(StringArray::from(vec![invalid, valid])) as ArrayRef,
        )])
        .unwrap();
        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).expect("parses permissively");
        assert_eq!(result.len(), 2);
        assert_eq!(result.null_count(), 2);
    }

    #[rstest]
    #[case::empty(vec![])]
    #[case::all_null(vec![None, None])]
    #[case::mixed(vec![Some("{}"), None, Some("{}")])]
    fn test_parse_json_empty_schema_preserves_nulls_and_rows(#[case] input: Vec<Option<&str>>) {
        let nulls: Vec<_> = input.iter().map(Option::is_none).collect();
        let batch = RecordBatch::try_from_iter([(
            "json_col",
            Arc::new(StringArray::from(input)) as ArrayRef,
        )])
        .unwrap();
        let expr = Expr::parse_json(col!("json_col"), Arc::new(StructType::new_unchecked([])));
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        assert_eq!(result.len(), nulls.len());
        assert_eq!(result.as_struct().num_columns(), 0);
        assert_eq!(
            evaluate_predicate(&Pred::is_null(expr), &batch, false).unwrap(),
            BooleanArray::from(nulls),
        );
    }

    #[test]
    fn test_parse_json_empty_batch() {
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings: StringArray = StringArray::from(Vec::<Option<&str>>::new());
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap();

        let output_schema = schema_ref! { nullable "a": LONG };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.len(), 0);
    }

    #[test]
    fn test_parse_json_missing_field() {
        // JSON objects are missing field "b" that the schema expects
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings = StringArray::from(vec![
            Some(r#"{"a": 1}"#),            // missing "b"
            Some(r#"{"a": 2, "b": "hi"}"#), // has both
            Some(r#"{"a": 3}"#),            // missing "b"
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap();

        let output_schema = schema_ref! {
            nullable "a": LONG,
            nullable "b": STRING,
        };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.len(), 3);

        // 'a' column should have all values
        let a_col = struct_result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a_col.values(), &[1, 2, 3]);

        // 'b' column should have NULLs where missing
        let b_col = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(b_col.is_null(0)); // missing in JSON
        assert_eq!(b_col.value(1), "hi");
        assert!(b_col.is_null(2)); // missing in JSON
    }

    #[test]
    fn test_parse_json_extra_field_ignored() {
        // JSON has extra field "c" not in schema - should be ignored
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings = StringArray::from(vec![
            Some(r#"{"a": 1, "b": "x", "c": "extra"}"#),
            Some(r#"{"a": 2, "b": "y", "ignored": 999}"#),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_strings)]).unwrap();

        // Schema only asks for "a" and "b"
        let output_schema = schema_ref! {
            nullable "a": LONG,
            nullable "b": STRING,
        };

        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(struct_result.num_columns(), 2); // Only 2 columns, not 3
        assert_eq!(struct_result.len(), 2);

        let a_col = struct_result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a_col.values(), &[1, 2]);

        let b_col = struct_result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(b_col.value(0), "x");
        assert_eq!(b_col.value(1), "y");
    }

    #[test]
    fn test_parse_json_strict_leaf_errors_fall_back_to_all_null_struct() {
        // ParseJson is used for stats parsing. Type-parse failures on strict leaves still hit
        // the coarse swallow inside the ParseJson arm, which returns an all-null struct so
        // data skipping degrades to "include the file" rather than failing the query.
        // Per-cell NULLs on failure-prone leaves (Timestamp/Date/Decimal) are tested in
        // `engine::arrow_utils::tests::test_parse_json_safe_cast_*` and do NOT go through
        // this fallback.
        let schema = ArrowSchema::new(vec![ArrowField::new("json_col", ArrowDataType::Utf8, true)]);
        let json_strings: Vec<Option<&str>> = vec![Some(r#"{"a": "not_a_number"}"#)];
        let len = json_strings.len();
        let json_arr = StringArray::from(json_strings);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(json_arr)]).unwrap();

        let output_schema = schema_ref! { nullable "a": LONG };
        let expr = Expr::parse_json(col!("json_col"), output_schema);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        assert_eq!(result.len(), len);
        assert_eq!(result.null_count(), len);
    }

    /// Builds a batch with a map column `m` and a key column `k`:
    ///
    /// | row | `m`              | `k`    |
    /// |-----|------------------|--------|
    /// | 0   | `{a: 1, b: 2}`   | `a`    |
    /// | 1   | `{}`             | NULL   |
    /// | 2   | NULL             | `a`    |
    /// | 3   | `{c: NULL}`      | `c`    |
    fn create_accessor_map_batch() -> RecordBatch {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("a");
        builder.values().append_value("1");
        builder.keys().append_value("b");
        builder.values().append_value("2");
        builder.append(true).unwrap();
        builder.append(true).unwrap();
        builder.append(false).unwrap();
        builder.keys().append_value("c");
        builder.values().append_null();
        builder.append(true).unwrap();
        let map_array = builder.finish();

        let keys = StringArray::from(vec![Some("a"), None, Some("a"), Some("c")]);
        let schema = ArrowSchema::new(vec![
            ArrowField::new("m", map_array.data_type().clone(), true),
            ArrowField::new("k", ArrowDataType::Utf8, true),
        ]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array), Arc::new(keys)]).unwrap()
    }

    fn create_map_batch(
        keys: ArrayRef,
        offsets: Vec<i32>,
        valid: Option<Vec<bool>>,
    ) -> RecordBatch {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![None::<i32>; keys.len()]));
        let key_field = ArrowField::new("key", keys.data_type().clone(), false);
        let value_field = ArrowField::new("value", ArrowDataType::Int32, true);
        let entries = StructArray::from(vec![
            (Arc::new(key_field), keys),
            (Arc::new(value_field), values),
        ]);
        let entries_field = Arc::new(ArrowField::new(
            "key_value",
            entries.data_type().clone(),
            false,
        ));
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        let nulls = valid.map(NullBuffer::from);
        let map = MapArray::new(entries_field, offsets, entries, nulls, false);
        let schema = ArrowSchema::new(vec![ArrowField::new("m", map.data_type().clone(), true)]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map)]).unwrap()
    }

    fn create_cast_key_map_batch(
        source_type: ArrowDataType,
        key_type: ArrowDataType,
    ) -> RecordBatch {
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let keys = cast(&cast(&keys, &source_type).unwrap(), &key_type).unwrap();
        create_map_batch(keys, vec![0, 2, 2], None)
    }

    fn assert_invalid_expression<T: std::fmt::Debug>(result: &KernelResult<T>) {
        let is_invalid_expression =
            matches!(result, Err(KernelError::InvalidExpressionEvaluation(_)));
        assert!(is_invalid_expression, "{result:?}");
    }

    fn create_nested_key_map_batch() -> RecordBatch {
        let field = Arc::new(ArrowField::new("x", ArrowDataType::Int32, false));
        let keys = StructArray::from(vec![(
            field,
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )]);
        create_map_batch(Arc::new(keys), vec![0, 1], None)
    }

    #[rstest]
    #[case::full_batch(create_accessor_map_batch(), vec![Some(2), Some(0), None, Some(1)])]
    #[case::sliced_batch(create_accessor_map_batch().slice(1, 3), vec![Some(0), None, Some(1)])]
    #[case::empty_batch(create_accessor_map_batch().slice(0, 0), vec![])]
    #[case::null_map_owning_entries(
        create_map_batch(Arc::new(StringArray::from(vec!["a", "b"])), vec![0, 1, 2], Some(vec![true, false])),
        vec![Some(1), None],
    )]
    fn test_map_len(#[case] batch: RecordBatch, #[case] expected: Vec<Option<i32>>) {
        let expr = Expr::map_len(col!("m"));
        let result = evaluate_expression(&expr, &batch, Some(&DataType::INTEGER)).unwrap();
        let expected = Int32Array::from(expected);
        assert_eq!(result.as_primitive::<Int32Type>(), &expected);
    }

    #[rstest]
    #[case::non_integer_output(col!("m"), Some(DataType::LONG))]
    #[case::non_map_input(col!("k"), None)]
    fn test_map_len_rejects_invalid_inputs(
        #[case] input: Expr,
        #[case] result_type: Option<DataType>,
    ) {
        let batch = create_accessor_map_batch();
        let expr = Expr::map_len(input);
        let result = evaluate_expression(&expr, &batch, result_type.as_ref());
        assert_invalid_expression(&result);
    }

    #[rstest]
    #[case::present_key(lit("b"), vec![Some(true), Some(false), None, Some(false)])]
    #[case::missing_key(lit("z"), vec![Some(false), Some(false), None, Some(false)])]
    #[case::null_valued_entry(lit("c"), vec![Some(false), Some(false), None, Some(true)])]
    #[case::null_key(null_lit(DataType::STRING), vec![None, None, None, None])]
    #[case::column_key(col!("k"), vec![Some(true), None, None, Some(true)])]
    fn test_map_has_key(
        #[case] key: Expr,
        #[case] expected: Vec<Option<bool>>,
        #[values(false, true)] inverted: bool,
    ) {
        let batch = create_accessor_map_batch();
        let pred = Pred::map_has_key(col!("m"), key);
        let result = evaluate_predicate(&pred, &batch, inverted).unwrap();
        let expected: BooleanArray = expected
            .into_iter()
            .map(|v| v.map(|b| b != inverted))
            .collect();
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case::sliced_batch(create_accessor_map_batch().slice(1, 3), col!("k"), vec![None, None, Some(true)])]
    #[case::sliced_batch_after_entries(
        create_map_batch(Arc::new(StringArray::from(vec!["a", "b", "c"])), vec![0, 1, 2, 3], None).slice(1, 2),
        lit("c"),
        vec![Some(false), Some(true)],
    )]
    #[case::empty_batch(create_accessor_map_batch().slice(0, 0), lit("a"), vec![])]
    #[case::null_map_owning_entries(
        create_map_batch(Arc::new(StringArray::from(vec!["a", "b"])), vec![0, 1, 2], Some(vec![true, false])),
        lit("b"),
        vec![Some(false), None],
    )]
    #[case::integer_keys(
        create_map_batch(Arc::new(Int32Array::from(vec![1, 2])), vec![0, 2, 2], None),
        lit(2_i32),
        vec![Some(true), Some(false)],
    )]
    #[case::utf8_view_keys(
        create_cast_key_map_batch(ArrowDataType::Utf8, ArrowDataType::Utf8View),
        lit("b"),
        vec![Some(true), Some(false)],
    )]
    #[case::utf8_view_keys_null_key(
        create_cast_key_map_batch(ArrowDataType::Utf8, ArrowDataType::Utf8View),
        null_lit(DataType::STRING),
        vec![None, None],
    )]
    #[case::large_utf8_keys(
        create_cast_key_map_batch(ArrowDataType::Utf8, ArrowDataType::LargeUtf8),
        lit("b"),
        vec![Some(true), Some(false)],
    )]
    #[case::large_utf8_keys_null_key(
        create_cast_key_map_batch(ArrowDataType::Utf8, ArrowDataType::LargeUtf8),
        null_lit(DataType::STRING),
        vec![None, None],
    )]
    #[case::binary_view_keys(
        create_cast_key_map_batch(ArrowDataType::Binary, ArrowDataType::BinaryView),
        lit(Scalar::Binary(b"b".to_vec())),
        vec![Some(true), Some(false)],
    )]
    #[case::large_binary_keys(
        create_cast_key_map_batch(ArrowDataType::Binary, ArrowDataType::LargeBinary),
        lit(Scalar::Binary(b"b".to_vec())),
        vec![Some(true), Some(false)],
    )]
    fn test_map_has_key_layouts(
        #[case] batch: RecordBatch,
        #[case] key: Expr,
        #[case] expected: Vec<Option<bool>>,
    ) {
        let pred = Pred::map_has_key(col!("m"), key);
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        let expected = BooleanArray::from(expected);
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case::non_map_input(create_accessor_map_batch(), col!("k"), lit("a"))]
    #[case::integer_key_for_string_keys(create_accessor_map_batch(), col!("m"), lit(1_i32))]
    #[case::microsecond_key_for_millisecond_keys(
        create_map_batch(Arc::new(TimestampMillisecondArray::from(vec![1])), vec![0, 1], None),
        col!("m"),
        lit(Scalar::TimestampNtz(1_500)),
    )]
    #[case::nested_map_keys(create_nested_key_map_batch(), col!("m"), lit(1_i32))]
    fn test_map_has_key_rejects_invalid_inputs(
        #[case] batch: RecordBatch,
        #[case] map: Expr,
        #[case] key: Expr,
        #[values(false, true)] inverted: bool,
    ) {
        let pred = Pred::map_has_key(map, key);
        let result = evaluate_predicate(&pred, &batch, inverted);
        assert_invalid_expression(&result);
    }

    #[test]
    fn test_map_has_key_rejects_key_length_mismatch() {
        let batch = create_accessor_map_batch();
        let key: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let result = map_has_key(batch.column(0), &key);
        assert_invalid_expression(&result);
    }

    // ==================== MapToStruct Tests ====================

    /// Helper: creates a RecordBatch with a `pv` column of type Map<String, String>.
    fn create_partition_map_batch() -> RecordBatch {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());

        // Row 0: {"date": "2024-01-15", "region": "us", "id": "42"}
        builder.keys().append_value("date");
        builder.values().append_value("2024-01-15");
        builder.keys().append_value("region");
        builder.values().append_value("us");
        builder.keys().append_value("id");
        builder.values().append_value("42");
        builder.append(true).unwrap();

        // Row 1: {"date": "", "region": "eu", "id": "-7"}
        builder.keys().append_value("date");
        builder.values().append_value("");
        builder.keys().append_value("region");
        builder.values().append_value("eu");
        builder.keys().append_value("id");
        builder.values().append_value("-7");
        builder.append(true).unwrap();

        // Row 2: null map
        builder.append(false).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap()
    }

    #[test]
    fn test_map_to_struct_basic() {
        use crate::arrow::array::Date32Array;

        let batch = create_partition_map_batch();
        let output_schema = schema! {
            nullable "region": STRING,
            nullable "id": INTEGER,
            nullable "date": DATE,
        };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        let regions = structs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ids = structs
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let dates = structs
            .column(2)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();

        // Row 0: all values present and parseable
        assert_eq!(regions.value(0), "us");
        assert_eq!(ids.value(0), 42);
        assert_eq!(dates.value(0), 19737); // 2024-01-15

        // Row 1: date is empty string → null, region and id are valid
        assert_eq!(regions.value(1), "eu");
        assert_eq!(ids.value(1), -7);
        assert!(dates.is_null(1));

        // Row 2: null map → all null
        assert!(regions.is_null(2));
        assert!(ids.is_null(2));
        assert!(dates.is_null(2));
    }

    #[test]
    fn test_map_to_struct_missing_key() {
        let batch = create_partition_map_batch();
        let output_schema = schema! { nullable "nonexistent": STRING };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();
        let col = structs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(col.is_null(0));
        assert!(col.is_null(1));
        assert!(col.is_null(2));
    }

    #[test]
    fn test_map_to_struct_ignores_undeclared_key() {
        // A partition map can carry a key for a column the current schema no longer declares
        // (a dropped or repartitioned column). MapToStruct projects only the declared output
        // fields and ignores undeclared keys rather than erroring on them.
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("region");
        builder.values().append_value("us");
        builder.keys().append_value("created_at"); // dropped partition column, not in schema
        builder.values().append_value("2024-01-15");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! { nullable "region": STRING };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        // Only the declared `region` field is emitted; the undeclared `created_at` key is ignored.
        assert_eq!(structs.num_columns(), 1);
        let regions = structs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(regions.value(0), "us");
    }

    #[test]
    fn test_map_to_struct_parse_error() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("count");
        builder.values().append_value("not_a_number");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! { nullable "count": INTEGER };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type));
        assert!(result.is_err());
    }

    #[test]
    fn test_map_to_struct_timestamp_offset_normalized_to_utc() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("ts");
        builder.values().append_value("2024-06-15T14:30:00+05:00");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! { nullable "ts": TIMESTAMP };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();
        let ts = structs
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1718443800000000); // 2024-06-15T09:30:00Z
    }

    fn evaluate_map_to_struct_field(
        raw: &str,
        target: DataType,
        timestamp_timezone: Option<&str>,
    ) -> KernelResult<ArrayRef> {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("ts");
        builder.values().append_value(raw);
        builder.append(true).unwrap();
        let map = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new("pv", map.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map)]).unwrap();
        let output_schema = StructType::new_unchecked(vec![StructField::nullable("ts", target)]);
        let result_type = DataType::from(output_schema);
        let options = timestamp_timezone.map_or_else(MapToStructOptions::default, |timezone| {
            MapToStructOptions::default().with_timestamp_timezone(timezone)
        });
        let expr = Expr::map_to_struct(col!("pv"), options);
        let result = evaluate_expression(&expr, &batch, Some(&result_type))?;
        let result = result.as_any().downcast_ref::<StructArray>().unwrap();
        Ok(result.column(0).clone())
    }

    fn evaluate_map_timestamp_timezone(
        raw: &str,
        target: DataType,
        timestamp_timezone: Option<&str>,
    ) -> KernelResult<Option<i64>> {
        let field = evaluate_map_to_struct_field(raw, target, timestamp_timezone)?;
        let timestamps = field
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        Ok(timestamps.is_valid(0).then(|| timestamps.value(0)))
    }

    #[rstest]
    #[case::default_compatibility(
        None,
        "2024-01-15 12:30:45.123456",
        "2024-01-15T12:30:45.123456Z"
    )]
    #[case::iana_winter(
        Some("America/Los_Angeles"),
        "2024-01-15 12:30:45.123456",
        "2024-01-15T20:30:45.123456Z"
    )]
    #[case::iana_summer(
        Some("America/Los_Angeles"),
        "2024-06-15 08:00:00.500500",
        "2024-06-15T15:00:00.500500Z"
    )]
    #[case::fixed_minute_offset(
        Some("+05:30"),
        "2024-01-15 12:30:45.123456",
        "2024-01-15T07:00:45.123456Z"
    )]
    #[case::positive_fixed_offset_limit(
        Some("+18:00"),
        "2024-01-15 12:30:45.123456",
        "2024-01-14T18:30:45.123456Z"
    )]
    #[case::negative_fixed_offset_limit(
        Some("-18:00"),
        "2024-01-15 12:30:45.123456",
        "2024-01-16T06:30:45.123456Z"
    )]
    #[case::explicit_input_offset(
        Some("America/Los_Angeles"),
        "2024-01-15 12:30:45+02:00",
        "2024-01-15T10:30:45Z"
    )]
    #[case::explicit_input_offset_over_fixed_reader(
        Some("+05:30"),
        "2024-01-15 12:30:45+02:00",
        "2024-01-15T10:30:45Z"
    )]
    #[case::normalized_utc(
        Some("America/Los_Angeles"),
        "2024-01-15T12:30:45.123456Z",
        "2024-01-15T12:30:45.123456Z"
    )]
    #[case::embedded_iana_timezone(
        Some("Europe/Berlin"),
        "2024-01-15 12:30:45 America/New_York",
        "2024-01-15T17:30:45Z"
    )]
    #[case::embedded_iana_timezone_with_default_options(
        None,
        "2024-01-15 12:30:45 America/New_York",
        "2024-01-15T17:30:45Z"
    )]
    #[case::dst_overlap(
        Some("America/Los_Angeles"),
        "2024-11-03 01:30:00",
        "2024-11-03T08:30:00Z"
    )]
    #[case::dst_gap(
        Some("America/Los_Angeles"),
        "2024-03-10 02:30:00",
        "2024-03-10T10:30:00Z"
    )]
    #[case::thirty_minute_dst_gap(
        Some("Australia/Lord_Howe"),
        "2024-10-06 02:15:00",
        "2024-10-05T15:45:00Z"
    )]
    #[case::skipped_day(Some("Pacific/Apia"), "2011-12-30 12:00:00", "2011-12-30T22:00:00Z")]
    #[case::hst_historical(Some("HST"), "1940-01-01 00:00:00", "1940-01-01T10:00:00Z")]
    #[case::mst_historical(Some("MST"), "1943-07-01 00:00:00", "1943-07-01T07:00:00Z")]
    #[case::est_historical(Some("EST"), "1900-01-01 00:00:00", "1900-01-01T05:00:00Z")]
    #[case::honolulu_historical(
        Some("Pacific/Honolulu"),
        "1940-01-01 00:00:00",
        "1940-01-01T10:30:00Z"
    )]
    #[case::phoenix_historical(
        Some("America/Phoenix"),
        "1943-07-01 00:00:00",
        "1943-07-01T06:00:00Z"
    )]
    #[case::panama_historical(
        Some("America/Panama"),
        "1900-01-01 00:00:00",
        "1900-01-01T05:19:36Z"
    )]
    #[case::hst_modern(Some("HST"), "2024-07-01 00:00:00", "2024-07-01T10:00:00Z")]
    #[case::hst_embedded_offset(Some("HST"), "1940-01-01 00:00:00+02:00", "1939-12-31T22:00:00Z")]
    #[case::hst_embedded_name(
        Some("HST"),
        "1940-01-01 00:00:00 Pacific/Honolulu",
        "1940-01-01T10:30:00Z"
    )]
    // The remap applies only to the configured reader ID; an embedded short ID uses chrono-tz.
    #[case::hst_embedded_short_id(None, "1940-01-01 00:00:00 HST", "1940-01-01T10:30:00Z")]
    #[case::est5edt_keeps_dst(Some("EST5EDT"), "2024-07-01 00:00:00", "2024-07-01T04:00:00Z")]
    #[case::mst7mdt_keeps_dst(Some("MST7MDT"), "2024-07-01 00:00:00", "2024-07-01T06:00:00Z")]
    #[case::mst_modern(Some("MST"), "2024-07-01 00:00:00", "2024-07-01T07:00:00Z")]
    #[case::mst_embedded_offset(Some("MST"), "1940-01-01 00:00:00+02:00", "1939-12-31T22:00:00Z")]
    #[case::mst_embedded_name(
        Some("MST"),
        "1940-01-01 00:00:00 Pacific/Honolulu",
        "1940-01-01T10:30:00Z"
    )]
    #[case::est_modern(Some("EST"), "2024-07-01 00:00:00", "2024-07-01T05:00:00Z")]
    #[case::est_embedded_offset(Some("EST"), "1940-01-01 00:00:00+02:00", "1939-12-31T22:00:00Z")]
    #[case::est_embedded_name(
        Some("EST"),
        "1940-01-01 00:00:00 Pacific/Honolulu",
        "1940-01-01T10:30:00Z"
    )]
    fn test_map_to_struct_timestamp_timezone(
        #[case] timestamp_timezone: Option<&str>,
        #[case] raw: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(
            evaluate_map_timestamp_timezone(raw, DataType::TIMESTAMP, timestamp_timezone).unwrap(),
            Some(expected_timestamp_micros(expected))
        );
    }

    #[rstest]
    fn test_map_to_struct_timestamp_timezone_does_not_affect_timestamp_ntz(
        #[values("America/Los_Angeles", "EST", "MST", "HST")] timezone: &str,
    ) {
        let raw = "2024-01-15 12:30:45.123456";
        assert_eq!(
            evaluate_map_timestamp_timezone(raw, DataType::TIMESTAMP_NTZ, Some(timezone)).unwrap(),
            Some(expected_timestamp_micros("2024-01-15T12:30:45.123456Z"))
        );
    }

    #[rstest]
    #[case::default(None)]
    #[case::configured(Some("America/Los_Angeles"))]
    fn test_map_to_struct_timestamp_timezone_does_not_affect_date(
        #[case] timestamp_timezone: Option<&str>,
    ) {
        let field =
            evaluate_map_to_struct_field("2024-01-15", DataType::DATE, timestamp_timezone).unwrap();
        let dates = field.as_any().downcast_ref::<Date32Array>().unwrap();
        assert_eq!(dates.value(0), 19_737);
    }

    #[test]
    fn test_map_to_struct_timestamp_timezone_reports_invalid_inputs() {
        for timezone in [
            "Not/AZone",
            "+05",
            "+0530",
            "+05:60",
            "+18:00:01",
            "+19:00",
            "+05:00:60",
            "+05:00:00:00",
        ] {
            let error = evaluate_map_timestamp_timezone(
                "2024-01-15 12:30:45",
                DataType::TIMESTAMP,
                Some(timezone),
            )
            .unwrap_err();
            assert!(error.to_string().contains(timezone));
        }

        assert!(matches!(
            evaluate_map_timestamp_timezone(
                "not a timestamp",
                DataType::TIMESTAMP,
                Some("America/Los_Angeles")
            ),
            Err(KernelError::ParseError(..))
        ));
        assert!(matches!(
            evaluate_map_timestamp_timezone(
                "2024-01-15 12:30:45+02:00 America/New_York",
                DataType::TIMESTAMP,
                None,
            ),
            Err(KernelError::ParseError(..))
        ));
    }

    #[test]
    fn test_map_to_struct_duplicate_keys() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("x");
        builder.values().append_value("first");
        builder.keys().append_value("x");
        builder.values().append_value("last");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! { nullable "x": STRING };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();
        let col = structs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // The current implementation selects the rightmost entry. The public contract leaves
        // duplicate-key behavior undefined because partitionValues maps must not contain them.
        assert_eq!(col.value(0), "last");
    }

    #[rstest]
    #[case::mixed_nulls(
        vec![
            Some(vec![("region", "us"), ("id", "42")]),
            None,
            Some(vec![("region", "eu"), ("id", "7")]),
        ],
        vec![true, false, true],
    )]
    #[case::all_nulls(vec![None, None], vec![false, false])]
    fn test_map_to_struct_null_propagation_with_non_nullable_fields(
        #[case] rows: Vec<Option<Vec<(&str, &str)>>>,
        #[case] expected_validity: Vec<bool>,
    ) {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for row in &rows {
            match row {
                Some(entries) => {
                    for (k, v) in entries {
                        builder.keys().append_value(k);
                        builder.values().append_value(v);
                    }
                    builder.append(true).unwrap();
                }
                None => {
                    builder.append(false).unwrap();
                }
            }
        }
        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! {
            not_null "region": STRING,
            not_null "id": INTEGER,
        };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        assert_eq!(structs.len(), expected_validity.len());
        for (i, &valid) in expected_validity.iter().enumerate() {
            assert_eq!(structs.is_valid(i), valid, "row {i} validity mismatch");
        }
    }

    #[test]
    fn test_coalesce_map_to_struct_with_null_map_non_nullable_fields() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("date");
        builder.values().append_value("2024-01-15");
        builder.append(true).unwrap();
        builder.append(false).unwrap();

        let map_array = builder.finish();
        let map_type = map_array.data_type().clone();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new(
                "pv_parsed",
                ArrowDataType::Struct(
                    vec![ArrowField::new("date", ArrowDataType::Date32, false)].into(),
                ),
                true,
            ),
            ArrowField::new("pv", map_type, true),
        ]));

        let pv_parsed = new_null_array(schema.field(0).data_type(), 2);
        let batch = RecordBatch::try_new(schema, vec![pv_parsed, Arc::new(map_array)]).unwrap();

        let output_schema = schema! { not_null "date": DATE };
        let result_type = DataType::from(output_schema);
        let expr = Expr::coalesce([
            col!("pv_parsed"),
            Expr::map_to_struct(col!("pv"), MapToStructOptions::default()),
        ]);
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        // Row 0: pv_parsed null, MAP_TO_STRUCT succeeds
        assert!(structs.is_valid(0));
        // Row 1: pv_parsed null, map null → null struct
        assert!(structs.is_null(1));
    }

    #[test]
    fn test_map_to_struct_non_map_input() {
        let schema = ArrowSchema::new(vec![ArrowField::new("s", ArrowDataType::Utf8, true)]);
        let strings = StringArray::from(vec![Some("hello")]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(strings)]).unwrap();

        let output_schema = schema! { nullable "x": STRING };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("s"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type));
        assert_invalid_expression(&result);
    }

    /// An empty-string map value casts via `empty_string_partition_cast`: `""` for string, empty
    /// bytes for binary, and null for every other type.
    #[test]
    fn test_map_to_struct_empty_string_cast_semantics() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("region");
        builder.values().append_value("");
        builder.keys().append_value("blob");
        builder.values().append_value("");
        builder.keys().append_value("count");
        builder.values().append_value("");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! {
            nullable "region": STRING,
            nullable "blob": BINARY,
            nullable "count": INTEGER,
        };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        let regions = structs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(!regions.is_null(0));
        assert_eq!(regions.value(0), "");

        let blobs = structs
            .column(1)
            .as_any()
            .downcast_ref::<crate::arrow::array::BinaryArray>()
            .unwrap();
        assert!(!blobs.is_null(0));
        assert_eq!(blobs.value(0), b"");

        let counts = structs
            .column(2)
            .as_any()
            .downcast_ref::<crate::arrow::array::Int32Array>()
            .unwrap();
        assert!(counts.is_null(0));
    }

    #[test]
    fn test_map_to_struct_date_and_fractional_timestamp() {
        use crate::arrow::array::{Date32Array, TimestampMicrosecondArray};

        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("d");
        builder.values().append_value("2024-01-15");
        builder.keys().append_value("ts");
        builder.values().append_value("2024-01-15 12:34:56.789123");
        builder.append(true).unwrap();

        let map_array = builder.finish();
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "pv",
            map_array.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(map_array)]).unwrap();

        let output_schema = schema! {
            nullable "d": DATE,
            nullable "ts": TIMESTAMP_NTZ,
        };
        let result_type = DataType::from(output_schema);
        let expr = Expr::map_to_struct(col!("pv"), MapToStructOptions::default());
        let result = evaluate_expression(&expr, &batch, Some(&result_type)).unwrap();
        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();

        let dates = structs
            .column(0)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(dates.value(0), 19737); // 2024-01-15

        // The arrow timestamp parser must land on the same microsecond instant that
        // `parse_scalar` (chrono) would produce for the same value.
        let expected = PrimitiveType::TimestampNtz
            .parse_scalar("2024-01-15 12:34:56.789123")
            .unwrap();
        let Scalar::TimestampNtz(expected_micros) = expected else {
            panic!("expected a timestamp scalar, got {expected:?}");
        };
        let timestamps = structs
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(timestamps.value(0), expected_micros);
    }

    /// Helper to build a batch with Int32 column `a` and a Boolean column `is_valid`.
    fn create_batch_with_bool_col(
        a_vals: Vec<Option<i32>>,
        is_valid_vals: Vec<Option<bool>>,
    ) -> RecordBatch {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, true),
            ArrowField::new("is_valid", ArrowDataType::Boolean, true),
        ]);
        let a_array: ArrayRef = Arc::new(Int32Array::from(a_vals));
        let is_valid_array: ArrayRef = Arc::new(BooleanArray::from(is_valid_vals));
        RecordBatch::try_new(Arc::new(schema), vec![a_array, is_valid_array]).unwrap()
    }

    #[rstest]
    // A guard without NULLs lets the struct reuse the guard's values bitmap.
    #[case::fast_path(
        expr!(guarded_struct(col("is_valid"), col("a"))),
        vec![Some(1), Some(2), Some(3)],
        vec![Some(true), Some(false), Some(true)],
        vec![true, false, true],
        vec![Some(1), Some(2), Some(3)],
    )]
    // A guard with NULLs combines values and validity so NULL guards yield NULL structs.
    #[case::slow_path(
        expr!(guarded_struct(col("is_valid"), col("a"))),
        vec![Some(1), Some(2), Some(3), Some(4)],
        vec![Some(true), Some(false), None, Some(true)],
        vec![true, false, false, true],
        vec![Some(1), Some(2), Some(3), Some(4)],
    )]
    #[case::unguarded_null_fields(
        expr!(make_struct(col("a"))),
        vec![None, None, None],
        vec![Some(true), Some(false), None],
        vec![true, true, true],
        vec![None, None, None],
    )]
    #[case::predicate_guard(
        expr!(guarded_struct(col("is_valid") == true, col("a"))),
        vec![Some(1), Some(2), Some(3)],
        vec![Some(true), Some(false), None],
        vec![true, false, false],
        vec![Some(1), Some(2), Some(3)],
    )]
    #[case::coalesce_guard(
        expr!(guarded_struct(coalesce(col("is_valid"), false), col("a"))),
        vec![Some(1), Some(2), Some(3)],
        vec![Some(true), Some(false), None],
        vec![true, false, false],
        vec![Some(1), Some(2), Some(3)],
    )]
    #[case::coalesce_structs(
        expr!(coalesce(guarded_struct(col("is_valid"), col("a")), make_struct(99))),
        vec![Some(1), Some(2), Some(3), None],
        vec![Some(true), Some(false), None, Some(true)],
        vec![true, true, true, true],
        vec![Some(1), Some(99), Some(99), None],
    )]
    fn struct_macro_preserves_row_validity_and_values(
        #[case] expr: Expr,
        #[case] a_vals: Vec<Option<i32>>,
        #[case] pred_vals: Vec<Option<bool>>,
        #[case] expected_valid: Vec<bool>,
        #[case] expected_values: Vec<Option<i32>>,
    ) {
        let batch = create_batch_with_bool_col(a_vals, pred_vals);
        let schema = DataType::from(schema! { nullable "a": INTEGER });
        let result = evaluate_expression(&expr, &batch, Some(&schema)).unwrap();
        let expected = StructArray::new(
            vec![Arc::new(ArrowField::new("a", ArrowDataType::Int32, true))].into(),
            vec![Arc::new(Int32Array::from(expected_values))],
            Some(NullBuffer::from(expected_valid)),
        );
        assert_eq!(result.as_ref(), &expected);
    }

    #[rstest]
    #[case::unguarded(expr!(make_struct()), vec![true, true, true])]
    #[case::guarded(expr!(guarded_struct(col("is_valid"))), vec![true, false, false])]
    #[case::coalesced(
        expr!(coalesce(guarded_struct(col("is_valid")), make_struct())),
        vec![true, true, true],
    )]
    fn empty_struct_macro_preserves_row_count_and_validity(
        #[case] expr: Expr,
        #[case] expected_valid: Vec<bool>,
        #[values(0, 3)] num_rows: usize,
    ) {
        let batch = create_batch_with_bool_col(
            vec![Some(1), Some(2), Some(3)],
            vec![Some(true), Some(false), None],
        )
        .slice(0, num_rows);
        let schema = DataType::from(schema! {});
        let result = evaluate_expression(&expr, &batch, Some(&schema)).unwrap();
        let expected = StructArray::new_empty_fields(
            num_rows,
            Some(NullBuffer::from(expected_valid).slice(0, num_rows)),
        );
        assert_eq!(result.as_ref(), &expected);
    }

    #[rstest]
    #[case::guarded_outer(
        expr!(guarded_struct(col("a") > 0, make_struct(col("a")))),
        vec![true, false, true, false],
        vec![true, true, true, true],
    )]
    #[case::guarded_inner(
        expr!(make_struct(guarded_struct(col("is_valid"), col("a")))),
        vec![true, true, true, true],
        vec![false, true, true, false],
    )]
    #[case::both_guarded(
        expr!(guarded_struct(col("a") > 0, guarded_struct(col("is_valid"), col("a")))),
        vec![true, false, true, false],
        vec![false, true, true, false],
    )]
    fn nested_struct_macro_preserves_independent_guards(
        #[case] expr: Expr,
        #[case] outer_valid: Vec<bool>,
        #[case] inner_valid: Vec<bool>,
    ) {
        let values = vec![Some(1), Some(-1), Some(2), None];
        let batch = create_batch_with_bool_col(
            values.clone(),
            vec![Some(false), Some(true), Some(true), None],
        );
        let schema = DataType::from(schema! {
            nullable "nested": { nullable "a": INTEGER },
        });
        let result = evaluate_expression(&expr, &batch, Some(&schema)).unwrap();
        let inner = StructArray::new(
            vec![Arc::new(ArrowField::new("a", ArrowDataType::Int32, true))].into(),
            vec![Arc::new(Int32Array::from(values))],
            Some(NullBuffer::from(inner_valid)),
        );
        let expected = StructArray::new(
            vec![Arc::new(ArrowField::new(
                "nested",
                inner.data_type().clone(),
                true,
            ))]
            .into(),
            vec![Arc::new(inner)],
            Some(NullBuffer::from(outer_valid)),
        );
        assert_eq!(result.as_ref(), &expected);
    }

    #[test]
    fn test_struct_with_nullability_predicate_multiple_fields() {
        // Multiple expressions: [column_expr_ref!("a"), column_expr_ref!("b")] with predicate.
        let arrow_schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, true),
            ArrowField::new("b", ArrowDataType::Int32, true),
            ArrowField::new("is_valid", ArrowDataType::Boolean, true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(arrow_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])) as ArrayRef,
                Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(30)])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(true),
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        let schema = DataType::from(schema! {
            nullable "a": INTEGER,
            nullable "b": INTEGER,
        });
        let expr = Expr::struct_with_nullability_from(
            [column_expr_ref!("a"), column_expr_ref!("b")],
            column_expr_ref!("is_valid"),
        );
        let result = evaluate_expression(&expr, &batch, Some(&schema)).unwrap();
        let struct_result = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert!(struct_result.is_valid(0), "row 0 should be valid");
        assert!(struct_result.is_null(1), "row 1 should be null");
        assert!(struct_result.is_valid(2), "row 2 should be valid");
        validate_i32_column(struct_result, 0, &[1, 2, 3]);
        validate_i32_column(struct_result, 1, &[10, 20, 30]);
    }

    #[test]
    fn test_struct_nullability_non_boolean_predicate_errors() {
        // Non-boolean expression (Int32 column) as nullability predicate should error.
        let batch = create_batch_with_bool_col(
            vec![Some(1), Some(2), Some(3)],
            vec![Some(true), Some(false), Some(true)],
        );
        let schema = DataType::from(schema! { nullable "a": INTEGER });
        let expr =
            Expr::struct_with_nullability_from([column_expr_ref!("a")], column_expr_ref!("a"));
        let result = evaluate_expression(&expr, &batch, Some(&schema));
        assert_result_error_with_message(result, "Incorrect datatype");
    }

    #[test]
    fn test_struct_no_result_type_errors() {
        // struct_from with result_type = None should return an error
        let batch = create_test_batch();
        let expr = Expr::struct_from([column_expr_ref!("a")]);
        let result = evaluate_expression(&expr, &batch, None);
        assert!(result.is_err());
    }

    /// Helper to build a batch with a single struct column named "stats".
    fn make_struct_batch(arrow_fields: Vec<ArrowField>, arrays: Vec<ArrayRef>) -> RecordBatch {
        let stats_type = ArrowDataType::Struct(arrow_fields.clone().into());
        let schema = ArrowSchema::new(vec![ArrowField::new("stats", stats_type, true)]);
        let stats_array = StructArray::try_new(arrow_fields.into(), arrays, None).unwrap();
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(stats_array)]).unwrap()
    }

    #[test]
    fn column_extract_struct_rejects_mismatched_field_names() {
        let batch = make_struct_batch(
            vec![
                ArrowField::new("col-abc-001", ArrowDataType::Int64, true),
                ArrowField::new("col-abc-002", ArrowDataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
                Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
            ],
        );

        let logical_type = DataType::from(schema! {
            nullable "my_column": LONG,
            nullable "other_column": LONG,
        });

        let expr = col!("stats");
        let result = evaluate_expression(&expr, &batch, Some(&logical_type));
        assert_result_error_with_message(result, "Missing Struct fields");
    }

    #[test]
    fn column_extract_struct_rejects_mismatched_child_types() {
        let batch = make_struct_batch(
            vec![
                ArrowField::new("a", ArrowDataType::Int64, true),
                ArrowField::new("b", ArrowDataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![Some(1)])),
                Arc::new(StringArray::from(vec![Some("x")])),
            ],
        );

        let logical_type = DataType::from(schema! {
            nullable "a": LONG,
            nullable "b": LONG,
        });

        let expr = col!("stats");
        let result = evaluate_expression(&expr, &batch, Some(&logical_type));
        assert_result_error_with_message(result, "Incorrect datatype");
    }

    #[test]
    fn column_extract_struct_with_matching_names_works() {
        let batch = make_struct_batch(
            vec![
                ArrowField::new("a", ArrowDataType::Int64, true),
                ArrowField::new("b", ArrowDataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![Some(1)])),
                Arc::new(Int64Array::from(vec![Some(2)])),
            ],
        );

        let logical_type = DataType::from(schema! {
            nullable "a": LONG,
            nullable "b": LONG,
        });

        let expr = col!("stats");
        let result = evaluate_expression(&expr, &batch, Some(&logical_type));
        assert!(result.is_ok());
    }

    /// When a `struct_from` expression wraps a `Column` referencing stats_parsed, and the
    /// checkpoint parquet has physical column names (e.g. `col-abc-001`) but the output schema
    /// uses logical names (e.g. `id`), name-based validation correctly rejects the mismatch.
    #[test]
    fn struct_from_with_column_rejects_nested_name_mismatch() {
        let stats_fields: Vec<ArrowField> = vec![
            ArrowField::new("col-abc-001", ArrowDataType::Int64, true),
            ArrowField::new("col-abc-002", ArrowDataType::Int64, true),
        ];
        let stats_array = StructArray::try_new(
            stats_fields.clone().into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1)])),
                Arc::new(Int64Array::from(vec![Some(10)])),
            ],
            None,
        )
        .unwrap();

        let add_fields: Vec<ArrowField> = vec![
            ArrowField::new("path", ArrowDataType::Utf8, true),
            ArrowField::new(
                "stats_parsed",
                ArrowDataType::Struct(stats_fields.into()),
                true,
            ),
        ];
        let add_struct = StructArray::try_new(
            add_fields.clone().into(),
            vec![
                Arc::new(StringArray::from(vec![Some("file.parquet")])),
                Arc::new(stats_array),
            ],
            None,
        )
        .unwrap();

        let schema = ArrowSchema::new(vec![ArrowField::new(
            "add",
            ArrowDataType::Struct(add_fields.into()),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(add_struct)]).unwrap();

        let expr = Expr::struct_from([
            column_expr_ref!("add.path"),
            column_expr_ref!("add.stats_parsed"),
        ]);

        // Output schema uses logical names (differs from physical names in the batch)
        let output_type = DataType::from(schema! {
            nullable "path": STRING,
            nullable "stats_parsed": {
                nullable "id": LONG,
                nullable "value": LONG,
            },
        });

        let result = evaluate_expression(&expr, &batch, Some(&output_type));
        assert_result_error_with_message(result, "Missing Struct fields");
    }

    #[rstest]
    fn typed_map_without_result_hint_preserves_empty_maps_and_input_rows(
        #[values(false, true)] empty: bool,
        #[values(false, true)] nullable: bool,
        #[values(0, 2)] num_rows: usize,
        #[values(ArrowDataType::Utf8, ArrowDataType::Utf8View, ArrowDataType::LargeUtf8)]
        key_arrow_type: ArrowDataType,
        #[values(ArrowDataType::Utf8, ArrowDataType::Utf8View, ArrowDataType::LargeUtf8)]
        value_arrow_type: ArrowDataType,
    ) {
        // GIVEN: STRING columns can have different Arrow layouts from literal map entries.
        let batch = RecordBatch::try_from_iter([
            (
                "key",
                cast(
                    &StringArray::from(vec!["first_key", "second_key"]),
                    &key_arrow_type,
                )
                .unwrap(),
            ),
            (
                "value",
                cast(
                    &StringArray::from(vec![Some("first"), (!nullable).then_some("second")]),
                    &value_arrow_type,
                )
                .unwrap(),
            ),
        ])
        .unwrap()
        .slice(0, num_rows);
        let entries = if empty {
            vec![]
        } else {
            vec![
                (lit("literal_key"), lit("literal_value")),
                (col!("key"), col!("value")),
            ]
        };
        let expr = Expr::map_from_entries(
            MapType::new(DataType::STRING, DataType::STRING, nullable),
            entries,
        );
        // WHEN: the evaluator receives no projection schema, including for zero input rows.
        let result = evaluate_expression(&expr, &batch, None).unwrap();
        // THEN: each row has the expected keys and values with the declared nullability.
        let map = result.as_map();
        assert_eq!(map.len(), num_rows);
        assert_eq!(map.null_count(), 0);
        assert_eq!(map.entries().fields()[1].is_nullable(), nullable);
        assert_eq!(map.entries().len(), if empty { 0 } else { num_rows * 2 });
        if !empty {
            let expected_keys = [
                Some("literal_key"),
                Some("first_key"),
                Some("literal_key"),
                Some("second_key"),
            ];
            let expected_values = [
                Some("literal_value"),
                Some("first"),
                Some("literal_value"),
                (!nullable).then_some("second"),
            ];
            let keys = cast(map.keys().as_ref(), &ArrowDataType::Utf8).unwrap();
            let values = cast(map.values().as_ref(), &ArrowDataType::Utf8).unwrap();
            assert_eq!(
                keys.as_string::<i32>().iter().collect::<Vec<_>>(),
                expected_keys[..num_rows * 2]
            );
            assert_eq!(
                values.as_string::<i32>().iter().collect::<Vec<_>>(),
                expected_values[..num_rows * 2]
            );
        }
    }

    #[test]
    fn typed_map_rejects_string_views_exceeding_utf8_offset_capacity() {
        // GIVEN: shared string views exceed the materialized Utf8 capacity without a large buffer.
        let value = "x".repeat(64 * 1024);
        let source = StringViewArray::from(vec![value.as_str()]);
        let num_rows = i32::MAX as usize / value.len() + 1;
        let indices = UInt32Array::from(vec![0; num_rows]);
        let values = take(&source, &indices, None).unwrap();
        let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
        let expr = Expr::map_from_entries(
            MapType::new(DataType::STRING, DataType::STRING, false),
            [(lit("key"), col!("value"))],
        );

        // WHEN: MAP normalizes the view values to Utf8.
        let result = evaluate_expression(&expr, &batch, None);

        // THEN: the conversion returns an error before materializing the oversized strings.
        assert_result_error_with_message(result, "Map strings exceed Utf8 offset capacity");
    }

    #[rstest]
    #[case::key(MapType::new(DataType::LONG, DataType::STRING, true))]
    #[case::value(MapType::new(DataType::STRING, DataType::LONG, true))]
    fn typed_map_rejects_types_outside_initial_string_support(#[case] map_type: MapType) {
        let expr = Expr::map_from_entries(map_type, []);
        assert_result_error_with_message(
            evaluate_expression(&expr, &create_test_batch(), None),
            "Map expressions currently require string keys and values",
        );
    }

    fn int_array_ty(contains_null: bool) -> DataType {
        DataType::from(crate::schema::ArrayType::new(
            DataType::INTEGER,
            contains_null,
        ))
    }

    /// Single-column int batch of arbitrary length (column `a`). Used to drive both the
    /// `num_rows == 0` boundary and a column with nulls.
    fn int_a_batch(values: Vec<Option<i32>>, nullable: bool) -> RecordBatch {
        let schema = ArrowSchema::new(vec![ArrowField::new("a", ArrowDataType::Int32, nullable)]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    /// Two-column int batch with `a` non-null and `b` nullable. Used for null-propagation
    /// and the non-nullable-rejection tests.
    fn ab_batch_with_b_nulls() -> RecordBatch {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("a", ArrowDataType::Int32, false),
            ArrowField::new("b", ArrowDataType::Int32, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])),
            ],
        )
        .unwrap()
    }

    // Happy-path Array over Int32: parameterized over (batch, inputs, expected_rows). Cases
    // cover single/multi-input row-major construction (n1..n3), mixed column+literal inputs,
    // arbitrary expression-tree children, and an empty batch (0 rows).
    #[rstest]
    #[case::n1(create_test_batch(), vec![col!("a")], vec![vec![1], vec![2], vec![3]])]
    #[case::n2(create_test_batch(), vec![col!("a"), col!("b")],
               vec![vec![1, 10], vec![2, 20], vec![3, 30]])]
    #[case::n3(create_test_batch(), vec![col!("a"), col!("b"), col!("c")],
               vec![vec![1, 10, 100], vec![2, 20, 200], vec![3, 30, 300]])]
    #[case::mixed_col_and_literal(create_test_batch(),
                                  vec![col!("a"), lit(99_i32)],
                                  vec![vec![1, 99], vec![2, 99], vec![3, 99]])]
    // Inputs can be arbitrary expression trees (columns, arithmetic, sibling variadics) --
    // the realistic shape FSR dedup-key construction will use.
    #[case::arithmetic_and_coalesce_children(create_test_batch(),
        vec![col!("a") + col!("b"),
             col!("b") - col!("a"),
             col!("a") * col!("b"),
             expr!(coalesce(col("a"), col("b")))],
        vec![vec![11, 9, 10, 1], vec![22, 18, 40, 2], vec![33, 27, 90, 3]])]
    #[case::empty_batch_n1(int_a_batch(vec![], false), vec![col!("a")], vec![])]
    #[case::empty_batch_n2(int_a_batch(vec![], false),
                           vec![col!("a"), lit(7_i32)], vec![])]
    fn test_evaluate_array_int_per_row(
        #[case] batch: RecordBatch,
        #[case] inputs: Vec<Expr>,
        #[case] expected: Vec<Vec<i32>>,
    ) {
        let expr = Expr::array(inputs);
        let ty = int_array_ty(true);
        let result = evaluate_expression(&expr, &batch, Some(&ty)).unwrap();
        let list = result.as_list::<i32>();
        assert_eq!(list.len(), expected.len());
        for (row, want) in expected.iter().enumerate() {
            let element = list.value(row);
            assert_eq!(
                element.as_primitive::<Int32Type>().values(),
                want.as_slice()
            );
        }
    }

    // `contains_null` from the caller-supplied `result_type` must be reflected in the
    // produced `ListArray`'s element-field metadata, for inputs without nulls and inputs
    // WITH nulls (the realistic case where a nullable input column flows through to a
    // nullable element field).
    #[rstest]
    #[case::nullable(create_test_batch(), vec![col!("a")], true)]
    #[case::non_nullable(create_test_batch(), vec![col!("a")], false)]
    #[case::with_nulls_nullable(ab_batch_with_b_nulls(), vec![col!("b")], true)]
    fn test_evaluate_array_field_nullability_matches_result_type(
        #[case] batch: RecordBatch,
        #[case] inputs: Vec<Expr>,
        #[case] contains_null: bool,
    ) {
        let expr = Expr::array(inputs);
        let ty = int_array_ty(contains_null);
        let result = evaluate_expression(&expr, &batch, Some(&ty)).unwrap();
        let ArrowDataType::List(field) = result.data_type() else {
            panic!("expected ListArray, got {:?}", result.data_type())
        };
        assert_eq!(field.name(), LIST_ARRAY_ROOT);
        assert_eq!(field.is_nullable(), contains_null);
    }

    // All validation paths in `evaluate_array_expression` share the shape "expr + batch +
    // result_type -> error containing substring". Each case targets a different guard.
    #[rstest]
    // Empty Array() is rejected regardless of result_type -- the element type is inferred
    // from the inputs, so there must be at least one.
    #[case::empty_inputs(
        create_test_batch(),
        Expr::array(Vec::<Expr>::new()),
        None,
        "requires at least one element",
    )]
    #[case::non_array_result_type(
        create_test_batch(),
        Expr::array([col!("a")]),
        Some(DataType::INTEGER),
        "requires a DataType::Array result type",
    )]
    // The mismatch error must identify which input differs (index 2). We avoid matching
    // the Arrow Debug formatter for `DataType` since that may change.
    #[case::input_type_mismatch(
        create_test_batch(),
        Expr::array([lit(1_i32), lit(2_i32), lit("text")]),
        None,
        "input 2",
    )]
    // Caller declared `contains_null=false`, but the input column has a NULL at row 1. The
    // evaluator must refuse rather than emit a `ListArray` whose field claims non-nullable
    // while the values array contains a null.
    #[case::null_in_non_nullable(
        ab_batch_with_b_nulls(),
        Expr::array([col!("b")]),
        Some(int_array_ty(false)),
        "non-nullable elements",
    )]
    fn test_evaluate_array_errors(
        #[case] batch: RecordBatch,
        #[case] expr: Expr,
        #[case] result_type: Option<DataType>,
        #[case] expected_substring: &str,
    ) {
        let result = evaluate_expression(&expr, &batch, result_type.as_ref());
        assert_result_error_with_message(result, expected_substring);
    }

    #[test]
    fn test_evaluate_array_preserves_element_nulls() {
        // a = [1, 2, 3] (non-null), b = [Some(10), None, Some(30)] (nullable).
        // ARRAY(a, b) -> [[1, 10], [2, NULL], [3, 30]] -- per-row array itself non-null.
        let batch = ab_batch_with_b_nulls();
        let expr = Expr::array([col!("a"), col!("b")]);
        let ty = int_array_ty(true);
        let result = evaluate_expression(&expr, &batch, Some(&ty)).unwrap();
        let list = result.as_list::<i32>();
        assert_eq!(list.null_count(), 0); // outer arrays are non-null
        assert_eq!(list.len(), 3);
        let row1 = list.value(1);
        let row1_vals = row1.as_primitive::<Int32Type>();
        assert_eq!(row1_vals.value(0), 2);
        assert!(row1_vals.is_null(1));
    }

    // ARRAY over struct elements: plain ARRAY of two-field structs, plus COALESCE of two
    // ARRAYs of single-field structs (the realistic FSR dedup-key shape with diverse
    // expression trees -- column refs, arithmetic, literals -- inside the struct fields).
    // `expected` is indexed as `expected[row][element_in_list][field_in_struct]`.
    #[rstest]
    #[case::array_of_two_field_structs(
        schema! {
            not_null "x": INTEGER,
            not_null "y": INTEGER,
        },
        Expr::array([
            Expr::struct_from([col!("a"), col!("b")]),
            Expr::struct_from([col!("b"), col!("c")]),
        ]),
        vec![
            vec![vec![1, 10], vec![10, 100]],
            vec![vec![2, 20], vec![20, 200]],
            vec![vec![3, 30], vec![30, 300]],
        ],
    )]
    #[case::coalesce_of_arrays_of_structs(
        schema! { not_null "x": INTEGER },
        Expr::coalesce([
            Expr::array([
                Expr::struct_from([col!("a")]),
                Expr::struct_from([col!("a") + col!("b")]),
                Expr::struct_from([lit(42_i32)]),
            ]),
            Expr::array([
                Expr::struct_from([col!("b")]),
                Expr::struct_from([col!("a") * col!("b")]),
                Expr::struct_from([lit(0_i32)]),
            ]),
        ]),
        vec![
            vec![vec![1], vec![11], vec![42]],
            vec![vec![2], vec![22], vec![42]],
            vec![vec![3], vec![33], vec![42]],
        ],
    )]
    fn test_evaluate_array_of_structs(
        #[case] struct_schema: StructType,
        #[case] expr: Expr,
        #[case] expected: Vec<Vec<Vec<i32>>>,
    ) {
        let batch = create_test_batch();
        let array_ty = DataType::from(crate::schema::ArrayType::new(struct_schema, false));
        let result = evaluate_expression(&expr, &batch, Some(&array_ty)).unwrap();
        let list = result.as_list::<i32>();
        assert_eq!(list.len(), expected.len());
        for (row, row_expected) in expected.iter().enumerate() {
            let elements = list.value(row);
            let structs = elements.as_any().downcast_ref::<StructArray>().unwrap();
            assert_eq!(structs.len(), row_expected.len());
            for (i, struct_expected) in row_expected.iter().enumerate() {
                for (field_idx, &want) in struct_expected.iter().enumerate() {
                    let arr = structs.column(field_idx).as_primitive::<Int32Type>();
                    assert_eq!(arr.value(i), want);
                }
            }
        }
    }

    #[test]
    fn test_evaluate_array_of_non_null_struct_with_inner_null_field() {
        // Result type asks for non-nullable struct elements (Array `contains_null=false`),
        // and the struct itself IS non-null at every row -- but its single `value` field
        // is nullable and contains a null at row 1. The evaluator's `contains_null=false`
        // guard operates on struct-level nulls only, so this must succeed and pass the
        // inner null through to the output.
        let batch = ab_batch_with_b_nulls();
        let inner_field_schema = schema! { nullable "value": INTEGER };
        let array_ty = DataType::from(crate::schema::ArrayType::new(
            inner_field_schema,
            /* contains_null = */ false,
        ));
        let expr = Expr::array([Expr::struct_from([col!("b")])]);
        let result = evaluate_expression(&expr, &batch, Some(&array_ty)).unwrap();
        let list = result.as_list::<i32>();

        // Outer Array element field reflects the declared non-nullability of the struct.
        let ArrowDataType::List(field) = list.data_type() else {
            panic!("expected ListArray")
        };
        assert!(!field.is_nullable(), "struct element must be non-nullable");

        // Each row's array has exactly one struct element, all struct-level non-null.
        assert_eq!(list.len(), 3);
        for row in 0..3 {
            let elements = list.value(row);
            let structs = elements.as_any().downcast_ref::<StructArray>().unwrap();
            assert_eq!(structs.len(), 1);
            assert!(structs.is_valid(0));
        }
        // The inner `value` field carries the null at row 1 through.
        let row0_value = list.value(0);
        let row0_inner = row0_value
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .as_primitive::<Int32Type>();
        assert_eq!(row0_inner.value(0), 10);
        let row1_value = list.value(1);
        let row1_inner = row1_value
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .as_primitive::<Int32Type>();
        assert!(row1_inner.is_null(0), "inner field must preserve the null");
        let row2_value = list.value(2);
        let row2_inner = row2_value
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .as_primitive::<Int32Type>();
        assert_eq!(row2_inner.value(0), 30);
    }

    #[test]
    fn test_cast_string_to_date() {
        let schema = ArrowSchema::new(vec![ArrowField::new("part", ArrowDataType::Utf8, true)]);
        // Row 1 is unparseable and row 2 is null; both must become NULL under safe-cast semantics.
        let parts = StringArray::from(vec![Some("2025-04-11"), Some("not-a-date"), None]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(parts)]).unwrap();

        let expr = Expr::cast(col!("part"), DataType::DATE);
        let result = evaluate_expression(&expr, &batch, None).unwrap();

        let dates = result.as_primitive::<Date32Type>();
        assert_eq!(dates.value(0), 20189); // 2025-04-11 is 20189 days after the unix epoch
        assert!(dates.is_null(1));
        assert!(dates.is_null(2));
    }

    #[test]
    fn test_cast_result_type_validated() {
        let schema = ArrowSchema::new(vec![ArrowField::new("part", ArrowDataType::Utf8, true)]);
        let parts = StringArray::from(vec![Some("2025-04-11")]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(parts)]).unwrap();

        let expr = Expr::cast(col!("part"), DataType::DATE);
        // The declared result type must match the cast target.
        assert!(evaluate_expression(&expr, &batch, Some(&DataType::LONG)).is_err());
        assert!(evaluate_expression(&expr, &batch, Some(&DataType::DATE)).is_ok());
    }

    /// Runs a cast of column `c` in `mode` and returns the result.
    fn cast_column(values: ArrayRef, target: DataType, mode: CastMode) -> KernelResult<ArrayRef> {
        let batch = RecordBatch::try_from_iter([("c", values)]).unwrap();
        let expr = Expr::Cast(CastExpression::new(col!("c"), target, mode));
        evaluate_expression(&expr, &batch, None)
    }

    #[rstest]
    #[case::safe(CastMode::Safe)]
    #[case::strict(CastMode::Strict)]
    fn test_cast_long_to_int_keeps_values_that_fit(#[case] mode: CastMode) {
        let values = vec![
            Some(1),
            None,
            Some(i64::from(i32::MAX)),
            Some(i64::from(i32::MIN)),
        ];
        let result = cast_column(
            Arc::new(Int64Array::from(values.clone())),
            DataType::INTEGER,
            mode,
        )
        .unwrap();
        let expected: Vec<Option<i32>> = values.iter().map(|v| v.map(|v| v as i32)).collect();
        assert_eq!(
            result.as_primitive::<Int32Type>(),
            &Int32Array::from(expected)
        );
    }

    /// A safe cast nulls a value it cannot represent, while a strict cast fails and names it.
    #[rstest]
    #[case::overflow(
        Arc::new(Int64Array::from(vec![Some(1), Some(i64::from(i32::MAX) + 1)])),
        DataType::INTEGER,
        1,
        Some("2147483648")
    )]
    #[case::underflow(
        Arc::new(Int64Array::from(vec![i64::from(i32::MIN) - 1])),
        DataType::INTEGER,
        1,
        Some("-2147483649")
    )]
    #[case::unparseable_string(
        Arc::new(StringArray::from(vec![Some("2025-04-11"), Some("not-a-date")])),
        DataType::DATE,
        1,
        Some("not-a-date")
    )]
    #[case::empty_string(
        Arc::new(StringArray::from(vec![""])),
        DataType::INTEGER,
        1,
        Some("''")
    )]
    #[case::unsupported_pair(
        Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
        DataType::DATE,
        2,
        None
    )]
    fn test_cast_of_unrepresentable_value(
        #[case] values: ArrayRef,
        #[case] target: DataType,
        #[case] safe_null_count: usize,
        #[case] bad_value: Option<&str>,
    ) {
        let strict_error = format!("Strict cast of {} to {target} failed", values.data_type());
        let safe = cast_column(values.clone(), target.clone(), CastMode::Safe).unwrap();
        assert_eq!(safe.len(), values.len());
        assert_eq!(safe.null_count(), safe_null_count);
        assert_eq!(
            safe.data_type(),
            &ArrowDataType::try_from_kernel(&target).unwrap()
        );
        let err = cast_column(values, target, CastMode::Strict).unwrap_err();
        assert!(
            matches!(
                err.without_backtrace(),
                KernelError::InvalidExpressionEvaluation(_)
            ),
            "{err}"
        );
        let message = err.to_string();
        assert!(message.contains(&strict_error), "{message}");
        if let Some(bad_value) = bad_value {
            assert!(message.contains(bad_value), "{message}");
        }
    }

    const HIDDEN_OVERFLOW: i64 = i32::MAX as i64 + 1;

    /// A struct whose second row is NULL but still stores an unrepresentable child value.
    fn null_struct_row_over_overflow() -> ArrayRef {
        let child: ArrayRef = Arc::new(Int64Array::from(vec![7, HIDDEN_OVERFLOW]));
        let fields = Fields::from(vec![ArrowField::new("a", ArrowDataType::Int64, true)]);
        let nulls = NullBuffer::from(vec![true, false]);
        Arc::new(StructArray::try_new(fields, vec![child], Some(nulls)).unwrap())
    }

    /// A list sliced past the entry that holds an unrepresentable element.
    fn list_sliced_past_overflow() -> ArrayRef {
        let lists = [Some(vec![Some(HIDDEN_OVERFLOW)]), Some(vec![Some(1)])];
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists).slice(1, 1))
    }

    /// A dictionary whose values include an unrepresentable one that no key references.
    fn dictionary_with_unreferenced_overflow() -> ArrayRef {
        let values = Arc::new(Int64Array::from(vec![1, HIDDEN_OVERFLOW]));
        Arc::new(DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0]), values).unwrap())
    }

    #[rstest]
    #[case::under_null_struct_row(
        null_struct_row_over_overflow(),
        StructType::new_unchecked([StructField::nullable("a", DataType::INTEGER)]).into()
    )]
    #[case::outside_list_slice(
        list_sliced_past_overflow(),
        ArrayType::new(DataType::INTEGER, true).into()
    )]
    #[case::unreferenced_dictionary_value(
        dictionary_with_unreferenced_overflow(),
        DataType::INTEGER
    )]
    fn test_strict_cast_checks_stored_values(#[case] values: ArrayRef, #[case] target: DataType) {
        assert!(cast_column(values.clone(), target.clone(), CastMode::Safe).is_ok());
        assert_result_error_with_message(
            cast_column(values, target, CastMode::Strict),
            "2147483648",
        );
    }

    /// A strict cast checks values inside a struct, and its error names the offending value.
    #[rstest]
    #[case::fits(7, Ok(7))]
    #[case::overflow(i64::from(i32::MAX) + 1, Err("2147483648"))]
    fn test_strict_cast_of_nested_value(#[case] value: i64, #[case] expected: Result<i32, &str>) {
        let values: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(ArrowField::new("a", ArrowDataType::Int64, true)),
            Arc::new(Int64Array::from(vec![value])) as ArrayRef,
        )]));
        let target = StructType::new_unchecked([StructField::nullable("a", DataType::INTEGER)]);
        let result = cast_column(values, target.into(), CastMode::Strict);
        match expected {
            Ok(expected) => assert_eq!(
                result
                    .unwrap()
                    .as_struct()
                    .column(0)
                    .as_primitive::<Int32Type>(),
                &Int32Array::from(vec![expected])
            ),
            Err(bad_value) => assert_result_error_with_message(result, bad_value),
        }
    }

    fn case_when_batch() -> RecordBatch {
        let strings = StringArray::from(vec![Some("first"), None, Some("last")]);
        RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "b",
                Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])),
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            ),
            (
                "flag_null_with_true_bit",
                Arc::new(BooleanArray::new(
                    BooleanBuffer::from(vec![true; 3]),
                    Some(NullBuffer::from(vec![true, false, true])),
                )),
            ),
            ("s", Arc::new(strings.clone())),
            (
                "large_s",
                cast(&strings, &ArrowDataType::LargeUtf8).unwrap(),
            ),
            ("view_s", cast(&strings, &ArrowDataType::Utf8View).unwrap()),
        ])
        .unwrap()
    }

    fn case_when_struct_data(values: Vec<Option<i32>>, valid: Vec<bool>) -> ArrowArrayData {
        StructArray::new(
            vec![ArrowField::new("value", ArrowDataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(values))],
            Some(NullBuffer::from(valid)),
        )
        .to_data()
    }

    #[rstest]
    #[case::all_true_later_branch_uses_only_remaining_rows(
        [Expr::case_when(
            [
                (col!("a").eq(lit(2)), lit(99)),
                (col!("a").gt(lit(0)), lit(10) / (col!("a") - lit(2))),
            ],
            lit(0),
        )],
        Ok(Int32Array::from(vec![Some(-10), Some(99), Some(10)]).to_data()),
    )]
    #[case::first_true_wins(
        [Expr::case_when(
            [
                (col!("a").gt(lit(1)), lit(10)),
                (col!("a").gt(lit(0)), lit(20)),
            ],
            lit(30),
        )],
        Ok(Int32Array::from(vec![Some(20), Some(10), Some(10)]).to_data()),
    )]
    #[case::null_condition_falls_through(
        [Expr::case_when(
            [
                (column_pred!("flag"), lit(1)),
                (Predicate::TRUE, lit(2)),
            ],
            null_lit(DataType::INTEGER),
        )],
        Ok(Int32Array::from(vec![Some(1), Some(2), Some(2)]).to_data()),
    )]
    #[case::null_condition_uses_else(
        [Expr::case_when([(column_pred!("flag"), lit(1))], lit(2))],
        Ok(Int32Array::from(vec![Some(1), Some(2), Some(2)]).to_data()),
    )]
    #[case::null_condition_with_true_value_bit(
        [Expr::case_when([(column_pred!("flag_null_with_true_bit"), lit(1))], lit(2))],
        Ok(Int32Array::from(vec![1, 2, 1]).to_data()),
    )]
    #[case::null_expressions_use_else(
        [
            Predicate::NULL,
            Predicate::not(Predicate::NULL),
            Predicate::and(Predicate::NULL, Predicate::TRUE),
            Predicate::or(Predicate::NULL, Predicate::FALSE),
            Predicate::not(Predicate::or(Predicate::NULL, Predicate::FALSE)),
            Predicate::from_expr(Expr::cast(null_lit(DataType::STRING), DataType::BOOLEAN)),
            Predicate::from_expr(Expr::case_when(
                [(Predicate::TRUE, Predicate::NULL.into())], lit(true),
            )),
            Predicate::from_expr(Expr::case_when(
                [(Predicate::TRUE, Predicate::not(Predicate::or(
                    Predicate::NULL, Predicate::FALSE,
                )).into())], lit(true),
            )),
        ].map(|condition| Expr::case_when([(condition, lit(1))], lit(2))),
        Ok(Int32Array::from(vec![Some(2); 3]).to_data()),
    )]
    #[case::typed_null_else(
        [Expr::case_when(
            [(col!("a").gt(lit(2)), lit(10))],
            null_lit(DataType::INTEGER),
        )],
        Ok(Int32Array::from(vec![None, None, Some(10)]).to_data()),
    )]
    #[case::typed_null_else_in_arithmetic(
        [Expr::case_when(
            [(col!("a").gt(lit(2)), lit(10))],
            null_lit(DataType::INTEGER),
        ) + lit(1)],
        Ok(Int32Array::from(vec![None, None, Some(11)]).to_data()),
    )]
    #[case::selected_null_does_not_fall_through(
        [Expr::case_when(
            [
                (Predicate::TRUE, null_lit(DataType::INTEGER)),
                (Predicate::TRUE, lit(2)),
            ],
            lit(3),
        )],
        Ok(Int32Array::from(vec![None, None, None]).to_data()),
    )]
    #[case::skip_unreachable_condition_and_else(
        [Expr::case_when(
            [
                (Predicate::TRUE, lit(1)),
                (Predicate::unknown("unselected"), lit(1) / lit(0)),
            ],
            lit(1) / lit(0),
        )],
        Ok(Int32Array::from(vec![Some(1), Some(1), Some(1)]).to_data()),
    )]
    #[case::then_sees_only_selected_rows(
        [Expr::case_when(
            [(
                col!("a").ne(lit(1)),
                lit(10) / (col!("a") - lit(1)),
            )],
            lit(0),
        )],
        Ok(Int32Array::from(vec![Some(0), Some(10), Some(5)]).to_data()),
    )]
    #[case::else_sees_only_unmatched_rows(
        [Expr::case_when(
            [(col!("a").eq(lit(1)), lit(0))],
            lit(10) / (col!("a") - lit(1)),
        )],
        Ok(Int32Array::from(vec![Some(0), Some(10), Some(5)]).to_data()),
    )]
    #[case::later_condition_sees_only_unmatched_rows(
        [Expr::case_when(
            [
                (col!("a").eq(lit(1)), lit(0)),
                (
                    (lit(10) / (col!("a") - lit(1)))
                        .gt(lit(8)),
                    lit(7),
                ),
            ],
            lit(9),
        )],
        Ok(Int32Array::from(vec![Some(0), Some(7), Some(9)]).to_data()),
    )]
    #[case::skip_branch_matching_only_already_selected_rows(
        [Expr::case_when(
            [
                (col!("a").lt(lit(3)), lit(10)),
                (col!("a").lt(lit(3)), lit(1) / lit(0)),
            ],
            lit(20),
        )],
        Ok(Int32Array::from(vec![Some(10), Some(10), Some(20)]).to_data()),
    )]
    #[case::nested_case_when(
        [Expr::case_when(
            [(col!("a").lt(lit(2)), lit(0))],
            Expr::case_when(
                [(col!("a").gt(lit(2)), lit(100))],
                col!("a"),
            ),
        )],
        Ok(Int32Array::from(vec![Some(0), Some(2), Some(100)]).to_data()),
    )]
    #[case::arithmetic_branches(
        [Expr::case_when(
            [((col!("a") + col!("a")).gt(lit(3)),
              col!("a") * col!("b"))],
            col!("b") - col!("a"),
        )],
        Ok(Int32Array::from(vec![Some(9), None, Some(90)]).to_data()),
    )]
    #[case::preserves_element_nulls(
        [Expr::case_when(
            [(col!("a").ge(lit(2)), col!("b"))],
            lit(0),
        )],
        Ok(Int32Array::from(vec![Some(0), None, Some(30)]).to_data()),
    )]
    #[case::nonadjacent_rows_keep_order(
        [Expr::case_when(
            [(col!("a").ne(lit(2)), col!("b"))],
            lit(0),
        )],
        Ok(Int32Array::from(vec![Some(10), Some(0), Some(30)]).to_data()),
    )]
    #[case::scalar_in_condition_broadcasts(
        [Expr::case_when(
            [(
                Predicate::binary(
                    BinaryPredicateOp::In,
                    lit(1),
                    Scalar::Array(ArrayData::try_new(
                        ArrayType::new(DataType::INTEGER, false), vec![Scalar::Integer(1)],
                    ).unwrap()),
                ),
                col!("a"),
            )],
            lit(0),
        )],
        Ok(Int32Array::from(vec![Some(1), Some(2), Some(3)]).to_data()),
    )]
    #[case::strings_literal_else(
        [Expr::case_when(
            [(col!("a").ge(lit(2)), col!("s"))],
            lit("fallback"),
        )],
        Ok(StringArray::from(vec![Some("fallback"), None, Some("last")]).to_data()),
    )]
    #[case::strings_null_else(
        [Expr::case_when(
            [(col!("a").ge(lit(2)), col!("s"))],
            null_lit(DataType::STRING),
        )],
        Ok(StringArray::from(vec![None, None, Some("last")]).to_data()),
    )]
    #[case::struct_literal_else(
        [Expr::case_when(
            [(col!("a").ge(lit(2)), Expr::struct_from([col!("b")]))],
            Expr::struct_from([lit(0)]),
        )],
        Ok(case_when_struct_data(vec![Some(0), None, Some(30)], vec![true, true, true])),
    )]
    #[case::struct_null_else(
        [Expr::case_when(
            [(col!("a").ge(lit(2)), Expr::struct_from([col!("b")]))],
            null_lit(StructType::new_unchecked([
                StructField::nullable("value", DataType::INTEGER),
            ])),
        )],
        Ok(case_when_struct_data(vec![None, None, Some(30)], vec![false, true, true])),
    )]
    #[case::mismatched_when_type(
        [Expr::case_when(
            [
                (col!("a").gt(lit(2)), lit(1)),
                (Predicate::TRUE, lit("text")),
            ],
            lit(0),
        )],
        Err("CASE WHEN branches must have the same type"),
    )]
    #[case::mismatched_else_type(
        [Expr::case_when(
            [(col!("a").gt(lit(2)), lit(1))],
            lit("text"),
        )],
        Err("CASE WHEN branches must have the same type"),
    )]
    #[case::mismatched_null_type(
        [Expr::case_when(
            [(col!("a").gt(lit(2)), null_lit(DataType::INTEGER))],
            null_lit(DataType::STRING),
        )],
        Err("CASE WHEN branches must have the same type"),
    )]
    #[case::mismatched_numeric_width(
        [Expr::case_when(
            [(col!("a").gt(lit(2)), lit(1))],
            lit(0_i64),
        )],
        Err("CASE WHEN branches must have the same type"),
    )]
    fn test_evaluate_case_when(
        #[case] exprs: impl IntoIterator<Item = Expr>,
        #[case] expected: Result<ArrowArrayData, &str>,
    ) {
        let batch = case_when_batch();
        for expr in exprs {
            let expected = match &expected {
                Ok(expected) => expected,
                Err(message) => {
                    assert_result_error_with_message(
                        evaluate_expression(&expr, &batch, None),
                        message,
                    );
                    continue;
                }
            };
            let output_type: DataType = expected.data_type().try_into_kernel().unwrap();
            for result_type in [None, Some(&output_type)] {
                // Struct expressions require an explicit output schema.
                if result_type.is_none() && matches!(output_type, DataType::Struct(_)) {
                    continue;
                }
                let result = evaluate_expression(&expr, &batch, result_type).unwrap();
                assert_eq!(result.to_data(), *expected, "{expr:?}, {result_type:?}");
            }
        }
    }

    #[rstest]
    #[case::all(Predicate::TRUE, [true; 3])]
    #[case::first_row(col!("a").eq(lit(1)), [true, false, false])]
    #[case::nonadjacent_rows(col!("a").ne(lit(2)), [true, false, true])]
    #[case::none(Predicate::FALSE, [false; 3])]
    fn test_evaluate_case_when_scalar_results(
        #[case] condition: Predicate,
        #[case] selected: [bool; 3],
        #[values(true, false)] scalar_then: bool,
        #[values(0, 1, 3)] num_rows: usize,
        #[values(None, Some(&DataType::BOOLEAN))] result_type: Option<&DataType>,
    ) {
        let scalar = Predicate::binary(
            BinaryPredicateOp::In,
            lit(1),
            Scalar::Array(
                ArrayData::try_new(
                    ArrayType::new(DataType::INTEGER, false),
                    vec![Scalar::Integer(1)],
                )
                .unwrap(),
            ),
        )
        .into();
        let (then_expr, else_expr) = if scalar_then {
            (scalar, lit(false))
        } else {
            (lit(false), scalar)
        };
        let expr = Expr::case_when([(condition, then_expr)], else_expr);
        let batch = case_when_batch().slice(0, num_rows);
        let result = evaluate_expression(&expr, &batch, result_type).unwrap();
        let expected = BooleanArray::from_iter(
            selected
                .into_iter()
                .take(num_rows)
                .map(|selected| Some(selected == scalar_then)),
        );
        assert_eq!(result.to_data(), expected.to_data());
    }

    #[rstest]
    fn test_evaluate_case_when_string_types(
        #[values("s", "large_s", "view_s")] column: &str,
        #[values(false, true)] nested: bool,
        #[values(false, true)] null_else: bool,
    ) {
        let source = case_when_batch();
        let strings = source.column_by_name(column).unwrap().clone();
        let values: ArrayRef = if nested {
            Arc::new(StructArray::from(vec![(
                Arc::new(ArrowField::new("value", strings.data_type().clone(), true)),
                strings,
            )]))
        } else {
            strings
        };
        let batch = RecordBatch::try_from_iter([
            ("a", source.column_by_name("a").unwrap().clone()),
            ("value", values.clone()),
        ])
        .unwrap();
        let output_type: DataType = values.data_type().try_into_kernel().unwrap();
        let fallback = if null_else {
            null_lit(output_type)
        } else {
            col!("value")
        };
        let expr = Expr::case_when([(col!("a").gt(lit(2)), col!("value"))], fallback);
        let result = evaluate_expression(&expr, &batch, None);
        if null_else && column != "s" {
            assert_result_error_with_message(result, "CASE WHEN branches must have the same type");
        } else {
            let expected: ArrayRef = if null_else {
                let strings = Arc::new(StringArray::from(vec![None, None, Some("last")]));
                if nested {
                    Arc::new(StructArray::new(
                        values.as_struct().fields().clone(),
                        vec![strings],
                        Some(NullBuffer::from(vec![false, false, true])),
                    ))
                } else {
                    strings
                }
            } else {
                values
            };
            assert_eq!(result.unwrap().to_data(), expected.to_data());
        }
    }

    #[rstest]
    fn test_evaluate_case_when_without_matches(
        #[values(0, 1)] num_branches: usize,
        #[values(None, Some(9))] else_value: Option<i32>,
        #[values(0, 3)] num_rows: usize,
        #[values(None, Some(&DataType::INTEGER))] result_type: Option<&DataType>,
    ) {
        let branches = (0..num_branches).map(|_| (col!("a").lt(lit(0)), lit(1) / lit(0)));
        let fallback = else_value.map_or_else(|| null_lit(DataType::INTEGER), lit);
        let expr = Expr::case_when(branches, fallback);
        let batch = case_when_batch().slice(0, num_rows);
        let result = evaluate_expression(&expr, &batch, result_type).unwrap();
        assert_eq!(
            result.to_data(),
            Int32Array::from(vec![else_value; num_rows]).to_data()
        );
    }
}
