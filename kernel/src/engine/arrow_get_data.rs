use std::ops::Range;

#[cfg(feature = "float16-in-dev")]
use half::f16;

use crate::arrow::array::cast::AsArray;
#[cfg(feature = "float16-in-dev")]
use crate::arrow::array::types::Float16Type;
use crate::arrow::array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, GenericBinaryType, GenericStringType,
    Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use crate::arrow::array::{
    Array, BinaryViewArray, BooleanArray, GenericByteArray, GenericListArray, GenericListViewArray,
    MapArray, OffsetSizeTrait, PrimitiveArray, RunArray, StringViewArray, StructArray,
};
use crate::engine::arrow_data::{ArrowEngineData, as_string_accessor};
use crate::engine_data::{
    EngineData, GetData, ListItem, MapItem, RowVisitor, StructList, StructListAccessor,
};
use crate::schema::ColumnName;
use crate::utils::require;
use crate::{KernelError, KernelResult};

// actual impls (todo: could macro these)

impl GetData<'_> for BooleanArray {
    fn get_bool(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<bool>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Int8Type> {
    fn get_byte(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i8>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Int16Type> {
    fn get_short(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i16>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Int32Type> {
    fn get_int(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i32>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Int64Type> {
    fn get_long(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i64>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

#[cfg(feature = "float16-in-dev")]
impl GetData<'_> for PrimitiveArray<Float16Type> {
    fn get_float16(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<f16>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Float32Type> {
    fn get_float(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<f32>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Float64Type> {
    fn get_double(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<f64>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Date32Type> {
    fn get_date(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i32>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<TimestampMicrosecondType> {
    fn get_timestamp(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i64>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl GetData<'_> for PrimitiveArray<Decimal128Type> {
    fn get_decimal(&self, row_index: usize, _field_name: &str) -> KernelResult<Option<i128>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for GenericByteArray<GenericStringType<i32>> {
    fn get_str(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a str>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for GenericByteArray<GenericStringType<i64>> {
    fn get_str(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a str>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for StringViewArray {
    fn get_str(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a str>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for GenericByteArray<GenericBinaryType<i32>> {
    fn get_binary(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a [u8]>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for GenericByteArray<GenericBinaryType<i64>> {
    fn get_binary(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a [u8]>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

impl<'a> GetData<'a> for BinaryViewArray {
    fn get_binary(&'a self, row_index: usize, _field_name: &str) -> KernelResult<Option<&'a [u8]>> {
        Ok(self.is_valid(row_index).then(|| self.value(row_index)))
    }
}

/// Uniform access to list-like Arrow arrays (List, LargeList, ListView, LargeListView),
/// abstracting away differences in how each type computes per-row offsets.
trait ListLikeArray: Array {
    fn list_values(&self) -> &dyn Array;
    fn row_offsets(&self, row: usize) -> Range<usize>;
}

impl<O: OffsetSizeTrait> ListLikeArray for GenericListArray<O> {
    fn list_values(&self) -> &dyn Array {
        self.values().as_ref()
    }
    fn row_offsets(&self, row: usize) -> Range<usize> {
        self.offsets()[row].as_usize()..self.offsets()[row + 1].as_usize()
    }
}

impl<O: OffsetSizeTrait> ListLikeArray for GenericListViewArray<O> {
    fn list_values(&self) -> &dyn Array {
        self.values().as_ref()
    }
    fn row_offsets(&self, row: usize) -> Range<usize> {
        let start = self.offsets()[row].as_usize();
        start..start + self.sizes()[row].as_usize()
    }
}

fn get_list_item<'a>(
    list: &'a impl ListLikeArray,
    row_index: usize,
    field_name: &str,
) -> KernelResult<Option<ListItem<'a>>> {
    if !list.is_valid(row_index) {
        return Ok(None);
    }
    let values = as_string_accessor(list.list_values()).ok_or_else(|| {
        KernelError::unexpected_column_type(format!(
            "{field_name}: list values are not a supported string type"
        ))
    })?;
    Ok(Some(ListItem::new(values, list.row_offsets(row_index))))
}

/// Resolves the struct element type of a list-like array, erroring if the elements are not
/// structs. A non-struct list is a type error for every row, even a null one.
fn struct_elements<'a>(
    list: &'a impl ListLikeArray,
    field_name: &str,
) -> KernelResult<&'a StructArray> {
    list.list_values().as_struct_opt().ok_or_else(|| {
        KernelError::unexpected_column_type(format!("{field_name}: list values are not structs"))
    })
}

/// Shared implementation of [`GetData::get_struct_list`] for the list array flavors. Validates the
/// element type (a type error for every row, even a null one) before short-circuiting a null row.
fn get_struct_list_item<'a>(
    list: &'a impl ListLikeArray,
    row_index: usize,
    field_name: &str,
) -> KernelResult<Option<StructList<'a>>> {
    struct_elements(list, field_name)?;
    if !list.is_valid(row_index) {
        return Ok(None);
    }
    Ok(Some(StructList::new(list, row_index)))
}

/// Every list-like array can visit its element structs; offsets are derived from `row_index` here
/// and never surface in the accessor contract.
impl<T: ListLikeArray> StructListAccessor for T {
    fn visit_elems_of_row(
        &self,
        row_index: usize,
        column_names: &[ColumnName],
        visitor: &mut dyn RowVisitor,
    ) -> KernelResult<()> {
        let offsets = self.row_offsets(row_index);
        let sliced = struct_elements(self, "struct-list")?.slice(offsets.start, offsets.len());
        // is_nullable means nulls may be present; a null element struct can't round-trip via
        // RecordBatch.
        require!(
            !sliced.is_nullable(),
            KernelError::invalid_struct_data("array<struct> elements are nullable; cannot visit")
        );
        ArrowEngineData::from(sliced).visit_rows(column_names, visitor)
    }
}

impl<'a, OffsetSize: OffsetSizeTrait> GetData<'a> for GenericListArray<OffsetSize> {
    fn get_list(
        &'a self,
        row_index: usize,
        field_name: &str,
    ) -> KernelResult<Option<ListItem<'a>>> {
        get_list_item(self, row_index, field_name)
    }
    fn get_struct_list(
        &'a self,
        row_index: usize,
        field_name: &str,
    ) -> KernelResult<Option<StructList<'a>>> {
        get_struct_list_item(self, row_index, field_name)
    }
}

impl<'a, OffsetSize: OffsetSizeTrait> GetData<'a> for GenericListViewArray<OffsetSize> {
    fn get_list(
        &'a self,
        row_index: usize,
        field_name: &str,
    ) -> KernelResult<Option<ListItem<'a>>> {
        get_list_item(self, row_index, field_name)
    }
    fn get_struct_list(
        &'a self,
        row_index: usize,
        field_name: &str,
    ) -> KernelResult<Option<StructList<'a>>> {
        get_struct_list_item(self, row_index, field_name)
    }
}

impl<'a> GetData<'a> for MapArray {
    fn get_map(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<MapItem<'a>>> {
        if !self.is_valid(row_index) {
            return Ok(None);
        }
        let keys = as_string_accessor(self.keys().as_ref()).ok_or_else(|| {
            KernelError::unexpected_column_type(format!(
                "{field_name}: map keys are not a supported string type"
            ))
        })?;
        let values = as_string_accessor(self.values().as_ref()).ok_or_else(|| {
            KernelError::unexpected_column_type(format!(
                "{field_name}: map values are not a supported string type"
            ))
        })?;
        let start = self.offsets()[row_index] as usize;
        let end = self.offsets()[row_index + 1] as usize;
        Ok(Some(MapItem::new(keys, values, start..end)))
    }
}

/// Validates row index and returns physical index into the values array.
///
/// Per Arrow spec, REE parent array has no validity bitmap (null_count = 0).
/// Nulls are encoded in the values child array, so null checking must be done
/// on the values array in each get_* method, not here on the parent array.
fn validate_and_get_physical_index(
    run_array: &RunArray<Int64Type>,
    row_index: usize,
    field_name: &str,
) -> KernelResult<usize> {
    if row_index >= run_array.len() {
        return Err(KernelError::generic(format!(
            "Row index {row_index} out of bounds for field '{field_name}'"
        )));
    }

    let physical_idx = run_array.run_ends().get_physical_index(row_index);
    Ok(physical_idx)
}

/// Implement GetData for RunArray directly, so we can return it as a trait object
/// without needing a wrapper struct.
///
/// This implementation supports multiple value types (strings, integers, booleans, etc.)
/// by runtime downcasting of the values array.
impl<'a> GetData<'a> for RunArray<Int64Type> {
    fn get_str(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<&'a str>> {
        let physical_idx = validate_and_get_physical_index(self, row_index, field_name)?;
        let values = self
            .values()
            .as_any()
            .downcast_ref::<GenericByteArray<GenericStringType<i32>>>()
            .ok_or_else(|| {
                KernelError::generic(format!(
                    "Expected StringArray values in RunArray, got {:?}",
                    self.values().data_type()
                ))
            })?;

        Ok((!values.is_null(physical_idx)).then(|| values.value(physical_idx)))
    }

    fn get_int(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<i32>> {
        let physical_idx = validate_and_get_physical_index(self, row_index, field_name)?;
        let values = self
            .values()
            .as_primitive_opt::<Int32Type>()
            .ok_or_else(|| {
                KernelError::generic(format!(
                    "Expected Int32Array values in RunArray, got {:?}",
                    self.values().data_type()
                ))
            })?;

        Ok((!values.is_null(physical_idx)).then(|| values.value(physical_idx)))
    }

    fn get_long(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<i64>> {
        let physical_idx = validate_and_get_physical_index(self, row_index, field_name)?;
        let values = self
            .values()
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| {
                KernelError::generic(format!(
                    "Expected Int64Array values in RunArray, got {:?}",
                    self.values().data_type()
                ))
            })?;

        Ok((!values.is_null(physical_idx)).then(|| values.value(physical_idx)))
    }

    fn get_bool(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<bool>> {
        let physical_idx = validate_and_get_physical_index(self, row_index, field_name)?;
        let values = self.values().as_boolean_opt().ok_or_else(|| {
            KernelError::generic(format!(
                "Expected BooleanArray values in RunArray, got {:?}",
                self.values().data_type()
            ))
        })?;

        Ok((!values.is_null(physical_idx)).then(|| values.value(physical_idx)))
    }

    fn get_binary(&'a self, row_index: usize, field_name: &str) -> KernelResult<Option<&'a [u8]>> {
        let physical_idx = validate_and_get_physical_index(self, row_index, field_name)?;
        let values = self
            .values()
            .as_any()
            .downcast_ref::<GenericByteArray<GenericBinaryType<i32>>>()
            .ok_or_else(|| {
                KernelError::generic(format!(
                    "Expected BinaryArray values in RunArray, got {:?}",
                    self.values().data_type()
                ))
            })?;

        Ok((!values.is_null(physical_idx)).then(|| values.value(physical_idx)))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "float16-in-dev")]
    use half::f16;
    use rstest::rstest;

    use super::*;
    #[cfg(feature = "float16-in-dev")]
    use crate::arrow::array::Float16Array;
    use crate::arrow::array::{
        BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        LargeBinaryArray, LargeStringArray, ListArray, ListBuilder, PrimitiveArray, StringBuilder,
    };
    use crate::engine::test_utils::{
        CollectNVisitor, struct_list_fixture, struct_list_fixture_opt,
    };
    use crate::engine_data::GetData;
    use crate::unit_test_utils::assert_result_error_with_message;

    // =========================================================================
    // Scalar type tests
    // =========================================================================

    #[test]
    fn test_get_byte() {
        let array = Int8Array::from(vec![Some(i8::MAX), Some(i8::MIN), None]);
        assert_eq!(array.get_byte(0, "f").unwrap(), Some(i8::MAX));
        assert_eq!(array.get_byte(1, "f").unwrap(), Some(i8::MIN));
        assert_eq!(array.get_byte(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_short() {
        let array = Int16Array::from(vec![Some(i16::MAX), Some(i16::MIN), None]);
        assert_eq!(array.get_short(0, "f").unwrap(), Some(i16::MAX));
        assert_eq!(array.get_short(1, "f").unwrap(), Some(i16::MIN));
        assert_eq!(array.get_short(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_bool() {
        let array = BooleanArray::from(vec![Some(true), Some(false), None]);
        assert_eq!(array.get_bool(0, "f").unwrap(), Some(true));
        assert_eq!(array.get_bool(1, "f").unwrap(), Some(false));
        assert_eq!(array.get_bool(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_int() {
        let array = Int32Array::from(vec![Some(42), Some(-1), None]);
        assert_eq!(array.get_int(0, "f").unwrap(), Some(42));
        assert_eq!(array.get_int(1, "f").unwrap(), Some(-1));
        assert_eq!(array.get_int(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_long() {
        let array = Int64Array::from(vec![Some(i64::MAX), Some(i64::MIN), None]);
        assert_eq!(array.get_long(0, "f").unwrap(), Some(i64::MAX));
        assert_eq!(array.get_long(1, "f").unwrap(), Some(i64::MIN));
        assert_eq!(array.get_long(2, "f").unwrap(), None);
    }

    #[cfg(feature = "float16-in-dev")]
    #[test]
    fn test_get_float16() {
        let array = Float16Array::from(vec![
            Some(f16::from_f32(1.5)),
            Some(f16::from_f32(-0.0)),
            None,
        ]);
        assert_eq!(array.get_float16(0, "f").unwrap(), Some(f16::from_f32(1.5)));
        assert_eq!(
            array.get_float16(1, "f").unwrap(),
            Some(f16::from_f32(-0.0))
        );
        assert_eq!(array.get_float16(2, "f").unwrap(), None);
    }

    #[cfg(feature = "float16-in-dev")]
    #[test]
    fn test_get_float16_special_values() {
        let array = Float16Array::from(vec![
            Some(f16::NAN),
            Some(f16::INFINITY),
            Some(f16::NEG_INFINITY),
        ]);
        assert!(array.get_float16(0, "f").unwrap().unwrap().is_nan());
        assert_eq!(array.get_float16(1, "f").unwrap(), Some(f16::INFINITY));
        assert_eq!(array.get_float16(2, "f").unwrap(), Some(f16::NEG_INFINITY));
    }

    #[test]
    fn test_get_float() {
        let array = Float32Array::from(vec![Some(1.5f32), Some(-0.0), None]);
        assert_eq!(array.get_float(0, "f").unwrap(), Some(1.5f32));
        assert_eq!(array.get_float(1, "f").unwrap(), Some(-0.0f32));
        assert_eq!(array.get_float(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_float_special_values() {
        let array = Float32Array::from(vec![
            Some(f32::NAN),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
        ]);
        assert!(array.get_float(0, "f").unwrap().unwrap().is_nan());
        assert_eq!(array.get_float(1, "f").unwrap(), Some(f32::INFINITY));
        assert_eq!(array.get_float(2, "f").unwrap(), Some(f32::NEG_INFINITY));
    }

    #[test]
    fn test_get_double() {
        let array = Float64Array::from(vec![Some(1.23), Some(-4.56), None]);
        assert_eq!(array.get_double(0, "f").unwrap(), Some(1.23));
        assert_eq!(array.get_double(1, "f").unwrap(), Some(-4.56));
        assert_eq!(array.get_double(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_double_special_values() {
        let array = Float64Array::from(vec![
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ]);
        assert!(array.get_double(0, "f").unwrap().unwrap().is_nan());
        assert_eq!(array.get_double(1, "f").unwrap(), Some(f64::INFINITY));
        assert_eq!(array.get_double(2, "f").unwrap(), Some(f64::NEG_INFINITY));
    }

    #[test]
    fn test_get_date() {
        // Date32 stores days since epoch
        let array = PrimitiveArray::<Date32Type>::from(vec![Some(0), Some(19000), None]);
        assert_eq!(array.get_date(0, "f").unwrap(), Some(0));
        assert_eq!(array.get_date(1, "f").unwrap(), Some(19000));
        assert_eq!(array.get_date(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_timestamp() {
        // TimestampMicrosecond stores microseconds since epoch
        let array = PrimitiveArray::<TimestampMicrosecondType>::from(vec![
            Some(1_000_000),
            Some(-1_000_000),
            None,
        ]);
        assert_eq!(array.get_timestamp(0, "f").unwrap(), Some(1_000_000));
        assert_eq!(array.get_timestamp(1, "f").unwrap(), Some(-1_000_000));
        assert_eq!(array.get_timestamp(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_decimal() {
        // Decimal128 stores as i128
        let array =
            PrimitiveArray::<Decimal128Type>::from(vec![Some(12345_i128), Some(-99999_i128), None]);
        assert_eq!(array.get_decimal(0, "f").unwrap(), Some(12345));
        assert_eq!(array.get_decimal(1, "f").unwrap(), Some(-99999));
        assert_eq!(array.get_decimal(2, "f").unwrap(), None);
    }

    // =========================================================================
    // Alternative Arrow representations for STRING and BINARY:
    //   STRING -> LargeUtf8 (LargeStringArray), Utf8View (StringViewArray)
    //   BINARY -> LargeBinary (LargeBinaryArray), BinaryView (BinaryViewArray)
    // =========================================================================

    #[test]
    fn test_get_str_large_string() {
        let array = LargeStringArray::from(vec![Some("hello"), Some("world"), None]);
        assert_eq!(array.get_str(0, "f").unwrap(), Some("hello"));
        assert_eq!(array.get_str(1, "f").unwrap(), Some("world"));
        assert_eq!(array.get_str(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_str_string_view() {
        let array = StringViewArray::from(vec![Some("hello"), Some("world"), None]);
        assert_eq!(array.get_str(0, "f").unwrap(), Some("hello"));
        assert_eq!(array.get_str(1, "f").unwrap(), Some("world"));
        assert_eq!(array.get_str(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_binary_large_binary() {
        let array = LargeBinaryArray::from(vec![Some(b"abc" as &[u8]), Some(b"xyz"), None]);
        assert_eq!(array.get_binary(0, "f").unwrap(), Some(b"abc" as &[u8]));
        assert_eq!(array.get_binary(1, "f").unwrap(), Some(b"xyz" as &[u8]));
        assert_eq!(array.get_binary(2, "f").unwrap(), None);
    }

    #[test]
    fn test_get_binary_binary_view() {
        let array = BinaryViewArray::from(vec![Some(b"abc" as &[u8]), Some(b"xyz"), None]);
        assert_eq!(array.get_binary(0, "f").unwrap(), Some(b"abc" as &[u8]));
        assert_eq!(array.get_binary(1, "f").unwrap(), Some(b"xyz" as &[u8]));
        assert_eq!(array.get_binary(2, "f").unwrap(), None);
    }

    // =========================================================================
    // Array-of-structs: get_struct_list drives a nested RowVisitor
    // =========================================================================

    #[test]
    fn test_get_struct_list_visits_element_structs() {
        let list = struct_list_fixture(&[&[10, 20], &[30]]);

        let mut row0 = CollectNVisitor::default();
        let elements = list.get_struct_list(0, "arr").unwrap().unwrap();
        elements.visit_with(&mut row0).unwrap();
        assert_eq!(row0.values, vec![Some(10), Some(20)]);

        let mut row1 = CollectNVisitor::default();
        list.get_struct_list(1, "arr")
            .unwrap()
            .unwrap()
            .visit_with(&mut row1)
            .unwrap();
        assert_eq!(row1.values, vec![Some(30)]);
    }

    #[test]
    fn test_get_struct_list_on_non_list_errors() {
        let array = LargeStringArray::from(vec![Some("hello")]);
        assert_result_error_with_message(array.get_struct_list(0, "f"), "is not of type");
    }

    /// A non-struct element type is a type error for every row, including a null one -- the
    /// element-type check must not sit behind the nullity short-circuit.
    #[rstest]
    #[case::null_row(0)]
    #[case::present_row(1)]
    fn test_get_struct_list_on_list_of_strings_errors(#[case] row: usize) {
        // A `List<Utf8>` whose row 0 is null and row 1 is present.
        let mut builder = ListBuilder::new(StringBuilder::new());
        builder.append_null();
        builder.append_value([Some("a")]);
        let list: ListArray = builder.finish();

        assert_result_error_with_message(
            list.get_struct_list(row, "arr"),
            "list values are not structs",
        );
    }

    #[test]
    fn test_get_struct_list_null_element_struct_errors_not_panics() {
        // A single outer row whose element structs are [present, null].
        let list = struct_list_fixture_opt(&[Some(vec![Some(1), None])]);

        let mut visitor = CollectNVisitor::default();
        let err = list
            .get_struct_list(0, "arr")
            .unwrap()
            .unwrap()
            .visit_with(&mut visitor)
            .expect_err("a null element struct cannot be visited");
        assert!(matches!(err, KernelError::InvalidStructData(_)));
    }

    #[test]
    fn test_get_struct_list_null_outer_row_is_none_and_empty_row_visits_nothing() {
        let list = struct_list_fixture_opt(&[None, Some(vec![])]);

        // Null outer row -> Ok(None).
        assert!(list.get_struct_list(0, "arr").unwrap().is_none());

        // Present-but-empty row -> visits zero rows.
        let elements = list.get_struct_list(1, "arr").unwrap().unwrap();
        let mut visitor = CollectNVisitor::default();
        elements.visit_with(&mut visitor).unwrap();
        assert!(visitor.values.is_empty());
    }

    // =========================================================================
    // Wrong-type error tests: calling the wrong getter returns an error
    // =========================================================================

    #[test]
    fn test_wrong_type_returns_error() {
        let int_array = Int32Array::from(vec![Some(42)]);

        // Calling the wrong getter on an Int32Array should error
        assert!(int_array.get_byte(0, "f").is_err());
        assert!(int_array.get_short(0, "f").is_err());
        assert!(int_array.get_float(0, "f").is_err());
        assert!(int_array.get_double(0, "f").is_err());
        assert!(int_array.get_long(0, "f").is_err());
        assert!(int_array.get_decimal(0, "f").is_err());

        let float_array = Float32Array::from(vec![Some(1.0f32)]);
        assert!(float_array.get_int(0, "f").is_err());
        assert!(float_array.get_double(0, "f").is_err());
    }
}
