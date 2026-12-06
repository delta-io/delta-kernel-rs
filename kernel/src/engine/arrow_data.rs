use std::collections::HashMap;
use std::sync::Arc;

use derive_more::From;
use itertools::Itertools;
use tracing::trace;

use crate::arrow::array::cast::AsArray;
use crate::arrow::array::types::{
    ArrowDictionaryKeyType, Date32Type, Decimal128Type, Float32Type, Float64Type,
    GenericStringType, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use crate::arrow::array::{
    Array, ArrayRef, DictionaryArray, GenericByteArray, OffsetSizeTrait, RecordBatch, RunArray,
    StringViewArray, StructArray,
};
use crate::arrow::compute::filter_record_batch;
use crate::arrow::datatypes::{
    ArrowNativeType as _, DataType as ArrowDataType, Field as ArrowField, FieldRef,
    Schema as ArrowSchema,
};
use crate::engine::arrow_conversion::TryIntoArrow as _;
pub use crate::engine::arrow_utils::fix_nested_null_masks;
use crate::engine_data::{EngineData, GetData, RowVisitor, StringArrayAccessor};
use crate::expressions::ArrayData;
use crate::schema::{ColumnName, DataType, PrimitiveType, SchemaRef};
use crate::utils::require;
use crate::{KernelError, KernelResult};

/// ArrowEngineData holds an Arrow `RecordBatch`, implements `EngineData` so the kernel can extract
/// from it.
///
/// WARNING: Row visitors require that all leaf columns of the record batch have correctly computed
/// NULL masks. The arrow parquet reader is known to produce incomplete NULL masks, for
/// example. When in doubt, call [`fix_nested_null_masks`] first.
#[derive(From)]
#[from(RecordBatch, StructArray)]
pub struct ArrowEngineData {
    data: RecordBatch,
}

/// A trait to allow easy conversion from [`EngineData`] to an arrow [``RecordBatch`]. Returns an
/// error if called on an `EngineData` that is not an `ArrowEngineData`.
pub trait EngineDataArrowExt {
    fn try_into_record_batch(self) -> KernelResult<RecordBatch>;
}

impl EngineDataArrowExt for Box<dyn EngineData> {
    fn try_into_record_batch(self) -> KernelResult<RecordBatch> {
        Ok(self
            .into_any()
            .downcast::<ArrowEngineData>()
            .map_err(|_| delta_kernel::KernelError::EngineDataType("ArrowEngineData".to_string()))?
            .into())
    }
}

impl EngineDataArrowExt for KernelResult<Box<dyn EngineData>> {
    fn try_into_record_batch(self) -> KernelResult<RecordBatch> {
        Ok(self?
            .into_any()
            .downcast::<ArrowEngineData>()
            .map_err(|_| delta_kernel::KernelError::EngineDataType("ArrowEngineData".to_string()))?
            .into())
    }
}

/// Helper function to extract a RecordBatch from EngineData, ensuring it's ArrowEngineData
pub(crate) fn extract_record_batch(engine_data: &dyn EngineData) -> KernelResult<&RecordBatch> {
    let Some(arrow_data) = engine_data.any_ref().downcast_ref::<ArrowEngineData>() else {
        return Err(KernelError::engine_data_type("ArrowEngineData"));
    };
    Ok(arrow_data.record_batch())
}

/// unshredded variant arrow type: struct of two non-nullable binary fields 'metadata' and 'value'
#[allow(dead_code)]
pub(crate) fn unshredded_variant_arrow_type() -> ArrowDataType {
    let metadata_field = ArrowField::new("metadata", ArrowDataType::Binary, false);
    let value_field = ArrowField::new("value", ArrowDataType::Binary, false);
    let fields = vec![metadata_field, value_field];
    ArrowDataType::Struct(fields.into())
}

impl ArrowEngineData {
    /// Create a new `ArrowEngineData` from a `RecordBatch`
    pub fn new(data: RecordBatch) -> Self {
        ArrowEngineData { data }
    }

    /// Utility constructor to get a `Box<ArrowEngineData>` out of a `Box<dyn EngineData>`
    pub fn try_from_engine_data(engine_data: Box<dyn EngineData>) -> KernelResult<Box<Self>> {
        engine_data
            .into_any()
            .downcast::<ArrowEngineData>()
            .map_err(|_| KernelError::engine_data_type("ArrowEngineData"))
    }

    /// Get a reference to the `RecordBatch` this `ArrowEngineData` is wrapping
    pub fn record_batch(&self) -> &RecordBatch {
        &self.data
    }
}

impl From<ArrowEngineData> for RecordBatch {
    fn from(value: ArrowEngineData) -> Self {
        value.data
    }
}

impl From<Box<ArrowEngineData>> for RecordBatch {
    fn from(value: Box<ArrowEngineData>) -> Self {
        value.data
    }
}

impl<O: OffsetSizeTrait> StringArrayAccessor for GenericByteArray<GenericStringType<O>> {
    fn len(&self) -> usize {
        Array::len(self)
    }
    fn value(&self, index: usize) -> &str {
        self.value(index)
    }
    fn is_valid(&self, index: usize) -> bool {
        Array::is_valid(self, index)
    }
}

impl StringArrayAccessor for StringViewArray {
    fn len(&self) -> usize {
        Array::len(self)
    }
    fn value(&self, index: usize) -> &str {
        self.value(index)
    }
    fn is_valid(&self, index: usize) -> bool {
        Array::is_valid(self, index)
    }
}

/// A dictionary-encoded string array resolves each row through its dictionary, so a value
/// repeated across rows is held, and returned borrowed, once.
///
/// Only arrays accepted by [`as_string_accessor`] reach this impl, so the dictionary's values are
/// known to be strings.
impl<K: ArrowDictionaryKeyType> StringArrayAccessor for DictionaryArray<K> {
    fn len(&self) -> usize {
        Array::len(self)
    }
    fn value(&self, index: usize) -> &str {
        let key = self.keys().value(index).as_usize();
        dictionary_values(self).map_or("", |values| values.value(key))
    }
    fn is_valid(&self, index: usize) -> bool {
        self.keys().is_valid(index)
            && dictionary_values(self)
                .is_some_and(|values| values.is_valid(self.keys().value(index).as_usize()))
    }
}

/// The string values of a dictionary array, or `None` if they are not strings.
fn dictionary_values<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
) -> Option<&dyn StringArrayAccessor> {
    plain_string_accessor(array.values().as_ref())
}

/// Downcasts a dictionary array whose values are strings, for any integer key type.
fn as_string_dictionary(array: &dyn Array) -> Option<&dyn StringArrayAccessor> {
    fn typed<K: ArrowDictionaryKeyType>(array: &dyn Array) -> Option<&dyn StringArrayAccessor> {
        let dictionary = array.as_dictionary_opt::<K>()?;
        plain_string_accessor(dictionary.values().as_ref())?;
        Some(dictionary)
    }
    match array.data_type() {
        ArrowDataType::Dictionary(key, _) => match key.as_ref() {
            ArrowDataType::Int8 => typed::<Int8Type>(array),
            ArrowDataType::Int16 => typed::<Int16Type>(array),
            ArrowDataType::Int32 => typed::<Int32Type>(array),
            ArrowDataType::Int64 => typed::<Int64Type>(array),
            ArrowDataType::UInt8 => typed::<UInt8Type>(array),
            ArrowDataType::UInt16 => typed::<UInt16Type>(array),
            ArrowDataType::UInt32 => typed::<UInt32Type>(array),
            ArrowDataType::UInt64 => typed::<UInt64Type>(array),
            _ => None,
        },
        _ => None,
    }
}

/// Whether `data_type` is a string type, or a dictionary whose values are one.
pub(crate) fn is_string_like(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => true,
        ArrowDataType::Dictionary(_, values) => matches!(
            values.as_ref(),
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
        ),
        _ => false,
    }
}

/// Downcast an Arrow array to a [`StringArrayAccessor`], trying Utf8, LargeUtf8, Utf8View, and
/// dictionaries of those in order. Returns `None` if the array is not a string type.
pub(crate) fn as_string_accessor(array: &dyn Array) -> Option<&dyn StringArrayAccessor> {
    plain_string_accessor(array).or_else(|| as_string_dictionary(array))
}

fn plain_string_accessor(array: &dyn Array) -> Option<&dyn StringArrayAccessor> {
    if let Some(a) = array.as_string_opt::<i32>() {
        Some(a)
    } else if let Some(a) = array.as_string_opt::<i64>() {
        Some(a)
    } else {
        Some(array.as_string_view_opt()?)
    }
}

/// Helper trait that provides uniform access to columns and fields, so that our row visitor can use
/// the same code to drill into a `RecordBatch` (initial case) or `StructArray` (nested case).
trait ProvidesColumnsAndFields {
    fn columns(&self) -> &[ArrayRef];
    fn fields(&self) -> &[FieldRef];
}

impl ProvidesColumnsAndFields for RecordBatch {
    fn columns(&self) -> &[ArrayRef] {
        self.columns()
    }
    fn fields(&self) -> &[FieldRef] {
        self.schema_ref().fields()
    }
}

impl ProvidesColumnsAndFields for StructArray {
    fn columns(&self) -> &[ArrayRef] {
        self.columns()
    }
    fn fields(&self) -> &[FieldRef] {
        self.fields()
    }
}

/// Tracks the state of a column during extraction
enum ColumnState<'a> {
    /// Parent path used for traversal into nested structs
    Parent,
    /// Leaf column awaiting a getter to be extracted
    AwaitingGetter(&'a DataType),
    /// Leaf column with getter successfully extracted
    HasGetter(&'a dyn GetData<'a>),
}

impl EngineData for ArrowEngineData {
    fn len(&self) -> usize {
        self.data.num_rows()
    }

    fn visit_rows(
        &self,
        leaf_columns: &[ColumnName],
        visitor: &mut dyn RowVisitor,
    ) -> KernelResult<()> {
        // Make sure the caller passed the correct number of column names
        let leaf_types = visitor.selected_column_names_and_types().1;
        if leaf_types.len() != leaf_columns.len() {
            return Err(KernelError::MissingColumn(format!(
                "Visitor expected {} column names, but caller passed {}",
                leaf_types.len(),
                leaf_columns.len()
            ))
            .with_backtrace());
        }

        // Build a map tracking the state of each column path:
        // - Parent: used for traversal into nested structs
        // - AwaitingGetter: leaf column that needs a getter extracted
        // - HasGetter: leaf column with getter successfully extracted (set during extraction)
        //
        // This is used to guide our depth-first extraction. If the list contains any non-leaf,
        // duplicate, or missing column references, the extracted column list will be too
        // short (error out below).
        let mut column_map = HashMap::with_capacity(leaf_columns.len() * 2);

        for (column, data_type) in leaf_columns.iter().zip(leaf_types.iter()) {
            column_map.insert(column.clone(), ColumnState::AwaitingGetter(data_type));
            let mut cur_parent = column.parent();
            while let Some(parent) = cur_parent {
                column_map
                    .entry(parent.clone())
                    .or_insert(ColumnState::Parent);
                cur_parent = parent.parent();
            }
        }
        trace!(
            "Column map for selected columns {leaf_columns:?} has {} entries",
            column_map.len()
        );

        // Extract all columns, transitioning AwaitingGetter -> HasGetter
        Self::extract_columns(&mut vec![], &mut column_map, &self.data)?;

        // Extract getters in the requested column order, verifying state transitions
        let mut getters = Vec::with_capacity(leaf_columns.len());
        for column in leaf_columns {
            match column_map.get(column.as_ref()) {
                Some(ColumnState::HasGetter(getter)) => getters.push(*getter),
                _ => {
                    return Err(KernelError::MissingColumn(format!(
                        "Column {column} not found in the data"
                    )));
                }
            }
        }

        if getters.len() != leaf_columns.len() {
            return Err(KernelError::MissingColumn(format!(
                "Visitor expected {} leaf columns, but only {} were found in the data",
                leaf_columns.len(),
                getters.len()
            )));
        }
        visitor.visit(self.len(), &getters)
    }

    fn append_columns(
        &self,
        schema: SchemaRef,
        columns: Vec<ArrayData>,
    ) -> KernelResult<Box<dyn EngineData>> {
        // Combine existing and new schema fields
        let schema: ArrowSchema = schema.as_ref().try_into_arrow()?;
        let mut combined_fields = self.data.schema().fields().to_vec();
        combined_fields.extend_from_slice(schema.fields());
        let combined_schema = Arc::new(ArrowSchema::new(combined_fields));

        // Combine existing and new columns
        let new_columns: Vec<ArrayRef> = columns
            .into_iter()
            .map(|array_data| array_data.to_arrow())
            .try_collect()?;
        let mut combined_columns = self.data.columns().to_vec();
        combined_columns.extend(new_columns);

        // Create a new ArrowEngineData with the combined schema and columns
        let data = RecordBatch::try_new(combined_schema, combined_columns)?;
        Ok(Box::new(ArrowEngineData { data }))
    }

    fn apply_selection_vector(
        self: Box<Self>,
        mut selection_vector: Vec<bool>,
    ) -> KernelResult<Box<dyn EngineData>> {
        require!(
            selection_vector.len() <= self.len(),
            KernelError::InvalidSelectionVector(format!(
                "Selection vector is larger than data length: {} > {}",
                selection_vector.len(),
                self.len()
            ))
        );
        if !selection_vector.contains(&false) {
            return Ok(self);
        }
        selection_vector.resize(self.len(), true);
        let filtered = filter_record_batch(&self.data, &selection_vector.into())?;
        Ok(Box::new(Self::new(filtered)))
    }

    fn has_field(&self, name: &ColumnName) -> bool {
        let mut path = name.path();
        let Some((first, rest)) = path.split_first() else {
            return false;
        };
        let Some((_, mut field)) = self.data.schema_ref().fields().find(first.as_str()) else {
            return false;
        };
        path = rest;
        while let Some((component, rest)) = path.split_first() {
            let ArrowDataType::Struct(nested) = field.data_type() else {
                return false;
            };
            let Some((_, next)) = nested.find(component.as_str()) else {
                return false;
            };
            field = next;
            path = rest;
        }
        true
    }

    #[cfg(feature = "declarative-plans")]
    fn is_null(&self, name: &ColumnName) -> KernelResult<Vec<bool>> {
        let (first, rest) = name
            .path()
            .split_first()
            .ok_or_else(|| KernelError::missing_column("Column path must not be empty"))?;
        let column = self.data.column_by_name(first).ok_or_else(|| {
            KernelError::missing_column(format!("Column {name}: field {first} not found"))
        })?;
        let (_, column) = rest.iter().try_fold(
            (first, column),
            |(parent, column), field| -> KernelResult<_> {
                let nested = column.as_struct_opt().ok_or_else(|| {
                    KernelError::unexpected_column_type(format!(
                        "Column {name}: field {parent} is not a struct"
                    ))
                })?;
                let column = nested.column_by_name(field).ok_or_else(|| {
                    KernelError::missing_column(format!("Column {name}: field {field} not found"))
                })?;
                Ok((field, column))
            },
        )?;
        Ok(match column.logical_nulls() {
            Some(nulls) => nulls.iter().map(|valid| !valid).collect(),
            None => vec![false; self.len()],
        })
    }
}

impl ArrowEngineData {
    fn extract_columns<'a>(
        path: &mut Vec<String>,
        column_map: &mut HashMap<ColumnName, ColumnState<'a>>,
        data: &'a dyn ProvidesColumnsAndFields,
    ) -> KernelResult<()> {
        for (column, field) in data.columns().iter().zip(data.fields()) {
            path.push(field.name().to_string());

            // Check if this path is in our column map and mutate state if needed
            if let Some(state) = column_map.get_mut(path.as_slice()) {
                match state {
                    ColumnState::Parent => {
                        // Parent path - recurse if it's a struct
                        if let Some(struct_array) = column.as_struct_opt() {
                            trace!(
                                "Recurse into a struct array for {}",
                                ColumnName::new(path.iter())
                            );
                            Self::extract_columns(path, column_map, struct_array)?;
                        }
                    }
                    ColumnState::AwaitingGetter(data_type) => {
                        // Leaf column - extract and transition to HasGetter
                        let getter = if column.data_type() == &ArrowDataType::Null {
                            trace!("Pushing a null array for {}", ColumnName::new(path.iter()));
                            &() as &'a dyn GetData<'a>
                        } else {
                            Self::extract_leaf_column(path, data_type, column)?
                        };
                        *state = ColumnState::HasGetter(getter);
                    }
                    ColumnState::HasGetter(_) => {
                        return Err(KernelError::internal_error(format!(
                            "Column {} already has a getter - duplicate column?",
                            ColumnName::new(path.iter())
                        )));
                    }
                }
            } else {
                trace!("Skipping unmasked path {}", ColumnName::new(path.iter()));
            }
            path.pop();
        }
        Ok(())
    }

    /// Helper function to extract a column, supporting both direct arrays and REE-encoded
    /// (RunEndEncoded) arrays. This reduces boilerplate by handling the common pattern of
    /// trying direct access first, then falling back to RunArray if the column is REE-encoded.
    fn try_extract_with_ree<'a>(col: &'a dyn Array) -> Option<&'a dyn GetData<'a>> {
        match col.data_type() {
            ArrowDataType::RunEndEncoded(_, _) => col
                .as_any()
                .downcast_ref::<RunArray<Int64Type>>()
                .map(|run_array| run_array as &'a dyn GetData<'a>),
            _ => None,
        }
    }

    /// Extracts a dictionary-encoded string column, for any integer key type. Rows resolve
    /// through the dictionary and borrow from it.
    fn try_extract_string_dictionary<'a>(col: &'a dyn Array) -> Option<&'a dyn GetData<'a>> {
        fn typed<'a, K: ArrowDictionaryKeyType>(col: &'a dyn Array) -> Option<&'a dyn GetData<'a>> {
            let dictionary = col.as_dictionary_opt::<K>()?;
            plain_string_accessor(dictionary.values().as_ref())?;
            Some(dictionary)
        }
        match col.data_type() {
            ArrowDataType::Dictionary(key, _) => match key.as_ref() {
                ArrowDataType::Int8 => typed::<Int8Type>(col),
                ArrowDataType::Int16 => typed::<Int16Type>(col),
                ArrowDataType::Int32 => typed::<Int32Type>(col),
                ArrowDataType::Int64 => typed::<Int64Type>(col),
                ArrowDataType::UInt8 => typed::<UInt8Type>(col),
                ArrowDataType::UInt16 => typed::<UInt16Type>(col),
                ArrowDataType::UInt32 => typed::<UInt32Type>(col),
                ArrowDataType::UInt64 => typed::<UInt64Type>(col),
                _ => None,
            },
            _ => None,
        }
    }

    fn extract_leaf_column<'a>(
        path: &[String],
        data_type: &DataType,
        col: &'a dyn Array,
    ) -> KernelResult<&'a dyn GetData<'a>> {
        let is_string_type = is_string_like;
        let is_struct_type = |dt: &ArrowDataType| matches!(dt, ArrowDataType::Struct(_));
        // All four list flavors share one getter; only the element predicate distinguishes a
        // string list from an array-of-structs.
        let col_as_list_like =
            |element_ok: fn(&ArrowDataType) -> bool| -> Option<&'a dyn GetData<'a>> {
                match col.data_type() {
                    ArrowDataType::List(f)
                    | ArrowDataType::LargeList(f)
                    | ArrowDataType::ListView(f)
                    | ArrowDataType::LargeListView(f)
                        if element_ok(f.data_type()) => {}
                    _ => return None,
                }
                col.as_list_opt::<i32>()
                    .map(|a| a as _)
                    .or_else(|| col.as_list_opt::<i64>().map(|a| a as _))
                    .or_else(|| col.as_list_view_opt::<i32>().map(|a| a as _))
                    .or_else(|| col.as_list_view_opt::<i64>().map(|a| a as _))
            };
        let col_as_map = || {
            col.as_map_opt().and_then(|array| {
                (is_string_type(array.key_type()) && is_string_type(array.value_type()))
                    .then_some(array as _)
            })
        };
        let result: KernelResult<&'a dyn GetData<'a>, _> = match data_type {
            &DataType::BOOLEAN => {
                trace!("Pushing boolean array for {}", ColumnName::new(path));
                col.as_boolean_opt()
                    .map(|a| a as _)
                    .or_else(|| Self::try_extract_with_ree(col))
                    .ok_or("bool")
            }
            &DataType::STRING => {
                trace!("Pushing string array for {}", ColumnName::new(path));
                col.as_string_opt::<i32>()
                    .map(|a| a as _)
                    .or_else(|| col.as_string_opt::<i64>().map(|a| a as _))
                    .or_else(|| col.as_string_view_opt().map(|a| a as _))
                    .or_else(|| Self::try_extract_with_ree(col))
                    .or_else(|| Self::try_extract_string_dictionary(col))
                    .ok_or("string")
            }
            &DataType::BINARY => {
                trace!("Pushing binary array for {}", ColumnName::new(path));
                col.as_binary_opt::<i32>()
                    .map(|a| a as _)
                    .or_else(|| col.as_binary_opt::<i64>().map(|a| a as _))
                    .or_else(|| col.as_binary_view_opt().map(|a| a as _))
                    .or_else(|| Self::try_extract_with_ree(col))
                    .ok_or("binary")
            }
            &DataType::BYTE => {
                trace!("Pushing int8 array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Int8Type>()
                    .map(|a| a as _)
                    .ok_or("byte")
            }
            &DataType::SHORT => {
                trace!("Pushing int16 array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Int16Type>()
                    .map(|a| a as _)
                    .ok_or("short")
            }
            &DataType::INTEGER => {
                trace!("Pushing int32 array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Int32Type>()
                    .map(|a| a as _)
                    .or_else(|| Self::try_extract_with_ree(col))
                    .ok_or("int")
            }
            &DataType::LONG => {
                trace!("Pushing int64 array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Int64Type>()
                    .map(|a| a as _)
                    .or_else(|| Self::try_extract_with_ree(col))
                    .ok_or("long")
            }
            &DataType::FLOAT => {
                trace!("Pushing float array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Float32Type>()
                    .map(|a| a as _)
                    .ok_or("float")
            }
            &DataType::DOUBLE => {
                trace!("Pushing double array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Float64Type>()
                    .map(|a| a as _)
                    .ok_or("double")
            }
            &DataType::DATE => {
                trace!("Pushing date array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Date32Type>()
                    .map(|a| a as _)
                    .ok_or("date")
            }
            &DataType::TIMESTAMP | &DataType::TIMESTAMP_NTZ => {
                trace!("Pushing timestamp array for {}", ColumnName::new(path));
                col.as_primitive_opt::<TimestampMicrosecondType>()
                    .map(|a| a as _)
                    .ok_or("timestamp")
            }
            DataType::Primitive(PrimitiveType::Decimal(_)) => {
                trace!("Pushing decimal array for {}", ColumnName::new(path));
                col.as_primitive_opt::<Decimal128Type>()
                    .map(|a| a as _)
                    .ok_or("decimal")
            }
            DataType::Array(array) if matches!(array.element_type(), DataType::Struct(_)) => {
                trace!("Pushing struct list for {}", ColumnName::new(path));
                // A nested visitor sees one row per element and cannot observe a skipped one, so
                // reject nullable elements up front, where the column can still be named.
                require!(
                    !array.contains_null(),
                    KernelError::unexpected_column_type(format!(
                        "On {}: array<struct> columns with nullable elements are not visitable",
                        ColumnName::new(path)
                    ))
                );
                col_as_list_like(is_struct_type).ok_or("array<struct>")
            }
            DataType::Array(_) => {
                trace!("Pushing list for {}", ColumnName::new(path));
                col_as_list_like(is_string_type).ok_or("array<string>")
            }
            DataType::Map(_) => {
                trace!("Pushing map for {}", ColumnName::new(path));
                col_as_map().ok_or("map<string, string>")
            }
            data_type => {
                return Err(KernelError::UnexpectedColumnType(format!(
                    "On {}: Unsupported type {data_type}",
                    ColumnName::new(path)
                )));
            }
        };
        result.map_err(|type_name| {
            KernelError::UnexpectedColumnType(format!(
                "Type mismatch on {}: expected {}, got {}",
                ColumnName::new(path),
                type_name,
                col.data_type()
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, LazyLock};

    use rstest::rstest;

    use super::{ArrowEngineData, extract_record_batch};
    use crate::actions::{LOG_PROTOCOL_SCHEMA, Metadata, Protocol, get_commit_schema};
    #[cfg(feature = "declarative-plans")]
    use crate::arrow::array::new_null_array;
    use crate::arrow::array::types::{Int32Type, Int64Type};
    use crate::arrow::array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array,
        LargeBinaryArray, LargeStringArray, ListArray, ListViewArray, MapArray, RecordBatch,
        RunArray, StringArray, StringViewArray, StructArray,
    };
    use crate::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use crate::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    };
    use crate::engine::sync::SyncEngine;
    use crate::engine::test_utils::{CollectNVisitor, ListFlavor, struct_list_fixture_as};
    use crate::engine_data::{GetData, ListItem, MapItem, RowVisitor, TypedGetData};
    use crate::expressions::{ArrayData, column_name};
    use crate::schema::{ArrayType, ColumnName, ColumnNamesAndTypes, DataType, schema, schema_ref};
    use crate::table_features::TableFeature;
    use crate::unit_test_utils::{assert_result_error_with_message, string_array_to_engine_data};
    use crate::{Engine as _, EngineData as _, KernelResult};

    #[test]
    fn test_md_extract() -> KernelResult<()> {
        let engine = SyncEngine::new();
        let handler = engine.json_handler();
        let json_strings: StringArray = vec![
            r#"{"metaData":{"id":"aff5cb91-8cd9-4195-aef9-446908507302","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"c1\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"c2\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"c3\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["c1","c2"],"configuration":{},"createdTime":1670892997849}}"#,
        ]
        .into();
        let output_schema = get_commit_schema().clone();
        let parsed = handler
            .parse_json(string_array_to_engine_data(json_strings), output_schema)
            .unwrap();
        let metadata = Metadata::try_new_from_data(parsed.as_ref())?.unwrap();
        assert_eq!(metadata.id(), "aff5cb91-8cd9-4195-aef9-446908507302");
        assert_eq!(metadata.created_time(), Some(1670892997849));
        assert_eq!(*metadata.partition_columns(), vec!("c1", "c2"));
        Ok(())
    }

    #[test]
    fn test_protocol_extract() -> KernelResult<()> {
        let engine = SyncEngine::new();
        let handler = engine.json_handler();
        let json_strings: StringArray = vec![
            r#"{"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["rw1"], "writerFeatures": ["rw1", "w2"]}}"#,
        ]
        .into();
        let output_schema = LOG_PROTOCOL_SCHEMA.clone();
        let parsed = handler
            .parse_json(string_array_to_engine_data(json_strings), output_schema)
            .unwrap();
        let protocol = Protocol::try_new_from_data(parsed.as_ref())?.unwrap();
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert_eq!(
            protocol.reader_features(),
            Some([TableFeature::unknown("rw1")].as_slice())
        );
        assert_eq!(
            protocol.writer_features(),
            Some([TableFeature::unknown("rw1"), TableFeature::unknown("w2")].as_slice())
        );
        Ok(())
    }

    #[test]
    fn test_append_columns() -> KernelResult<()> {
        // Create initial ArrowEngineData with 2 rows and 2 columns
        let initial_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        let initial_batch = RecordBatch::try_new(
            initial_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
            ],
        )?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        // Create new columns as ArrayData
        let new_columns = vec![
            ArrayData::try_new(
                ArrayType::new(DataType::INTEGER, true),
                vec![Some(25), None],
            )?,
            ArrayData::try_new(ArrayType::new(DataType::BOOLEAN, false), vec![true, false])?,
        ];

        // Create schema for the new columns
        let new_schema = schema_ref! {
            nullable "age": INTEGER,
            not_null "active": BOOLEAN,
        };

        // Test the append_columns method
        let arrow_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(arrow_data.as_ref())?;

        // Verify the result
        assert_eq!(result_batch.num_columns(), 4);
        assert_eq!(result_batch.num_rows(), 2);

        let schema = result_batch.schema();
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(2).name(), "age");
        assert_eq!(schema.field(3).name(), "active");

        assert_eq!(schema.field(0).data_type(), &ArrowDataType::Int32);
        assert_eq!(schema.field(1).data_type(), &ArrowDataType::Utf8);
        assert_eq!(schema.field(2).data_type(), &ArrowDataType::Int32);
        assert_eq!(schema.field(3).data_type(), &ArrowDataType::Boolean);

        let id_column = result_batch.column(0).as_primitive::<Int32Type>();
        let name_column = result_batch.column(1).as_string::<i32>();
        let age_column = result_batch.column(2).as_primitive::<Int32Type>();
        let active_column = result_batch.column(3).as_boolean();

        assert_eq!(id_column.values(), &[1, 2]);
        assert_eq!(name_column.value(0), "Alice");
        assert_eq!(name_column.value(1), "Bob");
        assert_eq!(age_column.value(0), 25);
        assert!(age_column.is_null(1));
        assert!(active_column.value(0));
        assert!(!active_column.value(1));

        Ok(())
    }

    #[test]
    fn test_append_columns_row_mismatch() -> KernelResult<()> {
        // Create initial ArrowEngineData with 2 rows
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch =
            RecordBatch::try_new(initial_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))])?;
        let arrow_data = super::ArrowEngineData::new(initial_batch);

        // Create new column with wrong number of rows (3 instead of 2)
        let new_columns = vec![ArrayData::try_new(
            ArrayType::new(DataType::INTEGER, false),
            vec![25, 30, 35],
        )?];

        let new_schema = schema_ref! { nullable "age": INTEGER };

        let result = arrow_data.append_columns(new_schema, new_columns);
        assert_result_error_with_message(
            result,
            "all columns in a record batch must have the same length",
        );

        Ok(())
    }

    #[test]
    fn test_append_columns_schema_field_count_mismatch() -> KernelResult<()> {
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch =
            RecordBatch::try_new(initial_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))])?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        // Schema has 2 fields but only 1 column provided
        let new_columns = vec![ArrayData::try_new(
            ArrayType::new(DataType::STRING, true),
            vec![Some("Alice".to_string()), Some("Bob".to_string())],
        )?];

        let new_schema = schema_ref! {
            nullable "name": STRING,
            nullable "email": STRING, // Extra field in schema
        };

        let result = arrow_data.append_columns(new_schema, new_columns);
        assert_result_error_with_message(
            result,
            "number of columns(2) must match number of fields(3)",
        );

        Ok(())
    }

    #[test]
    fn test_append_columns_empty_existing_data() -> KernelResult<()> {
        // Create empty ArrowEngineData with schema but no rows
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch = RecordBatch::try_new(
            initial_schema,
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        // Create empty new columns
        let new_columns = vec![ArrayData::try_new(
            ArrayType::new(DataType::STRING, true),
            Vec::<Option<String>>::new(),
        )?];
        let new_schema = schema_ref! { nullable "name": STRING };

        let result_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(result_data.as_ref())?;

        assert_eq!(result_batch.num_columns(), 2);
        assert_eq!(result_batch.num_rows(), 0);
        assert_eq!(result_batch.schema().field(0).name(), "id");
        assert_eq!(result_batch.schema().field(1).name(), "name");

        Ok(())
    }

    #[test]
    fn test_append_columns_empty_new_columns() -> KernelResult<()> {
        // Create ArrowEngineData with some data
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch =
            RecordBatch::try_new(initial_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))])?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        // Create empty schema and columns
        let new_columns = vec![];
        let new_schema = schema_ref! {};

        let result_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(result_data.as_ref())?;

        // Should be identical to original
        assert_eq!(result_batch.num_columns(), 1);
        assert_eq!(result_batch.num_rows(), 2);
        assert_eq!(result_batch.schema().field(0).name(), "id");

        Ok(())
    }

    #[test]
    fn test_append_columns_with_nulls() -> KernelResult<()> {
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch = RecordBatch::try_new(
            initial_schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        let new_columns = vec![
            ArrayData::try_new(
                ArrayType::new(DataType::STRING, true),
                vec![Some("Alice".to_string()), None, Some("Charlie".to_string())],
            )?,
            ArrayData::try_new(
                ArrayType::new(DataType::INTEGER, true),
                vec![Some(25), Some(30), None],
            )?,
        ];

        let new_schema = schema_ref! {
            nullable "name": STRING,
            nullable "age": INTEGER,
        };

        let result_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(result_data.as_ref())?;

        assert_eq!(result_batch.num_columns(), 3);
        assert_eq!(result_batch.num_rows(), 3);

        // Verify nullable columns work correctly
        assert!(!result_batch.schema().field(0).is_nullable());
        assert!(result_batch.schema().field(1).is_nullable());
        assert!(result_batch.schema().field(2).is_nullable());

        Ok(())
    }

    #[test]
    fn test_append_columns_various_data_types() -> KernelResult<()> {
        let initial_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let initial_batch =
            RecordBatch::try_new(initial_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))])?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        let new_columns = vec![
            ArrayData::try_new(
                ArrayType::new(DataType::LONG, false),
                vec![1000_i64, 2000_i64],
            )?,
            ArrayData::try_new(
                ArrayType::new(DataType::DOUBLE, true),
                vec![Some(3.87), Some(2.71)],
            )?,
            ArrayData::try_new(ArrayType::new(DataType::BOOLEAN, false), vec![true, false])?,
        ];

        let new_schema = schema_ref! {
            not_null "big_number": LONG,
            nullable "pi": DOUBLE,
            not_null "flag": BOOLEAN,
        };

        let result_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(result_data.as_ref())?;

        assert_eq!(result_batch.num_columns(), 4);
        assert_eq!(result_batch.num_rows(), 2);

        // Check data types
        let schema = result_batch.schema();
        assert_eq!(schema.field(0).data_type(), &ArrowDataType::Int32);
        assert_eq!(schema.field(1).data_type(), &ArrowDataType::Int64);
        assert_eq!(schema.field(2).data_type(), &ArrowDataType::Float64);
        assert_eq!(schema.field(3).data_type(), &ArrowDataType::Boolean);

        Ok(())
    }

    #[test]
    fn test_append_single_column() -> KernelResult<()> {
        let initial_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        let initial_batch = RecordBatch::try_new(
            initial_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some("Alice"),
                    Some("Bob"),
                    Some("Charlie"),
                ])),
            ],
        )?;
        let arrow_data = ArrowEngineData::new(initial_batch);

        // Append just one column
        let new_columns = vec![ArrayData::try_new(
            ArrayType::new(DataType::BOOLEAN, false),
            vec![true, false, true],
        )?];

        let new_schema = schema_ref! { not_null "active": BOOLEAN };

        let result_data = arrow_data.append_columns(new_schema, new_columns)?;
        let result_batch = extract_record_batch(result_data.as_ref())?;

        assert_eq!(result_batch.num_columns(), 3);
        assert_eq!(result_batch.num_rows(), 3);
        assert_eq!(result_batch.schema().field(2).name(), "active");

        Ok(())
    }

    #[test]
    fn test_binary_column_extraction() -> KernelResult<()> {
        // Create a RecordBatch with binary data
        let binary_data: Vec<Option<&[u8]>> = vec![
            Some(b"hello"),
            Some(b"world"),
            None,
            Some(b"\x00\x01\x02\x03"),
        ];
        let binary_array = BinaryArray::from(binary_data.clone());

        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "data",
            ArrowDataType::Binary,
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(binary_array)])?;
        let arrow_data = ArrowEngineData::new(batch);

        // Create a visitor to extract binary data
        struct BinaryVisitor {
            values: Vec<Option<Vec<u8>>>,
        }

        impl RowVisitor for BinaryVisitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![column_name!("data")]);
                static TYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| vec![DataType::BINARY]);
                (&NAMES, &TYPES)
            }

            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                assert_eq!(getters.len(), 1);
                let getter = getters[0];

                for i in 0..row_count {
                    self.values
                        .push(getter.get_binary(i, "data")?.map(|b| b.to_vec()));
                }
                Ok(())
            }
        }

        let mut visitor = BinaryVisitor { values: vec![] };
        arrow_data.visit_rows(&[column_name!("data")], &mut visitor)?;

        // Verify the extracted values
        assert_eq!(visitor.values.len(), 4);
        assert_eq!(visitor.values[0].as_deref(), Some(b"hello".as_ref()));
        assert_eq!(visitor.values[1].as_deref(), Some(b"world".as_ref()));
        assert_eq!(visitor.values[2], None);
        assert_eq!(
            visitor.values[3].as_deref(),
            Some(b"\x00\x01\x02\x03".as_ref())
        );

        Ok(())
    }

    #[test]
    fn test_binary_column_extraction_type_mismatch() -> KernelResult<()> {
        // Create a RecordBatch with Int32 data (not binary)
        let data: Vec<Option<i32>> = vec![Some(123)];
        let int_array = Int32Array::from(data);

        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "data",
            ArrowDataType::Int32,
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(int_array)])?;
        let arrow_data = ArrowEngineData::new(batch);

        // Create a visitor that tries to extract binary data from an int column
        struct BinaryVisitor {
            values: Vec<Option<Vec<u8>>>,
        }

        impl RowVisitor for BinaryVisitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![column_name!("data")]);
                static TYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| vec![DataType::BINARY]);
                (&NAMES, &TYPES)
            }

            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                assert_eq!(getters.len(), 1);
                let getter = getters[0];

                for i in 0..row_count {
                    self.values
                        .push(getter.get_binary(i, "data")?.map(|b| b.to_vec()));
                }
                Ok(())
            }
        }

        let mut visitor = BinaryVisitor { values: vec![] };
        let result = arrow_data.visit_rows(&[column_name!("data")], &mut visitor);

        // Verify that we get a type mismatch error
        assert_result_error_with_message(
            result,
            "Type mismatch on data: expected binary, got Int32",
        );

        Ok(())
    }

    #[test]
    fn test_column_ordering_independence() -> KernelResult<()> {
        // Schema: field_a, field_b, nested.x, nested.y
        let nested_fields = vec![
            ArrowField::new("x", ArrowDataType::Int32, false),
            ArrowField::new("y", ArrowDataType::Int32, false),
        ];
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("field_a", ArrowDataType::Int32, false),
                ArrowField::new("field_b", ArrowDataType::Int32, false),
                ArrowField::new(
                    "nested",
                    ArrowDataType::Struct(nested_fields.clone().into()),
                    false,
                ),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StructArray::try_new(
                    nested_fields.into(),
                    vec![
                        Arc::new(Int32Array::from(vec![100, 200])),
                        Arc::new(Int32Array::from(vec![1000, 2000])),
                    ],
                    None,
                )?),
            ],
        )?;

        // Column names requested in reverse order (not schema order)
        static REQUESTED_COLUMNS: LazyLock<Vec<ColumnName>> = LazyLock::new(|| {
            vec![
                column_name!("nested.y"),
                column_name!("field_b"),
                column_name!("nested.x"),
                column_name!("field_a"),
            ]
        });

        struct Visitor {
            values: Vec<(i32, i32, i32, i32)>,
        }
        impl RowVisitor for Visitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static TYPES: LazyLock<Vec<DataType>> =
                    LazyLock::new(|| vec![DataType::INTEGER; 4]);
                (&REQUESTED_COLUMNS, &TYPES)
            }

            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    self.values.push((
                        getters[0].get(i, "nested.y")?,
                        getters[1].get(i, "field_b")?,
                        getters[2].get(i, "nested.x")?,
                        getters[3].get(i, "field_a")?,
                    ));
                }
                Ok(())
            }
        }

        let mut visitor = Visitor { values: vec![] };
        ArrowEngineData::new(batch).visit_rows(&REQUESTED_COLUMNS, &mut visitor)?;

        // Verify values match requested order, not schema order
        assert_eq!(visitor.values, vec![(1000, 10, 100, 1), (2000, 20, 200, 2)]);
        Ok(())
    }

    #[test]
    fn test_visit_duplicate_column_error() -> KernelResult<()> {
        // Create batch with simple columns
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("field_a", ArrowDataType::Int32, false),
                ArrowField::new("field_a", ArrowDataType::Int32, false), // Duplicate column name
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )?;

        // Request the duplicate column
        static REQUESTED_COLUMNS: LazyLock<Vec<ColumnName>> =
            LazyLock::new(|| vec![column_name!("field_a")]);

        struct DummyVisitor;
        impl RowVisitor for DummyVisitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static TYPES: LazyLock<Vec<DataType>> = LazyLock::new(|| vec![DataType::INTEGER]);
                (&REQUESTED_COLUMNS, &TYPES)
            }
            fn visit<'a>(
                &mut self,
                _row_count: usize,
                _getters: &[&'a dyn crate::engine_data::GetData<'a>],
            ) -> KernelResult<()> {
                Ok(())
            }
        }

        let mut visitor = DummyVisitor;
        let result = ArrowEngineData::new(batch).visit_rows(&REQUESTED_COLUMNS, &mut visitor);

        assert_result_error_with_message(
            result,
            "Column field_a already has a getter - duplicate column?",
        );
        Ok(())
    }

    #[test]
    fn test_run_array_out_of_bounds_errors() -> KernelResult<()> {
        // Test that out of bounds errors include field name for all types
        let run_ends = Int64Array::from(vec![2]);

        // Test str
        let str_array =
            RunArray::<Int64Type>::try_new(&run_ends, &StringArray::from(vec!["test"]))?;
        let err_msg = str_array.get_str(2, "str_field").unwrap_err().to_string();
        assert!(err_msg.contains("out of bounds") && err_msg.contains("str_field"));

        // Test int
        let int_array = RunArray::<Int64Type>::try_new(&run_ends, &Int32Array::from(vec![42]))?;
        let err_msg = int_array.get_int(5, "int_field").unwrap_err().to_string();
        assert!(err_msg.contains("out of bounds") && err_msg.contains("int_field"));

        // Test long
        let long_array =
            RunArray::<Int64Type>::try_new(&run_ends, &Int64Array::from(vec![100i64]))?;
        let err_msg = long_array
            .get_long(3, "long_field")
            .unwrap_err()
            .to_string();
        assert!(err_msg.contains("out of bounds") && err_msg.contains("long_field"));

        // Test bool
        let bool_array =
            RunArray::<Int64Type>::try_new(&run_ends, &BooleanArray::from(vec![true]))?;
        let err_msg = bool_array
            .get_bool(2, "bool_field")
            .unwrap_err()
            .to_string();
        assert!(err_msg.contains("out of bounds") && err_msg.contains("bool_field"));

        // Test binary
        let binary_array = RunArray::<Int64Type>::try_new(
            &run_ends,
            &BinaryArray::from(vec![Some(b"data".as_ref())]),
        )?;
        let err_msg = binary_array
            .get_binary(4, "binary_field")
            .unwrap_err()
            .to_string();
        assert!(err_msg.contains("out of bounds") && err_msg.contains("binary_field"));

        Ok(())
    }

    #[test]
    fn test_run_array_extraction_via_visitor() -> KernelResult<()> {
        // Create RunArray columns with pattern: [val1, val1, null, null, val2]
        // Per Arrow spec: nulls are encoded as runs in the values child array
        let run_ends = Int64Array::from(vec![2, 4, 5]);
        let mk_field = |name, dt| {
            ArrowField::new(
                name,
                ArrowDataType::RunEndEncoded(
                    Arc::new(ArrowField::new("run_ends", ArrowDataType::Int64, false)),
                    Arc::new(ArrowField::new("values", dt, true)),
                ),
                true,
            )
        };

        let columns: Vec<Arc<dyn Array>> = vec![
            Arc::new(RunArray::<Int64Type>::try_new(
                &run_ends,
                &StringArray::from(vec![Some("a"), None, Some("b")]),
            )?),
            Arc::new(RunArray::<Int64Type>::try_new(
                &run_ends,
                &Int32Array::from(vec![Some(1), None, Some(2)]),
            )?),
            Arc::new(RunArray::<Int64Type>::try_new(
                &run_ends,
                &Int64Array::from(vec![Some(10i64), None, Some(20)]),
            )?),
            Arc::new(RunArray::<Int64Type>::try_new(
                &run_ends,
                &BooleanArray::from(vec![Some(true), None, Some(false)]),
            )?),
            Arc::new(RunArray::<Int64Type>::try_new(
                &run_ends,
                &BinaryArray::from(vec![Some(b"x".as_ref()), None, Some(b"y".as_ref())]),
            )?),
        ];

        let schema = Arc::new(ArrowSchema::new(vec![
            mk_field("s", ArrowDataType::Utf8),
            mk_field("i", ArrowDataType::Int32),
            mk_field("l", ArrowDataType::Int64),
            mk_field("b", ArrowDataType::Boolean),
            mk_field("bin", ArrowDataType::Binary),
        ]));

        let arrow_data = ArrowEngineData::new(RecordBatch::try_new(schema, columns)?);

        type Row = (
            Option<String>,
            Option<i32>,
            Option<i64>,
            Option<bool>,
            Option<Vec<u8>>,
        );

        struct TestVisitor {
            data: Vec<Row>,
        }

        impl RowVisitor for TestVisitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static COLUMNS: LazyLock<[ColumnName; 5]> = LazyLock::new(|| {
                    [
                        column_name!("s"),
                        column_name!("i"),
                        column_name!("l"),
                        column_name!("b"),
                        column_name!("bin"),
                    ]
                });
                static TYPES: &[DataType] = &[
                    DataType::STRING,
                    DataType::INTEGER,
                    DataType::LONG,
                    DataType::BOOLEAN,
                    DataType::BINARY,
                ];
                (&*COLUMNS, TYPES)
            }

            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    self.data.push((
                        getters[0].get_str(i, "s")?.map(|s| s.to_string()),
                        getters[1].get_int(i, "i")?,
                        getters[2].get_long(i, "l")?,
                        getters[3].get_bool(i, "b")?,
                        getters[4].get_binary(i, "bin")?.map(|b| b.to_vec()),
                    ));
                }
                Ok(())
            }
        }

        let mut visitor = TestVisitor { data: vec![] };
        visitor.visit_rows_of(&arrow_data)?;

        // Verify decompression including nulls: [val1, val1, null, null, val2]
        let expected = vec![
            (
                Some("a".into()),
                Some(1),
                Some(10),
                Some(true),
                Some(b"x".to_vec()),
            ),
            (
                Some("a".into()),
                Some(1),
                Some(10),
                Some(true),
                Some(b"x".to_vec()),
            ),
            (None, None, None, None, None),
            (None, None, None, None, None),
            (
                Some("b".into()),
                Some(2),
                Some(20),
                Some(false),
                Some(b"y".to_vec()),
            ),
        ];
        assert_eq!(visitor.data, expected);

        Ok(())
    }

    /// Helper to create a MapArray from key-value pairs for materialize tests
    fn create_map_array(entries: Vec<Vec<(&str, Option<&str>)>>) -> MapArray {
        let mut all_keys = vec![];
        let mut all_values = vec![];
        let mut offsets = vec![0i32];

        for entry_group in entries {
            for (key, value) in entry_group {
                all_keys.push(Some(key));
                all_values.push(value);
            }
            offsets.push(all_keys.len() as i32);
        }

        let keys_array =
            Arc::new(StringArray::from(all_keys)) as Arc<dyn crate::arrow::array::Array>;
        let values_array =
            Arc::new(StringArray::from(all_values)) as Arc<dyn crate::arrow::array::Array>;

        let entries_struct = StructArray::try_new(
            vec![
                Arc::new(ArrowField::new("keys", ArrowDataType::Utf8, false)),
                Arc::new(ArrowField::new("values", ArrowDataType::Utf8, true)),
            ]
            .into(),
            vec![keys_array, values_array],
            None,
        )
        .unwrap();

        let offsets_buffer = OffsetBuffer::new(offsets.into());
        MapArray::try_new(
            Arc::new(ArrowField::new_struct(
                "entries",
                vec![
                    Arc::new(ArrowField::new("keys", ArrowDataType::Utf8, false)),
                    Arc::new(ArrowField::new("values", ArrowDataType::Utf8, true)),
                ],
                false,
            )),
            offsets_buffer,
            entries_struct,
            None,
            false,
        )
        .unwrap()
    }

    /// Helper to construct a MapItem from a MapArray for a given row.
    fn map_item_from<'a>(map: &'a MapArray, row: usize) -> MapItem<'a> {
        let keys = super::as_string_accessor(map.keys().as_ref()).unwrap();
        let values = super::as_string_accessor(map.values().as_ref()).unwrap();
        let start = map.offsets()[row] as usize;
        let end = map.offsets()[row + 1] as usize;
        MapItem::new(keys, values, start..end)
    }

    #[test]
    fn test_materialize_matches_get() -> KernelResult<()> {
        // Create MapArray with various keys
        let map_array = create_map_array(vec![vec![
            ("key1", Some("value1")),
            ("key2", Some("value2")),
            ("key3", Some("value3")),
        ]]);

        let item = map_item_from(&map_array, 0);
        let materialized = item.materialize();

        // Verify that get(key) matches materialize()[key] for all keys
        for (key, value) in &materialized {
            let get_result = item.get(key);
            assert_eq!(get_result, Some(value.as_str()));
        }

        // Verify count matches
        assert_eq!(materialized.len(), 3);
        Ok(())
    }

    #[test]
    fn test_materialize_handles_nulls() -> KernelResult<()> {
        // Create MapArray with null values
        let map_array =
            create_map_array(vec![vec![("a", Some("1")), ("b", None), ("c", Some("3"))]]);

        let item = map_item_from(&map_array, 0);
        let result = item.materialize();

        // Null values should be excluded from materialized map
        assert_eq!(result.len(), 2);
        assert_eq!(result.get("a"), Some(&"1".to_string()));
        assert_eq!(result.get("b"), None);
        assert_eq!(result.get("c"), Some(&"3".to_string()));
        Ok(())
    }

    #[test]
    fn test_materialize_empty_map() -> KernelResult<()> {
        // Create MapArray with empty map
        let map_array = create_map_array(vec![vec![]]);

        let item = map_item_from(&map_array, 0);
        let result = item.materialize();

        assert_eq!(result.len(), 0);
        Ok(())
    }

    #[test]
    fn test_materialize_multiple_rows() -> KernelResult<()> {
        // Create MapArray with multiple rows
        let map_array = create_map_array(vec![
            vec![("a", Some("1")), ("b", Some("2"))],
            vec![("x", Some("10")), ("y", Some("20"))],
        ]);

        let item0 = map_item_from(&map_array, 0);
        let result0 = item0.materialize();
        assert_eq!(result0.len(), 2);
        assert_eq!(result0.get("a"), Some(&"1".to_string()));
        assert_eq!(result0.get("b"), Some(&"2".to_string()));

        let item1 = map_item_from(&map_array, 1);
        let result1 = item1.materialize();
        assert_eq!(result1.len(), 2);
        assert_eq!(result1.get("x"), Some(&"10".to_string()));
        assert_eq!(result1.get("y"), Some(&"20".to_string()));
        Ok(())
    }

    #[test]
    fn test_get_vs_materialize_consistency_with_duplicates() -> KernelResult<()> {
        // Test that materialize() handles duplicate keys correctly (last wins)
        // and that get() returns the same value as materialize() for duplicate keys
        let map_array = create_map_array(vec![vec![
            ("a", Some("1")),
            ("b", Some("2")),
            ("a", Some("3")), // Duplicate 'a' - should override first
            ("c", Some("4")),
            ("a", Some("5")), // Another duplicate 'a' - should be final value
        ]]);

        let item = map_item_from(&map_array, 0);
        let materialized = item.materialize();

        // Verify materialize() handles duplicates correctly (last wins)
        assert_eq!(materialized.len(), 3); // Only 3 unique keys
        assert_eq!(materialized.get("a"), Some(&"5".to_string())); // Last 'a' wins
        assert_eq!(materialized.get("b"), Some(&"2".to_string()));
        assert_eq!(materialized.get("c"), Some(&"4".to_string()));

        // Verify get() and materialize() return same values
        assert_eq!(item.get("a"), Some("5")); // Matches materialized
        assert_eq!(item.get("b"), Some("2"));
        assert_eq!(item.get("c"), Some("4"));

        Ok(())
    }

    #[test]
    fn test_materialize_null_map() -> KernelResult<()> {
        // Create MapArray with 3 elements: 2 entries in first, 1 entry in second (null), 1 entry in
        // third
        let keys_array = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"), // First element (2 entries)
            Some("c"), // Second element (1 entry, but element is null)
            Some("d"), // Third element (1 entry)
        ])) as Arc<dyn crate::arrow::array::Array>;

        let values_array = Arc::new(StringArray::from(vec![
            Some("1"),
            Some("2"), // First element values
            Some("3"), // Second element value (but element is null)
            Some("4"), // Third element value
        ])) as Arc<dyn crate::arrow::array::Array>;

        let entries_struct = StructArray::try_new(
            vec![
                Arc::new(ArrowField::new("keys", ArrowDataType::Utf8, false)),
                Arc::new(ArrowField::new("values", ArrowDataType::Utf8, true)),
            ]
            .into(),
            vec![keys_array, values_array],
            None,
        )
        .unwrap();

        // Offsets: [0, 2, 3, 4] - first has 2 entries, second has 1, third has 1
        let offsets_buffer = OffsetBuffer::new(vec![0i32, 2, 3, 4].into());

        // Create null buffer with second element (index 1) null
        let null_buffer = Some(crate::arrow::buffer::NullBuffer::from(vec![
            true, false, true,
        ]));

        let map_array = MapArray::try_new(
            Arc::new(ArrowField::new_struct(
                "entries",
                vec![
                    Arc::new(ArrowField::new("keys", ArrowDataType::Utf8, false)),
                    Arc::new(ArrowField::new("values", ArrowDataType::Utf8, true)),
                ],
                false,
            )),
            offsets_buffer,
            entries_struct,
            null_buffer,
            false,
        )
        .unwrap();

        // First element should have 2 entries
        let item0 = map_item_from(&map_array, 0);
        let result0 = item0.materialize();
        assert_eq!(result0.len(), 2);
        assert_eq!(result0.get("a"), Some(&"1".to_string()));
        assert_eq!(result0.get("b"), Some(&"2".to_string()));

        // Second element is null — GetData::get_map returns None for null elements
        let map_item_1: Option<MapItem<'_>> = map_array.get_map(1, "test")?;
        assert!(map_item_1.is_none());

        // Third element should have 1 entry
        let item2 = map_item_from(&map_array, 2);
        let result2 = item2.materialize();
        assert_eq!(result2.len(), 1);
        assert_eq!(result2.get("d"), Some(&"4".to_string()));

        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::primitive(
        Arc::new(Int32Array::from(vec![Some(1), None, Some(2), None])),
        [false, true, false, true]
    )]
    #[case::null(new_null_array(&ArrowDataType::Null, 4), [true; 4])]
    #[case::ree(
        Arc::new(RunArray::<Int64Type>::try_new(
            &Int64Array::from(vec![2, 4]),
            &Int32Array::from(vec![Some(1), None]),
        ).unwrap()),
        [false, false, true, true]
    )]
    fn test_is_null_logical_nulls(
        #[case] column: ArrayRef,
        #[case] expected: [bool; 4],
        #[values(0, 1, 4)] offset: usize,
        #[values(false, true)] nested: bool,
    ) -> KernelResult<()> {
        let (column, path, expected) = if nested {
            let parent = StructArray::try_new(
                vec![ArrowField::new("leaf", column.data_type().clone(), true)].into(),
                vec![column],
                Some(vec![false, true, false, true].into()),
            )?;
            (
                Arc::new(parent) as ArrayRef,
                ColumnName::new(["value", "leaf"]),
                expected,
            )
        } else {
            (column, column_name!("value"), expected)
        };
        let schema = ArrowSchema::new(vec![ArrowField::new(
            "value",
            column.data_type().clone(),
            true,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![column])?;
        let data = ArrowEngineData::new(batch.slice(offset, 4 - offset));
        assert_eq!(data.is_null(&path)?, expected[offset..]);
        Ok(())
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[case::struct_column(&["nested"], Ok([true, false, false, false]))]
    #[case::inner_struct(&["nested", "inner"], Ok([false, true, false, false]))]
    #[case::leaf(&["nested", "inner", "leaf"], Ok([false, false, true, false]))]
    #[case::literal_dot(&["a.b"], Ok([false, false, true, false]))]
    #[case::empty_path(&[], Err("path must not be empty"))]
    #[case::missing(&["missing"], Err("field missing not found"))]
    #[case::dot_is_not_separator(&["a", "b"], Err("field a not found"))]
    #[case::missing_below_null_outer(&["nested", "missing"], Err("field missing not found"))]
    #[case::missing_below_null_inner(
        &["nested", "inner", "missing"], Err("field missing not found")
    )]
    #[case::non_struct_below_null(
        &["nested", "inner", "leaf", "child"], Err("field leaf is not a struct")
    )]
    #[case::null_non_struct(&["a.b", "child"], Err("field a.b is not a struct"))]
    fn test_is_null_nested(
        #[case] path: &[&str],
        #[case] expected: Result<[bool; 4], &str>,
        #[values(0, 1, 4)] offset: usize,
    ) -> KernelResult<()> {
        let leaf: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(4)]));
        let inner = StructArray::try_new(
            vec![ArrowField::new("leaf", ArrowDataType::Int32, true)].into(),
            vec![Arc::clone(&leaf)],
            Some(vec![true, false, true, true].into()),
        )?;
        let nested = StructArray::try_new(
            vec![ArrowField::new("inner", inner.data_type().clone(), true)].into(),
            vec![Arc::new(inner)],
            Some(vec![false, true, true, true].into()),
        )?;
        let columns: Vec<ArrayRef> = vec![Arc::new(nested), leaf];
        let fields: Vec<_> = ["nested", "a.b"]
            .into_iter()
            .zip(&columns)
            .map(|(name, column)| ArrowField::new(name, column.data_type().clone(), true))
            .collect();
        let data = ArrowEngineData::new(
            RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)?
                .slice(offset, 4 - offset),
        );
        let result = data.is_null(&ColumnName::new(path.iter().copied()));
        match expected {
            Ok(expected) => assert_eq!(result?, expected[offset..]),
            Err(message) => assert_result_error_with_message(result, message),
        }
        Ok(())
    }

    fn make_nested_batch() -> ArrowEngineData {
        let inner = ArrowField::new(
            "inner",
            ArrowDataType::Struct(vec![ArrowField::new("leaf", ArrowDataType::Int32, true)].into()),
            true,
        );
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("top", ArrowDataType::Utf8, true),
            ArrowField::new("nested", ArrowDataType::Struct(vec![inner].into()), true),
        ]));
        ArrowEngineData::new(RecordBatch::new_empty(schema))
    }

    #[rstest::rstest]
    #[case::top_level_present(["top"].as_slice(), true)]
    #[case::top_level_absent(["missing"].as_slice(), false)]
    #[case::nested_present(["nested", "inner"].as_slice(), true)]
    #[case::deeply_nested_present(["nested", "inner", "leaf"].as_slice(), true)]
    #[case::deeply_nested_absent(["nested", "inner", "nope"].as_slice(), false)]
    // "top" is Utf8, not a struct -- cannot descend further
    #[case::non_struct_intermediate(["top", "child"].as_slice(), false)]
    fn has_field(#[case] path: &[&str], #[case] expected: bool) {
        let data = make_nested_batch();
        assert_eq!(
            data.has_field(&ColumnName::new(path.iter().copied())),
            expected
        );
    }

    /// visit_rows must accept all Arrow string representations (Utf8/StringArray,
    /// LargeUtf8/LargeStringArray, Utf8View/StringViewArray) when the visitor declares
    /// DataType::STRING.
    #[rstest]
    #[case::utf8(Arc::new(StringArray::from(vec![Some("alice"), None, Some("charlie")])) as ArrayRef)]
    #[case::large_utf8(Arc::new(LargeStringArray::from(vec![Some("alice"), None, Some("charlie")])) as ArrayRef)]
    #[case::utf8_view(Arc::new(StringViewArray::from(vec![Some("alice"), None, Some("charlie")])) as ArrayRef)]
    fn test_visit_rows_string_types(#[case] values: ArrayRef) -> KernelResult<()> {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "name",
                values.data_type().clone(),
                true,
            )])),
            vec![values],
        )?;
        let arrow_data = ArrowEngineData::new(batch);

        struct Visitor {
            values: Vec<Option<String>>,
        }
        impl RowVisitor for Visitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![column_name!("name")]);
                static TYPES: &[DataType] = &[DataType::STRING];
                (&NAMES, TYPES)
            }
            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    self.values
                        .push(getters[0].get_str(i, "name")?.map(|s| s.to_string()));
                }
                Ok(())
            }
        }

        let mut visitor = Visitor { values: vec![] };
        arrow_data.visit_rows(&[column_name!("name")], &mut visitor)?;
        assert_eq!(
            visitor.values,
            vec![Some("alice".into()), None, Some("charlie".into())]
        );
        Ok(())
    }

    /// visit_rows must accept LargeBinary columns when the visitor declares DataType::BINARY.
    #[test]
    fn test_visit_rows_large_binary() -> KernelResult<()> {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "data",
                ArrowDataType::LargeBinary,
                true,
            )])),
            vec![Arc::new(LargeBinaryArray::from(vec![
                Some(b"hello" as &[u8]),
                None,
                Some(b"\x00\x01"),
            ]))],
        )?;
        let arrow_data = ArrowEngineData::new(batch);

        struct Visitor {
            values: Vec<Option<Vec<u8>>>,
        }
        impl RowVisitor for Visitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![column_name!("data")]);
                static TYPES: &[DataType] = &[DataType::BINARY];
                (&NAMES, TYPES)
            }
            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    self.values
                        .push(getters[0].get_binary(i, "data")?.map(|b| b.to_vec()));
                }
                Ok(())
            }
        }

        let mut visitor = Visitor { values: vec![] };
        arrow_data.visit_rows(&[column_name!("data")], &mut visitor)?;
        assert_eq!(
            visitor.values,
            vec![Some(b"hello".to_vec()), None, Some(b"\x00\x01".to_vec())]
        );
        Ok(())
    }

    /// visit_rows must accept ListView columns when the visitor declares a DataType::Array.
    #[test]
    fn test_visit_rows_list_view() -> KernelResult<()> {
        // Build a ListViewArray with string values: [["a", "b"], ["c"]]
        let values = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
        let field = Arc::new(ArrowField::new("item", ArrowDataType::Utf8, false));
        let offsets = ScalarBuffer::from(vec![0i32, 2]);
        let sizes = ScalarBuffer::from(vec![2i32, 1]);
        let list_view = ListViewArray::new(field.clone(), offsets, sizes, values, None);

        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "tags",
                list_view.data_type().clone(),
                false,
            )])),
            vec![Arc::new(list_view)],
        )?;
        let arrow_data = ArrowEngineData::new(batch);

        struct Visitor {
            values: Vec<Vec<String>>,
        }
        impl RowVisitor for Visitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![column_name!("tags")]);
                static TYPES: LazyLock<Vec<DataType>> =
                    LazyLock::new(|| vec![ArrayType::new(DataType::STRING, false).into()]);
                (&NAMES, &TYPES)
            }
            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    let list: ListItem<'_> = getters[0].get(i, "tags")?;
                    self.values.push(list.materialize());
                }
                Ok(())
            }
        }

        let mut visitor = Visitor { values: vec![] };
        arrow_data.visit_rows(&[column_name!("tags")], &mut visitor)?;
        assert_eq!(
            visitor.values,
            vec![
                vec!["a".to_string(), "b".to_string()],
                vec!["c".to_string()]
            ]
        );
        Ok(())
    }

    #[test]
    fn test_visit_rows_string_list() -> KernelResult<()> {
        // [["a", "b"], ["c"]] as a plain List<Utf8>.
        let values = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
        let field = Arc::new(ArrowField::new("item", ArrowDataType::Utf8, false));
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3]));
        let list = ListArray::new(field, offsets, values, None);

        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "tags",
                list.data_type().clone(),
                false,
            )])),
            vec![Arc::new(list)],
        )?;
        let arrow_data = ArrowEngineData::new(batch);

        struct Visitor {
            values: Vec<Vec<String>>,
        }
        impl RowVisitor for Visitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NAMES: LazyLock<Vec<ColumnName>> =
                    LazyLock::new(|| vec![ColumnName::new(["tags"])]);
                static TYPES: LazyLock<Vec<DataType>> =
                    LazyLock::new(|| vec![ArrayType::new(DataType::STRING, false).into()]);
                (&NAMES, &TYPES)
            }
            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    let list: ListItem<'_> = getters[0].get(i, "tags")?;
                    self.values.push(list.materialize());
                }
                Ok(())
            }
        }

        let mut visitor = Visitor { values: vec![] };
        arrow_data.visit_rows(&[ColumnName::new(["tags"])], &mut visitor)?;
        assert_eq!(
            visitor.values,
            vec![
                vec!["a".to_string(), "b".to_string()],
                vec!["c".to_string()]
            ]
        );
        Ok(())
    }

    /// Outer visitor that collects each row's element `n`s via the struct-list getter. The declared
    /// element type is a parameter so a test can mis-declare it.
    #[derive(Default)]
    struct StructListVisitor {
        per_row: Vec<Vec<Option<i32>>>,
    }

    impl RowVisitor for StructListVisitor {
        fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
            static NT: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
                let element = schema! { not_null "n": INTEGER };
                (
                    vec![ColumnName::new(["items"])],
                    vec![ArrayType::new(element, false).into()],
                )
                    .into()
            });
            NT.as_ref()
        }
        fn visit<'a>(
            &mut self,
            row_count: usize,
            getters: &[&'a dyn GetData<'a>],
        ) -> KernelResult<()> {
            for i in 0..row_count {
                let mut inner = CollectNVisitor::default();
                getters[0]
                    .get_struct_list(i, "items")?
                    .expect("non-null struct list")
                    .visit_with(&mut inner)?;
                self.per_row.push(inner.values);
            }
            Ok(())
        }
    }

    /// Wrap a single `items` column in an `ArrowEngineData`.
    fn engine_data_with_items(items: ArrayRef) -> KernelResult<ArrowEngineData> {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "items",
                items.data_type().clone(),
                false,
            )])),
            vec![items],
        )?;
        Ok(ArrowEngineData::new(batch))
    }

    /// Every list encoding must route through the struct-list branch of `extract_leaf_column` and
    /// resolve the same element ranges, including the view flavors whose rows are laid out back to
    /// front and separated only by their sizes buffer.
    #[rstest]
    fn test_visit_rows_struct_list_all_flavors(
        #[values(
            ListFlavor::List,
            ListFlavor::LargeList,
            ListFlavor::ListView,
            ListFlavor::LargeListView
        )]
        flavor: ListFlavor,
    ) -> KernelResult<()> {
        let items = struct_list_fixture_as(&[&[1, 2], &[3]], flavor);
        let arrow_data = engine_data_with_items(items)?;

        let mut visitor = StructListVisitor::default();
        arrow_data.visit_rows(&[ColumnName::new(["items"])], &mut visitor)?;
        assert_eq!(visitor.per_row, vec![vec![Some(1), Some(2)], vec![Some(3)]]);
        Ok(())
    }

    /// An `array<struct>` declaring nullable elements is rejected when getters are extracted, where
    /// the offending column can still be named.
    #[test]
    fn test_visit_rows_struct_list_nullable_elements_rejected() -> KernelResult<()> {
        let arrow_data =
            engine_data_with_items(struct_list_fixture_as(&[&[1, 2]], ListFlavor::List))?;

        struct NullableElementVisitor;
        impl RowVisitor for NullableElementVisitor {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NT: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
                    let element = schema! { not_null "n": INTEGER };
                    (
                        vec![ColumnName::new(["items"])],
                        // contains_null = true
                        vec![ArrayType::new(element, true).into()],
                    )
                        .into()
                });
                NT.as_ref()
            }
            fn visit<'a>(&mut self, _: usize, _: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
                panic!("visit must not be reached");
            }
        }

        let err = arrow_data
            .visit_rows(&[ColumnName::new(["items"])], &mut NullableElementVisitor)
            .expect_err("nullable elements are not visitable");
        assert!(err.to_string().contains("nullable elements"), "{err}");
        Ok(())
    }

    /// Collects one int leaf, declaring whatever columns and types it is constructed with so a test
    /// can deliberately request an absent or mistyped element field.
    struct LeafCollector {
        declared: &'static LazyLock<ColumnNamesAndTypes>,
        collected: Vec<Option<i32>>,
    }

    impl RowVisitor for LeafCollector {
        fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
            self.declared.as_ref()
        }
        fn visit<'a>(
            &mut self,
            row_count: usize,
            getters: &[&'a dyn GetData<'a>],
        ) -> KernelResult<()> {
            for i in 0..row_count {
                self.collected.push(getters[0].get_int(i, "leaf")?);
            }
            Ok(())
        }
    }

    fn nt(name: ColumnName, data_type: DataType) -> ColumnNamesAndTypes {
        (vec![name], vec![data_type]).into()
    }

    static NESTED_ELEMENT_PATH: LazyLock<ColumnNamesAndTypes> =
        LazyLock::new(|| nt(ColumnName::new(["inner", "deep"]), DataType::INTEGER));
    static ABSENT_ELEMENT_COLUMN: LazyLock<ColumnNamesAndTypes> =
        LazyLock::new(|| nt(ColumnName::new(["nope"]), DataType::INTEGER));
    static MISTYPED_ELEMENT_COLUMN: LazyLock<ColumnNamesAndTypes> =
        LazyLock::new(|| nt(ColumnName::new(["n"]), DataType::STRING));

    /// A nested visitor's columns resolve against the element struct's schema, not the outer row's,
    /// so a multi-segment element path must resolve while an absent or mistyped one must error.
    #[rstest]
    #[case::nested_path(&NESTED_ELEMENT_PATH, None)]
    #[case::absent_column(&ABSENT_ELEMENT_COLUMN, Some("nope"))]
    #[case::type_mismatch(&MISTYPED_ELEMENT_COLUMN, Some("n"))]
    fn test_struct_list_element_schema_resolution(
        #[case] declared: &'static LazyLock<ColumnNamesAndTypes>,
        #[case] expect_err_containing: Option<&str>,
    ) -> KernelResult<()> {
        // Elements are `struct<n: int, inner: struct<deep: int>>`, so a multi-segment element path
        // has something to resolve against.
        let deep = Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef;
        let inner = Arc::new(StructArray::from(vec![(
            Arc::new(ArrowField::new("deep", ArrowDataType::Int32, false)),
            deep,
        )])) as ArrayRef;
        let elements = StructArray::from(vec![
            (
                Arc::new(ArrowField::new("n", ArrowDataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            ),
            (
                Arc::new(ArrowField::new("inner", inner.data_type().clone(), false)),
                inner,
            ),
        ]);

        // Wrap the element structs in a single-row list so they are visited via the public
        // `get_struct_list` -> `visit_with` path, which exposes no offsets.
        let element_field = Arc::new(ArrowField::new("item", elements.data_type().clone(), false));
        let list = ListArray::new(
            element_field,
            OffsetBuffer::from_lengths([elements.len()]),
            Arc::new(elements),
            None,
        );

        let mut visitor = LeafCollector {
            declared,
            collected: vec![],
        };
        let result = list
            .get_struct_list(0, "elements")?
            .expect("present struct list")
            .visit_with(&mut visitor);
        match expect_err_containing {
            None => {
                result?;
                assert_eq!(visitor.collected, vec![Some(10), Some(20)]);
            }
            Some(needle) => {
                let err = result.expect_err("element schema resolution must fail");
                assert!(err.to_string().contains(needle), "{err}");
            }
        }
        Ok(())
    }

    #[test]
    fn test_apply_selection_vector_shorter_than_data_keeps_trailing_rows() -> KernelResult<()> {
        let data = string_array_to_engine_data(StringArray::from(vec!["a", "b", "c"]));
        let filtered = data.apply_selection_vector(vec![false])?;
        let batch = extract_record_batch(filtered.as_ref())?;
        let column = batch.column(0).as_string::<i32>();
        let values: Vec<_> = column.iter().flatten().collect();
        assert_eq!(values, ["b", "c"]);
        Ok(())
    }

    #[rstest]
    #[case::empty(vec![])]
    #[case::shorter_all_true(vec![true])]
    #[case::all_true(vec![true, true, true])]
    fn test_apply_selection_vector_selecting_all_rows_returns_data_unfiltered(
        #[case] selection_vector: Vec<bool>,
    ) -> KernelResult<()> {
        let data = string_array_to_engine_data(StringArray::from(vec!["a", "b", "c"]));
        let column = extract_record_batch(data.as_ref())?.column(0).clone();
        let filtered = data.apply_selection_vector(selection_vector)?;
        let batch = extract_record_batch(filtered.as_ref())?;
        assert_eq!(batch.num_rows(), 3);
        assert!(Arc::ptr_eq(batch.column(0), &column));
        Ok(())
    }

    #[test]
    fn test_apply_selection_vector_longer_than_data_returns_error() {
        let data = string_array_to_engine_data(StringArray::from(vec!["a", "b"]));
        let result = data.apply_selection_vector(vec![true, true, true]);
        assert_result_error_with_message(result, "Selection vector is larger than data length");
    }
}

#[cfg(test)]
mod dictionary_tests {
    use std::sync::{Arc, LazyLock};

    use rstest::rstest;

    use super::ArrowEngineData;
    use crate::arrow::array::types::{Int8Type, Int32Type, UInt16Type};
    use crate::arrow::array::{
        Array, ArrayRef, DictionaryArray, Int32Array, ListArray, MapArray, RecordBatch,
        StringArray, StructArray,
    };
    use crate::arrow::buffer::OffsetBuffer;
    use crate::arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Fields};
    use crate::engine::arrow_utils::to_json_bytes;
    use crate::engine_data::{FilteredEngineData, GetData, RowVisitor};
    use crate::schema::{ArrayType, ColumnName, ColumnNamesAndTypes, DataType, MapType};
    use crate::{EngineData, KernelResult};

    /// Collects a string column `s`, a string-to-string map `m` (key `k`, and every non-null
    /// entry), and a string list `l`.
    #[derive(Default)]
    struct Collect {
        strings: Vec<Option<String>>,
        map_k: Vec<Option<String>>,
        maps: Vec<Option<Vec<(String, String)>>>,
        lists: Vec<Option<Vec<String>>>,
    }

    impl RowVisitor for Collect {
        fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
            static NT: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
                (
                    vec![
                        ColumnName::new(["s"]),
                        ColumnName::new(["m"]),
                        ColumnName::new(["l"]),
                    ],
                    vec![
                        DataType::STRING,
                        MapType::new(DataType::STRING, DataType::STRING, true).into(),
                        ArrayType::new(DataType::STRING, true).into(),
                    ],
                )
                    .into()
            });
            NT.as_ref()
        }

        fn visit<'a>(
            &mut self,
            row_count: usize,
            getters: &[&'a dyn GetData<'a>],
        ) -> KernelResult<()> {
            for i in 0..row_count {
                self.strings
                    .push(getters[0].get_str(i, "s")?.map(str::to_string));
                let map = getters[1].get_map(i, "m")?;
                self.map_k
                    .push(map.as_ref().and_then(|m| m.get("k")).map(str::to_string));
                self.maps.push(map.map(|m| {
                    let mut entries: Vec<_> = m.materialize().into_iter().collect();
                    entries.sort();
                    entries
                }));
                self.lists
                    .push(getters[2].get_list(i, "l")?.map(|l| l.materialize()));
            }
            Ok(())
        }
    }

    fn dictionary(keys: Vec<Option<i32>>, values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(values)),
            )
            .unwrap(),
        )
    }

    /// Three rows over two-entry dictionaries: row 0 `a`, row 1 `a` again, row 2 null. The map's
    /// keys and values and the list's elements are dictionaries too.
    fn batch() -> RecordBatch {
        let strings = dictionary(vec![Some(0), Some(0), None], vec![Some("a"), Some("b")]);

        // Map rows: {k: v1, x: null}, {k: v1}, {}.
        let keys = dictionary(vec![Some(0), Some(1), Some(0)], vec![Some("k"), Some("x")]);
        let values = dictionary(
            vec![Some(0), None, Some(0)],
            vec![Some("v1"), Some("unused")],
        );
        let entry_fields = Fields::from(vec![
            ArrowField::new("key", keys.data_type().clone(), false),
            ArrowField::new("value", values.data_type().clone(), true),
        ]);
        let entries = StructArray::new(entry_fields.clone(), vec![keys, values], None);
        let map = MapArray::new(
            Arc::new(ArrowField::new(
                "entries",
                ArrowDataType::Struct(entry_fields),
                false,
            )),
            OffsetBuffer::new(vec![0, 2, 3, 3].into()),
            entries,
            None,
            false,
        );

        // List rows: [p, q], [p], [].
        let elements = dictionary(vec![Some(0), Some(1), Some(0)], vec![Some("p"), Some("q")]);
        let list = ListArray::new(
            Arc::new(ArrowField::new("item", elements.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 2, 3, 3].into()),
            elements,
            None,
        );

        RecordBatch::try_from_iter([
            ("s", strings),
            ("m", Arc::new(map) as ArrayRef),
            ("l", Arc::new(list) as ArrayRef),
        ])
        .unwrap()
    }

    #[test]
    fn visitor_reads_dictionary_strings_maps_and_lists() {
        let data = ArrowEngineData::new(batch());
        let mut visitor = Collect::default();
        visitor.visit_rows_of(&data).unwrap();

        assert_eq!(visitor.strings, [Some("a".into()), Some("a".into()), None]);
        assert_eq!(visitor.map_k, [Some("v1".into()), Some("v1".into()), None]);
        let entry = |k: &str, v: &str| (k.to_string(), v.to_string());
        assert_eq!(
            visitor.maps,
            [
                Some(vec![entry("k", "v1")]),
                Some(vec![entry("k", "v1")]),
                Some(vec![])
            ]
        );
        assert_eq!(
            visitor.lists,
            [
                Some(vec!["p".into(), "q".into()]),
                Some(vec!["p".into()]),
                Some(vec![])
            ]
        );
    }

    #[test]
    fn dictionary_value_is_borrowed_from_the_dictionary() {
        let batch = batch();
        let column = batch.column(0);
        let dictionary = column
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        let first = dictionary.get_str(0, "s").unwrap().unwrap();
        let second = dictionary.get_str(1, "s").unwrap().unwrap();
        // Both rows resolve to the same bytes in the dictionary's value buffer.
        assert_eq!(first.as_ptr(), second.as_ptr());
    }

    #[rstest]
    #[case::int8(Arc::new(DictionaryArray::<Int8Type>::try_new(
        vec![Some(1), None].into(),
        Arc::new(StringArray::from(vec!["x", "y"])),
    ).unwrap()) as ArrayRef)]
    #[case::uint16(Arc::new(DictionaryArray::<UInt16Type>::try_new(
        vec![Some(1), None].into(),
        Arc::new(StringArray::from(vec!["x", "y"])),
    ).unwrap()) as ArrayRef)]
    #[case::null_dictionary_value(dictionary(vec![Some(0), Some(1)], vec![Some("y"), None]))]
    fn visitor_reads_any_integer_key_type(#[case] column: ArrayRef) {
        struct One(Vec<Option<String>>);
        impl RowVisitor for One {
            fn selected_column_names_and_types(
                &self,
            ) -> (&'static [ColumnName], &'static [DataType]) {
                static NT: LazyLock<ColumnNamesAndTypes> =
                    LazyLock::new(|| (vec![ColumnName::new(["s"])], vec![DataType::STRING]).into());
                NT.as_ref()
            }
            fn visit<'a>(
                &mut self,
                row_count: usize,
                getters: &[&'a dyn GetData<'a>],
            ) -> KernelResult<()> {
                for i in 0..row_count {
                    self.0.push(getters[0].get_str(i, "s")?.map(str::to_string));
                }
                Ok(())
            }
        }
        let batch = RecordBatch::try_from_iter([("s", column)]).unwrap();
        let mut visitor = One(vec![]);
        visitor.visit_rows_of(&ArrowEngineData::new(batch)).unwrap();
        assert_eq!(visitor.0, [Some("y".into()), None]);
    }

    #[test]
    fn dictionary_of_non_strings_is_not_a_string_column() {
        let ints = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0]),
                Arc::new(Int32Array::from(vec![7])),
            )
            .unwrap(),
        ) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("s", ints)]).unwrap();
        let mut visitor = Collect::default();
        let result = visitor.visit_rows_of(&ArrowEngineData::new(batch));
        assert!(result.is_err());
    }

    #[test]
    fn json_writer_writes_dictionary_columns_as_their_values() {
        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch()));
        let bytes = to_json_bytes(std::iter::once(Ok(
            FilteredEngineData::with_all_rows_selected(data),
        )))
        .unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines[0]["s"], "a");
        assert_eq!(lines[0]["m"]["k"], "v1");
        assert_eq!(lines[0]["l"], serde_json::json!(["p", "q"]));
        assert_eq!(lines[1]["s"], "a");
    }
}
