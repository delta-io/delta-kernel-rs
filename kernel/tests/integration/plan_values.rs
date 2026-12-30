//! Typed plan result conversion through the existing row visitor interface.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, LazyLock};

use delta_kernel::arrow::array::{
    Array, ArrayRef, Int32Array, ListArray, MapBuilder, MapFieldNames, RecordBatch, StringArray,
    StringBuilder, new_null_array,
};
use delta_kernel::arrow::buffer::{NullBuffer, OffsetBuffer};
use delta_kernel::arrow::datatypes::{DataType as ArrowDataType, Field};
use delta_kernel::delta_kernel_derive::{
    IntoStructData, ToSchema as DeriveToSchema, TryFromStructData,
};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{StructData, TryFromStructRows};
use delta_kernel::plans::Operation;
use delta_kernel::plans::ir::nodes::Values;
use delta_kernel::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref,
    schema,
};
use delta_kernel::{
    EngineData, KernelError, KernelResult, PlanBuilder, PlanExecutor, PlanExecutorExt, PlanResult,
};
use rstest::rstest;
use test_utils::{IntoArray, assert_result_error_with_message, generate_batch};

macro_rules! result_row {
    ($(#[$attr:meta])* $vis:vis struct $name:ident { $($fields:tt)* }) => {
        #[derive(Clone, Debug, PartialEq, IntoStructData, DeriveToSchema, TryFromStructData)]
        $(#[$attr])*
        $vis struct $name { $($fields)* }
    };
}

mod nested;
mod variants;

result_row! { struct TestRow { id: i32, label: Option<String> } }
result_row! { #[derive(Default)] struct PrimitiveRow {
    boolean: Option<bool>, byte: Option<i8>, short: Option<i16>, long: Option<i64>,
    float: Option<f32>, double: Option<f64>, binary: Option<bytes::Bytes>,
} }
result_row! { struct Containers {
    tags: Option<Vec<String>>, attrs: Option<HashMap<String, String>>,
} }
result_row! { struct IntegerList { value: Vec<i32> } }
result_row! { struct NestedStruct { value: Option<TestRow> } }
result_row! { struct NestedEmptyStruct { nested: nested::EmptyRow } }
result_row! { struct NestedList { value: Vec<Vec<String>> } }
result_row! { struct NestedMap { value: HashMap<String, TestRow> } }
result_row! { struct NullableList { value: Vec<Option<String>> } }
result_row! { struct NullableMap { value: HashMap<String, Option<String>> } }
result_row! { struct StringList { tags: Vec<String> } }

#[derive(Debug, PartialEq)]
struct CustomRow {
    adjusted_id: i32,
}

impl ToSchema for CustomRow {
    fn schema_ref() -> &'static SchemaRef {
        static SCHEMA_INFO: LazyLock<SchemaRef> = lazy_schema_ref! { not_null "id": INTEGER };
        &SCHEMA_INFO
    }

    fn leaf_columns() -> &'static ColumnNamesAndTypes {
        static LEAF_COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| CustomRow::schema_ref().leaves(None));
        &LEAF_COLUMNS
    }
}

impl TryFrom<StructData> for CustomRow {
    type Error = KernelError;

    fn try_from(value: StructData) -> KernelResult<Self> {
        let id = i32::try_from(value.values()[0].clone())?;
        if id < 0 {
            return Err(KernelError::generic("decoder rejected row"));
        }
        Ok(Self {
            adjusted_id: id + 100,
        })
    }
}

#[derive(Debug, PartialEq, DeriveToSchema, TryFromStructData)]
struct SeparatelyDerivedRow {
    id: i32,
}

#[rstest]
#[case::separate_derives(SeparatelyDerivedRow { id: 7 })]
#[case::existing_schema_and_decoder(CustomRow { adjusted_id: 107 })]
fn wrappers_need_only_schema_and_struct_decoder<T>(
    #[case] expected: T,
    #[values(false, true)] singleton: bool,
) -> KernelResult<()>
where
    T: ToSchema + TryFrom<StructData, Error = KernelError> + Debug + PartialEq,
{
    let batch = generate_batch([("id", vec![7].into_arrow_array())])?;
    assert_eq!(
        execute_rows::<Option<T>>(vec![Ok(batch.clone())])?.as_ref(),
        Some(&expected)
    );
    assert_eq!(
        convert_rows::<T>(vec![Ok(batch)], singleton)?,
        vec![expected]
    );
    Ok(())
}

fn data(batches: Vec<KernelResult<RecordBatch>>) -> PlanResult {
    PlanResult::Data(Box::new(batches.into_iter().map(|batch| {
        batch.map(|batch| Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>)
    })))
}

struct ResultExecutor {
    result: std::sync::Mutex<Option<PlanResult>>,
}

impl PlanExecutor for ResultExecutor {
    fn execute_op(&self, _: Operation) -> KernelResult<PlanResult> {
        Ok(self.result.lock().unwrap().take().unwrap())
    }
}

fn execute_rows<T: TryFromStructRows>(batches: Vec<KernelResult<RecordBatch>>) -> KernelResult<T> {
    execute_result(data(batches), <T::Row as ToSchema>::schema_ref())
}

fn execute_result<T: TryFromStructRows>(result: PlanResult, schema: &SchemaRef) -> KernelResult<T> {
    let plan = PlanBuilder::values(schema.clone(), vec![])?.build()?;
    ResultExecutor {
        result: std::sync::Mutex::new(Some(result)),
    }
    .execute_plan_into(plan)
}

fn empty_batch<T: delta_kernel::schema::ToSchema>() -> KernelResult<RecordBatch> {
    let schema = (&T::to_schema()).try_into_arrow()?;
    Ok(RecordBatch::new_empty(Arc::new(schema)))
}

fn row_batch(ids: Vec<Option<i32>>) -> RecordBatch {
    let labels = vec![None::<&str>; ids.len()];
    RecordBatch::try_from_iter_with_nullable([
        ("id", Arc::new(Int32Array::from(ids)) as ArrayRef, false),
        (
            "label",
            Arc::new(StringArray::from(labels)) as ArrayRef,
            true,
        ),
    ])
    .unwrap()
}

fn convert_rows<T>(batches: Vec<KernelResult<RecordBatch>>, singleton: bool) -> KernelResult<Vec<T>>
where
    T: ToSchema + TryFrom<StructData, Error = KernelError>,
{
    if singleton {
        execute_rows::<T>(batches).map(|row| vec![row])
    } else {
        execute_rows(batches)
    }
}

fn singleton<T>(rows: Vec<T>) -> Option<T> {
    let [row]: [T; 1] = rows.try_into().ok()?;
    Some(row)
}

fn optional<T>(mut rows: Vec<T>) -> Option<Option<T>> {
    (rows.len() <= 1).then(|| rows.pop())
}

#[rstest]
#[case::required(singleton::<TestRow>, "exactly one row")]
#[case::optional(optional::<TestRow>, "at most one row")]
#[case::vector(Some::<Vec<TestRow>>, "")]
fn results_preserve_batch_order_and_enforce_cardinality<T>(
    #[case] expected: fn(Vec<TestRow>) -> Option<T>,
    #[case] count_error: &str,
    #[values(vec![], vec![0], vec![1], vec![2], vec![0, 1, 0, 1])] counts: Vec<usize>,
) -> KernelResult<()>
where
    T: TryFromStructRows + Debug + PartialEq,
{
    let count = counts.iter().sum::<usize>();
    let rows = (0..count as i32)
        .map(|id| TestRow { id, label: None })
        .collect();
    let mut ids = (0..count as i32).map(Some);
    let batches = counts
        .into_iter()
        .map(|count| Ok(row_batch(ids.by_ref().take(count).collect())))
        .collect();
    let actual = execute_rows::<T>(batches);
    match expected(rows) {
        Some(expected) => assert_eq!(actual?, expected),
        None => {
            let error = actual.unwrap_err();
            assert!(matches!(
                error.without_backtrace(),
                KernelError::ScalarConversion(_)
            ));
            assert!(error.to_string().contains(&format!(
                "expected {count_error}, found {} rows",
                if count == 0 { "0" } else { "at least 2" }
            )));
        }
    }
    Ok(())
}

#[rstest]
#[case::required(|r| execute_rows::<CustomRow>(r).map(drop))]
#[case::optional(|r| execute_rows::<Option<CustomRow>>(r).map(drop))]
#[case::vector(|r| execute_rows::<Vec<CustomRow>>(r).map(drop))]
fn custom_decoder_errors_stop_collection(
    #[case] decode: fn(Vec<KernelResult<RecordBatch>>) -> KernelResult<()>,
    #[values(1, 2)] count: usize,
    #[values(false, true)] split: bool,
    #[values(false, true)] valid_first: bool,
    #[values(false, true)] invalid_later: bool,
) -> KernelResult<()> {
    let mut ids = vec![Some(-1); count];
    if valid_first {
        ids.insert(0, Some(1));
    }
    if invalid_later {
        ids.push(None);
    }
    let batches = if split {
        ids.into_iter().map(|id| vec![id]).collect()
    } else {
        vec![ids]
    }
    .into_iter()
    .map(|ids| {
        Ok(generate_batch([(
            "id",
            Arc::new(Int32Array::from(ids)) as ArrayRef,
        )])?)
    })
    .collect();
    let error = decode(batches).unwrap_err();
    assert!(
        matches!(error.without_backtrace(), KernelError::Generic(message) if message == "decoder rejected row"),
        "{error:?}"
    );
    Ok(())
}

#[rstest]
#[case::flat(vec![TestRow { id: 4, label: Some("four".to_owned()) }, TestRow { id: 5, label: None }])]
#[case::primitives(vec![
    PrimitiveRow {
        boolean: Some(false), byte: Some(i8::MIN), short: Some(i16::MIN),
        long: Some(i64::MIN), float: Some(-1.25), double: Some(-1.25),
        binary: Some(bytes::Bytes::from_static(b"\0\xff")),
    },
    PrimitiveRow {
        boolean: Some(true), byte: Some(i8::MAX), short: Some(i16::MAX),
        long: Some(i64::MAX), float: Some(0.5), double: Some(0.5),
        binary: Some(bytes::Bytes::new()),
    },
    PrimitiveRow::default(),
])]
#[case::containers(vec![
    Containers { tags: None, attrs: None },
    Containers { tags: Some(vec![]), attrs: Some(HashMap::new()) },
    Containers {
        tags: Some(vec!["tag".to_owned()]),
        attrs: Some(HashMap::from([("key".to_owned(), "value".to_owned())])),
    },
])]
#[case::nested(nested::rows(false))]
#[case::nested_populated(nested::rows(true))]
#[case::enum_variants(vec![
    variants::Action::Add(variants::Add { id: 4 }),
    variants::Action::Remove(variants::Remove { id: 5 }),
])]
fn rows_round_trip_through_values_and_executor<T>(#[case] expected: Vec<T>) -> KernelResult<()>
where
    T: ToSchema
        + TryFrom<StructData, Error = KernelError>
        + Into<StructData>
        + Clone
        + Debug
        + PartialEq,
{
    let values: Values = expected.clone().into_iter().collect();
    assert_eq!(Vec::<T>::try_from(values.clone())?, expected);
    let plan = PlanBuilder::values(values.schema, values.rows)?.build()?;
    let actual: Vec<T> = SyncPlanExecutor::default().execute_plan_into(plan)?;
    assert_eq!(actual, expected);
    Ok(())
}
#[rstest]
#[case::required(|r| execute_rows::<TestRow>(r).map(drop), true)]
#[case::optional(|r| execute_rows::<Option<TestRow>>(r).map(drop), true)]
#[case::vector(|r| execute_rows::<Vec<TestRow>>(r).map(drop), false)]
fn stream_errors_and_cardinality_stop_collection(
    #[case] convert: fn(Vec<KernelResult<RecordBatch>>) -> KernelResult<()>,
    #[case] limited: bool,
    #[values(0, 1, 2)] count: usize,
) {
    let error = convert(vec![
        Ok(row_batch(vec![Some(1); count])),
        Err(KernelError::generic("late")),
    ])
    .unwrap_err();
    if limited && count == 2 {
        assert!(matches!(
            error.without_backtrace(),
            KernelError::ScalarConversion(_)
        ));
    } else {
        assert!(
            matches!(error.without_backtrace(), KernelError::Generic(message) if message == "late")
        );
    }
}
#[rstest]
#[case::unit(|| PlanResult::Unit)]
#[case::bytes(|| PlanResult::Bytes(Box::new(std::iter::empty())))]
#[case::files(|| PlanResult::FileMeta(Box::new(std::iter::empty())))]
fn non_data_variants_are_rejected(#[case] result: fn() -> PlanResult) {
    let error = execute_result::<Vec<TestRow>>(result(), TestRow::schema_ref()).unwrap_err();
    assert!(matches!(
        error.without_backtrace(),
        KernelError::PlanResultTypeMismatch {
            expected: "Data",
            ..
        }
    ));
}

#[rstest]
#[case::missing(schema! { not_null "id": INTEGER })]
#[case::extra(schema! { not_null "id": INTEGER, nullable "label": STRING, not_null "extra": INTEGER })]
#[case::wrong_type(schema! { not_null "id": LONG, nullable "label": STRING })]
#[case::nullability(schema! { nullable "id": INTEGER, nullable "label": STRING })]
#[case::metadata(schema! { (StructField::not_null("id", DataType::INTEGER).with_metadata([("key", "value")])), nullable "label": STRING })]
fn schema_mismatch_is_rejected_before_execution(#[case] actual: StructType) -> KernelResult<()> {
    let expected = TestRow::schema_ref();
    let message = format!("Expected:\n{expected}\nActual:\n{actual}");
    let plan = PlanBuilder::values(actual, vec![])?.build()?;
    let error = ResultExecutor {
        result: std::sync::Mutex::new(None),
    }
    .execute_plan_into::<Vec<TestRow>>(plan)
    .unwrap_err();
    assert!(matches!(
        error.without_backtrace(),
        KernelError::InvalidStructData(_)
    ));
    assert!(error.to_string().contains(&message));
    Ok(())
}

fn null_batch<T: ToSchema>() -> RecordBatch {
    let schema = empty_batch::<T>().unwrap().schema();
    generate_batch(
        schema
            .fields()
            .iter()
            .map(|field| (field.name(), new_null_array(field.data_type(), 1))),
    )
    .unwrap()
}

#[rstest]
#[case::missing(execute_rows::<Vec<TestRow>>, generate_batch([("id", vec![1].into_arrow_array())]).unwrap(), "Column label not found")]
#[case::wrong_type(execute_rows::<Vec<TestRow>>, generate_batch([("id", vec!["one"].into_arrow_array()), ("label", new_null_array(&ArrowDataType::Utf8, 1))]).unwrap(), "Type mismatch on id: expected int")]
#[case::required_null(execute_rows::<Vec<TestRow>>, null_batch::<TestRow>(), "field \"id\" cannot be null")]
#[case::required_null_list(execute_rows::<Vec<StringList>>, null_batch::<StringList>(), "field \"tags\" cannot be null")]
#[case::required_null_map(execute_rows::<Vec<StringMap>>, null_batch::<StringMap>(), "field \"attrs\" cannot be null")]
fn invalid_batch_fields_are_rejected<T: Debug>(
    #[case] convert: fn(Vec<KernelResult<RecordBatch>>) -> KernelResult<Vec<T>>,
    #[case] batch: RecordBatch,
    #[case] expected_message: &str,
) {
    assert_result_error_with_message(convert(vec![Ok(batch)]), expected_message);
}

#[derive(Debug, PartialEq, DeriveToSchema, TryFromStructData)]
struct StringMap {
    #[field_id = 7]
    attrs: HashMap<String, String>,
}

fn string_map(entries: &[(&str, Option<&str>)]) -> KernelResult<ArrayRef> {
    let names = MapFieldNames {
        entry: "key_value".into(),
        key: "key".into(),
        value: "value".into(),
    };
    let mut map = MapBuilder::new(Some(names), StringBuilder::new(), StringBuilder::new());
    for (key, value) in entries {
        map.keys().append_value(key);
        map.values().append_option(*value);
    }
    map.append(true)?;
    Ok(Arc::new(map.finish()))
}

#[rstest]
#[case::required(|attrs| StringMap { attrs })]
fn maps_ignore_null_values<T>(
    #[case] expected_row: fn(HashMap<String, String>) -> T,
    #[values(vec![], vec![("key", Some("value"))], vec![("null", None)],
        vec![("key", Some("value")), ("null", None)])]
    entries: Vec<(&str, Option<&str>)>,
) -> KernelResult<()>
where
    T: ToSchema + TryFrom<StructData, Error = KernelError> + TryFromStructRows + Debug + PartialEq,
{
    let name = T::to_schema().fields().next().unwrap().name().clone();
    let batch = generate_batch([(name, string_map(&entries)?)])?;
    let rows: Vec<T> = execute_result(data(vec![Ok(batch)]), T::schema_ref())?;
    let attrs = entries
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key.to_owned(), value.to_owned())))
        .collect();
    assert_eq!(rows, vec![expected_row(attrs)]);
    Ok(())
}

#[rstest]
#[case::empty(vec![], HashMap::new())]
#[case::all_null(vec![("null", None)], HashMap::from([("null".into(), None)]))]
#[case::mixed(
    vec![("key", Some("value")), ("empty", Some("")), ("null", None)],
    HashMap::from([
        ("key".into(), Some("value".into())),
        ("empty".into(), Some("".into())),
        ("null".into(), None),
    ])
)]
fn nullable_maps_preserve_null_values(
    #[case] entries: Vec<(&str, Option<&str>)>,
    #[case] expected: HashMap<String, Option<String>>,
) -> KernelResult<()> {
    let batch = generate_batch([("value", string_map(&entries)?)])?;
    let rows: Vec<NullableMap> = execute_rows(vec![Ok(batch)])?;
    assert_eq!(rows, vec![NullableMap { value: expected }]);
    Ok(())
}

fn hidden_strings(values: Vec<&str>, validity: Vec<bool>) -> KernelResult<ArrayRef> {
    let array = StringArray::from(values)
        .to_data()
        .into_builder()
        .nulls(Some(NullBuffer::from(validity)))
        .build()?;
    Ok(Arc::new(StringArray::from(array)))
}

#[rstest]
#[case::empty(3..3, None)]
#[case::empty_string(1..2, None)]
#[case::present_strings(1..3, None)]
#[case::nulls_outside_range(4..5, None)]
#[case::null_first(0..3, Some(0))]
#[case::null_middle(2..5, Some(1))]
#[case::null_last(4..6, Some(1))]
fn string_lists_reject_null_elements_with_hidden_bytes(
    #[case] offsets: std::ops::Range<usize>,
    #[case] null_index: Option<usize>,
    #[values(false, true)] singleton: bool,
) -> KernelResult<()> {
    let values = vec!["hidden", "", "first", "hidden", "last", "hidden"];
    let expected = values[offsets.clone()]
        .iter()
        .map(|value| (*value).to_owned())
        .collect();
    let values = hidden_strings(values, vec![false, true, true, false, true, false])?;
    let item = Arc::new(Field::new("item", ArrowDataType::Utf8, true));
    let offsets = OffsetBuffer::new(vec![offsets.start as i32, offsets.end as i32].into());
    let list = ListArray::new(item, offsets, values, None);
    let batch = generate_batch([("tags", Arc::new(list) as ArrayRef)])?;
    // The logical list contract is non-null; Arrow also stores nulls outside the selected range.
    let result = data(vec![Ok(batch)]);
    let schema = StringList::schema_ref();
    let actual = if singleton {
        execute_result::<StringList>(result, schema).map(|row| vec![row])
    } else {
        execute_result::<Vec<StringList>>(result, schema)
    };
    if let Some(index) = null_index {
        let error = actual.unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidStructData(message)
                if message.contains(&format!("element at index {index} cannot be null"))
        ));
    } else {
        assert_eq!(actual?, vec![StringList { tags: expected }]);
    }
    Ok(())
}

#[rstest]
#[case::flat(execute_rows::<Vec<TestRow>>, Some(empty_batch::<TestRow> as fn() -> _))]
#[case::integer_list(execute_rows::<Vec<IntegerList>>, None)]
#[case::nested_list(execute_rows::<Vec<NestedList>>, None)]
#[case::nested_map(execute_rows::<Vec<NestedMap>>, None)]
#[case::nullable_list_elements(execute_rows::<Vec<NullableList>>, None)]
#[case::nullable_struct(execute_rows::<Vec<NestedStruct>>, Some(empty_batch::<NestedStruct> as fn() -> _))]
#[case::nullable_map_values(execute_rows::<Vec<NullableMap>>, Some(empty_batch::<NullableMap> as fn() -> _))]
#[case::unsupported_descendant(execute_rows::<Vec<nested::UnsupportedDescendant>>, None)]
#[case::nested_zero_field_struct(execute_rows::<Vec<NestedEmptyStruct>>, None)]
fn schema_support_controls_empty_results_and_stream_errors<T: Debug>(
    #[case] convert: fn(Vec<KernelResult<RecordBatch>>) -> KernelResult<Vec<T>>,
    #[case] batch: Option<fn() -> KernelResult<RecordBatch>>,
    #[values(0, 1, 2)] source: usize,
) -> KernelResult<()> {
    let batches = match source {
        0 => vec![],
        1 => vec![
            batch
                .map(|batch| batch())
                .unwrap_or_else(|| Ok(row_batch(vec![]))),
        ],
        _ => vec![Err(KernelError::generic("schema stream error"))],
    };
    let actual = convert(batches);
    if batch.is_some() && source != 2 {
        assert!(actual?.is_empty());
    } else {
        let error = actual.unwrap_err();
        match (batch.is_some(), error.without_backtrace()) {
            (false, KernelError::Unsupported(_)) => (),
            (true, KernelError::Generic(message)) => assert_eq!(message, "schema stream error"),
            _ => panic!("unexpected schema error: {error}"),
        }
    }
    Ok(())
}
