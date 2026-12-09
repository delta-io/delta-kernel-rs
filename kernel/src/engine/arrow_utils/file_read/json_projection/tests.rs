use std::sync::Arc;

use bytes::Bytes;
use itertools::Itertools as _;
use rstest::rstest;

use super::*;
use crate::KernelResultIterator;
use crate::arrow::array::RecordBatch;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::file_read::{JsonReadContext, json_batches};
use crate::engine::arrow_utils::json_arrow_schema;
use crate::schema::{DataType, MetadataColumnSpec, SchemaRef, StructField, StructType, schema_ref};

fn padded(members: &str) -> Vec<u8> {
    format!(
        r#"{{"padding":"{}",{members}}}"#,
        "x".repeat(MIN_INPUT_BYTES)
    )
    .into_bytes()
}

fn schema() -> SchemaRef {
    schema_ref! { nullable "value": LONG }
}

fn decoded(data: &[u8], schema: SchemaRef, projected: bool) -> Vec<Result<RecordBatch, String>> {
    let data = Bytes::copy_from_slice(data);
    let data: Box<dyn KernelResultIterator<ArrowEngineData>> = if projected {
        Box::new(
            JsonReadContext::try_new(&schema)
                .unwrap()
                .read_file(data, "file:///records.json".into())
                .unwrap(),
        )
    } else {
        Box::new(json_batches(data, schema, None, "file:///records.json".into()).unwrap())
    };
    let mut output = Vec::new();
    for batch in data {
        match batch {
            Ok(batch) => output.push(Ok(batch.into())),
            Err(error) => {
                output.push(Err(error.to_string()));
                break;
            }
        }
    }
    output
}

fn assert_same(data: &[u8], schema: SchemaRef) {
    assert_eq!(
        decoded(data, schema.clone(), true),
        decoded(data, schema, false)
    );
}

#[test]
fn sparse_file_projection_preserves_records_duplicates_and_selected_raw_values() {
    let mut input = padded(r#""value":1,"value":2,"extra":"a\"b\\c\n\uD83D\uDE00""#);
    input.extend_from_slice(b"\n\n \t\r\n{\"ignored\":1}\r\n{\"value\":3}\n");
    let fields = json_arrow_schema(&schema()).unwrap();
    let result = project(&input, fields.fields()).unwrap();
    assert_eq!(
        std::str::from_utf8(&result).unwrap(),
        "{\"value\":1,\"value\":2}\n{}\n{\"value\":3}\n"
    );
    assert_same(&input, schema());
}

#[rstest]
#[case(r#""value":42"#)]
#[case(r#""\u0076alue":"42","extra":"a\"b\\c\/\b\f\n\r\t""#)]
#[case(r#""value":null,"extra":"\u0000\uFFFF\uD800\uDC00""#)]
#[case(r#""value":-9223372036854775808,"extra":1e999"#)]
#[case(r#""value":9223372036854775807,"extra":184467440737095516160000"#)]
#[case(r#""value":1,"extra":"\\uD800""#)]
#[case(r#""value":1,"extra":{"\uD83D\uDE00":"\uD800\uDC00"}"#)]
#[case(r#""value":1,"extra":[true,false,null,{"x":[1,2,3]}]"#)]
#[case(r#""value":"not an integer""#)]
#[case(r#""value":{}"#)]
#[case(r#""value":true"#)]
fn sparse_values_and_type_errors_match_original(#[case] members: &str) {
    let input = padded(members);
    let fields = json_arrow_schema(&schema()).unwrap();
    assert!(project(&input, fields.fields()).is_some());
    assert_same(&input, schema());
}

#[rstest]
#[case(r#""value":1,"extra":"\uD800""#)]
#[case(r#""value":1,"extra":"\uDC00""#)]
#[case(r#""value":1,"extra":"\uD800\u0041""#)]
#[case(r#""value":1,"extra":{"\uD800":1}"#)]
#[case(r#""value":1,"extra":{"valid":"\uDC00"}"#)]
#[case(r#""value":1,"extra":"\q""#)]
#[case(r#""value":1,"extra":01"#)]
#[case(r#""value":1,"extra":1e"#)]
#[case(r#""value":1,"extra":[1,]"#)]
#[case(r#""value":1,"extra":"unterminated"#)]
fn invalid_discarded_data_falls_back_with_original_error(#[case] members: &str) {
    let input = padded(members);
    let fields = json_arrow_schema(&schema()).unwrap();
    assert!(project(&input, fields.fields()).is_none());
    assert_same(&input, schema());
}

#[test]
fn invalid_utf8_in_discarded_data_is_not_hidden() {
    let mut input = padded(r#""value":1"#);
    let end = input.len() - 1;
    input.splice(end..end, b",\"extra\":\"\xff\"".iter().copied());
    assert_same(&input, schema());
    assert!(decoded(&input, schema(), false).iter().any(Result::is_err));
}

#[test]
fn raw_multibyte_unicode_is_preserved_without_requiring_unicode_escapes() {
    let input = padded("\"value\":1,\"extra\":\"\u{1f600}\u{00e9}\u{96ea}\"");
    let fields = json_arrow_schema(&schema()).unwrap();
    assert!(project(&input, fields.fields()).is_some());
    assert_same(&input, schema());
}

#[test]
fn surrogate_validation_checks_pairs_and_escaped_backslashes() {
    for high in [0xD800_u16, 0xD955, 0xDBFF] {
        for low in [0xDC00_u16, 0xDE00, 0xDFFF] {
            let valid = format!(r#""value":1,"extra":"\u{high:04x}\u{low:04x}""#);
            let input = padded(&valid);
            assert!(project(&input, json_arrow_schema(&schema()).unwrap().fields()).is_some());
            assert_same(&input, schema());
        }
        for invalid_low in [0x0000_u16, 0xD7FF, 0xD800, 0xDBFF, 0xE000, 0xFFFF] {
            let invalid = format!(r#""value":1,"extra":"\u{high:04x}\u{invalid_low:04x}""#);
            let input = padded(&invalid);
            assert!(project(&input, json_arrow_schema(&schema()).unwrap().fields()).is_none());
            assert_same(&input, schema());
        }
    }
}

#[test]
fn selected_complex_values_and_file_metadata_match_original() {
    let nested = StructType::try_new([StructField::nullable("text", DataType::STRING)]).unwrap();
    let schema = Arc::new(
        StructType::try_new([
            StructField::nullable("nested", nested),
            StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath),
        ])
        .unwrap(),
    );
    let mut input = padded(r#""nested":{"text":"a\"b\uD83D\uDE00","other":[1,2]}"#);
    input.extend_from_slice(b"\n{\"nested\":null}\n{\"ignored\":1}\n");
    assert_same(&input, schema);
}

#[test]
fn error_after_a_complete_batch_keeps_prior_batches_and_diagnostics() {
    let mut input = Vec::new();
    for _ in 0..1100 {
        input.extend_from_slice(&padded(r#""value":1"#));
        input.push(b'\n');
    }
    input.extend_from_slice(&padded(r#""value":"not an integer""#));
    assert_same(&input, schema());
    let original = decoded(&input, schema(), false);
    assert_eq!(original.len(), 2);
    assert!(original[0].is_ok());
    assert!(original[1].is_err());
}

#[rstest]
#[case(b"{\n\"value\":1\n}".as_slice())]
#[case(b"{\"value\":1}{\"value\":2}".as_slice())]
#[case(b"[{\"value\":1}]".as_slice())]
#[case(b"\xc2\xa0".as_slice())]
fn unsupported_framing_and_non_json_whitespace_keep_original_behavior(#[case] prefix: &[u8]) {
    let mut input = prefix.to_vec();
    input.push(b'\n');
    input.extend_from_slice(&padded(r#""value":2"#));
    assert_same(&input, schema());
}

#[test]
fn required_field_nulls_and_dense_inputs_keep_original_behavior() {
    let required = schema_ref! { not_null "value": LONG };
    for members in [r#""value":1"#, r#""value":null"#, r#""other":1"#] {
        assert_same(&padded(members), required.clone());
    }
    let dense = format!("{{\"value\":\"{}\"}}", "x".repeat(MIN_INPUT_BYTES));
    assert!(
        project(
            dense.as_bytes(),
            json_arrow_schema(&schema()).unwrap().fields()
        )
        .is_none()
    );
    assert_same(dense.as_bytes(), schema());
}

#[rstest]
#[case(br#"{"ignored":{"x":4}}"#, true)]
#[case(br#"{"ignored":0,"value":1}"#, false)]
#[case(br#"{"ignored":0,"\u0076alue":1}"#, false)]
#[case(br#"{"ignored":"\uD800"}"#, false)]
#[case(br#"{"ignored":1} {"ignored":2}"#, false)]
#[case(br#"{"ignored":1} garbage"#, false)]
#[case(br#"null"#, false)]
fn single_object_projection(#[case] input: &[u8], #[case] expected: bool) {
    let fields = json_arrow_schema(&schema()).unwrap();
    assert_eq!(single_unprojected_row(input, fields.fields()), expected);
    assert_same(input, schema());
}

#[test]
fn cached_empty_object_restores_each_file_path() {
    let schema = Arc::new(
        StructType::try_new([
            StructField::nullable("value", DataType::LONG),
            StructField::create_metadata_column("_file", MetadataColumnSpec::FilePath),
        ])
        .unwrap(),
    );
    let mut context = JsonReadContext::try_new(&schema).unwrap();
    for (file, input) in [
        ("a", r#"{"ignored":1}"#),
        ("b", r#"{"value":2}"#),
        ("c", "{}"),
    ] {
        let bytes = Bytes::from_static(input.as_bytes());
        let actual: RecordBatch = context
            .read_file(bytes.clone(), file.into())
            .unwrap()
            .exactly_one()
            .ok()
            .unwrap()
            .unwrap()
            .into();
        let expected: RecordBatch = json_batches(bytes, schema.clone(), None, file.into())
            .unwrap()
            .exactly_one()
            .ok()
            .unwrap()
            .unwrap()
            .into();
        assert_eq!(actual, expected);
    }
}
