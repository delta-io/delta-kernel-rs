//! Bounds Arrow JSON tape construction when a struct requests a sparse set of fields.

use std::borrow::Cow;
use std::fmt;

use serde::de::{DeserializeSeed, Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::arrow::datatypes::{DataType, Field};

pub(super) const MIN_INPUT_BYTES: usize = 4096;
const MAX_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_FIELDS: usize = 64;
const MAX_DEPTH: usize = 16;

pub(super) struct JsonProjection(ProjectionNode);

enum ProjectionNode {
    Struct(Vec<(String, ProjectionNode)>),
    Leaf,
}

impl JsonProjection {
    pub(super) fn try_new(root: &Field) -> Option<Self> {
        if !root.is_nullable() {
            return None;
        }
        let mut fields = MAX_FIELDS;
        ProjectionNode::try_new(root.data_type(), &mut fields, 0).map(Self)
    }

    pub(super) fn project(&self, input: &str) -> Option<String> {
        if input.len() < MIN_INPUT_BYTES {
            return None;
        }
        let mut output = Vec::new();
        let mut deserializer = serde_json::Deserializer::from_str(input);
        ProjectValue {
            node: &self.0,
            output: &mut output,
        }
        .deserialize(&mut deserializer)
        .ok()?;
        deserializer.end().ok()?;
        if output.len() > input.len() / 2 {
            return None;
        }
        String::from_utf8(output).ok()
    }
}

impl ProjectionNode {
    fn try_new(data_type: &DataType, remaining: &mut usize, depth: usize) -> Option<Self> {
        if depth > MAX_DEPTH {
            return None;
        }
        *remaining = remaining.checked_sub(1)?;
        match data_type {
            DataType::Struct(fields) => fields
                .iter()
                .map(|field| {
                    Some((
                        field.name().clone(),
                        Self::try_new(field.data_type(), remaining, depth + 1)?,
                    ))
                })
                .collect::<Option<Vec<_>>>()
                .map(Self::Struct),
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _) => Some(Self::Leaf),
            _ => None,
        }
    }
}

struct ProjectValue<'p, 'o> {
    node: &'p ProjectionNode,
    output: &'o mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for ProjectValue<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        match self.node {
            ProjectionNode::Struct(fields) => deserializer.deserialize_any(ProjectObject {
                fields,
                output: self.output,
            }),
            ProjectionNode::Leaf => {
                let raw = <&RawValue>::deserialize(deserializer)?;
                if raw.get().len() > MAX_OUTPUT_BYTES.saturating_sub(self.output.len()) {
                    return Err(D::Error::custom("JSON projection exceeds output budget"));
                }
                self.output.extend_from_slice(raw.get().as_bytes());
                Ok(())
            }
        }
    }
}

struct ProjectObject<'p, 'o> {
    fields: &'p [(String, ProjectionNode)],
    output: &'o mut Vec<u8>,
}

impl<'de> Visitor<'de> for ProjectObject<'_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object or null")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        self.output.extend_from_slice(b"null");
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        self.output.push(b'{');
        let mut first = true;
        while let Some(key) = map.next_key_seed(BorrowedKey)? {
            if let Some((_, node)) = self.fields.iter().find(|(name, _)| name == key.as_ref()) {
                if !first {
                    self.output.push(b',');
                }
                first = false;
                if key.len() > MAX_OUTPUT_BYTES.saturating_sub(self.output.len()) {
                    return Err(A::Error::custom("JSON projection exceeds output budget"));
                }
                serde_json::to_writer(&mut *self.output, &key).map_err(A::Error::custom)?;
                self.output.push(b':');
                map.next_value_seed(ProjectValue {
                    node,
                    output: self.output,
                })?;
            } else {
                let ignored: &RawValue = map.next_value()?;
                // RawValue does not reject unpaired UTF-16 surrogates in skipped strings.
                // Leave escaped discarded values to Arrow's original decoder.
                if ignored.get().contains('\\') {
                    return Err(A::Error::custom("Discarded JSON value contains escapes"));
                }
            }
            if self.output.len() > MAX_OUTPUT_BYTES {
                return Err(A::Error::custom("JSON projection exceeds output budget"));
            }
        }
        self.output.push(b'}');
        Ok(())
    }
}

pub(super) struct BorrowedKey;

impl<'de> DeserializeSeed<'de> for BorrowedKey {
    type Value = Cow<'de, str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for BorrowedKey {
    type Value = Cow<'de, str>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object key")
    }

    fn visit_borrowed_str<E: serde::de::Error>(self, value: &'de str) -> Result<Self::Value, E> {
        Ok(Cow::Borrowed(value))
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(Cow::Owned(value.to_owned()))
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(Cow::Owned(value))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::engine::arrow_utils::{decode_with_arrow_json, decode_with_arrow_json_unprojected};

    fn root() -> Field {
        Field::new_struct(
            "parsed",
            vec![
                Field::new("a", DataType::Int64, true),
                Field::new_struct("nested", vec![Field::new("b", DataType::Utf8, true)], true),
            ],
            true,
        )
    }

    fn padded(members: &str) -> String {
        format!(
            "{{\"padding\":\"{}\",{members}}}",
            "x".repeat(MIN_INPUT_BYTES)
        )
    }

    fn assert_same(inputs: &[Option<&str>], field: Field) {
        let actual = decode_with_arrow_json(inputs.iter().copied(), inputs.len(), field.clone());
        let expected =
            decode_with_arrow_json_unprojected(inputs.iter().copied(), inputs.len(), field);
        match (actual, expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual.to_data(), expected.to_data()),
            (Err(actual), Err(expected)) => assert_eq!(actual.to_string(), expected.to_string()),
            (actual, expected) => panic!("Projection differs: {actual:?} vs {expected:?}"),
        }
    }

    #[test]
    fn projection_keeps_order_duplicates_and_raw_selected_values() {
        let input =
            padded(r#""a":1,"a":2,"nested":{"b":"a\u0062","unused":[1,2,3]},"other":1e999"#);
        let projected = JsonProjection::try_new(&root())
            .unwrap()
            .project(&input)
            .unwrap();
        assert_eq!(projected, r#"{"a":1,"a":2,"nested":{"b":"a\u0062"}}"#);
        assert_same(&[Some(&input)], root());
    }

    #[rstest]
    #[case(r#""a":42,"nested":{"b":"hello","unknown":false}"#)]
    #[case(r#""a":"42","nested":null"#)]
    #[case(r#""a":null,"nested":{}"#)]
    #[case(r#""a":-9223372036854775808,"nested":{"b":1e3}"#)]
    #[case(r#""a":9223372036854775807,"unused":184467440737095516160000"#)]
    #[case(r#""a":1,"unused":1e999"#)]
    #[case(r#""a":1,"unused":-0.00001e-999"#)]
    #[case(r#""a":1,"nested":{"b":"one"},"nested":{"b":"two"}"#)]
    #[case(r#""\u0061":17,"nested":{"b":"escaped\ntext"}"#)]
    #[case(r#""a":{},"nested":{"b":"valid"}"#)]
    #[case(r#""a":true,"nested":{"b":"valid"}"#)]
    #[case(r#""a":1,"nested":"wrong type""#)]
    #[case(r#""a":1,"unused":"\uD800""#)]
    #[case(r#""a":1,"unused":"\uDC00""#)]
    #[case(r#""a":1,"unused":{"\uD800":1}"#)]
    #[case(r#""a":1,"nested":{"b":"\uD800"}"#)]
    #[case(r#""a":1,"unused":[true,false,null,{"x":[1,2,3]}]"#)]
    #[case(r#""a":1,"unused":01"#)]
    #[case(r#""a":1,"unused":1e"#)]
    #[case(r#""a":1,"unused":[1,]"#)]
    #[case(r#""a":1,"unused":"unterminated"#)]
    fn projection_matches_original_arrow_values_and_errors(#[case] members: &str) {
        let input = padded(members);
        assert_same(&[None, Some("null"), Some("{}"), Some(&input)], root());
    }

    #[test]
    fn required_children_are_checked_under_present_parents() {
        let field = Field::new_struct(
            "parsed",
            vec![Field::new("a", DataType::Int64, false)],
            true,
        );
        for members in [r#""a":1"#, r#""a":null"#, r#""other":1"#] {
            let input = padded(members);
            assert_same(&[Some("null"), Some(&input)], field.clone());
        }
    }

    #[test]
    fn projected_parse_errors_retain_original_row_and_diagnostics() {
        let valid = padded(r#""a":1"#);
        let invalid = padded(r#""a":"not an integer""#);
        assert_same(&[Some(&valid), None, Some(&invalid)], root());
    }
}
