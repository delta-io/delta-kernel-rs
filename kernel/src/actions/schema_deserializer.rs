use std::cell::Cell;
use std::fmt;

use serde::Deserialize;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};

use crate::schema::{DataType, StructField, StructType};
use crate::{KernelError, KernelResult, Result};

/// Decodes a schema with a finite budget for visited JSON containers.
pub(super) fn parse(json: &str, recursion_limit: usize) -> Result<StructType> {
    if let Some(schema) = compact_schema(json, recursion_limit) {
        return Ok(schema);
    }
    let mut deserializer = serde_json::Deserializer::from_str(json);
    deserializer.disable_recursion_limit();
    let exceeded = Cell::new(false);
    let budget = Budget {
        remaining: recursion_limit,
        exceeded: &exceeded,
    };
    // The depth budget bounds JSON nesting, not stack use across recursive Serde calls.
    StructType::deserialize(serde_stacker::Deserializer::new(
        budget.wrap(&mut deserializer),
    ))
    .and_then(|schema| deserializer.end().map(|()| schema))
    .map_err(|error| {
        if exceeded.get() {
            KernelError::schema(format!(
                "Table schema is too deeply nested: decoding metaData.schemaString \
                 reached the JSON recursion limit of {recursion_limit}"
            ))
            .with_backtrace()
            .into()
        } else {
            super::schema_decode_error(error)
        }
    })
}

/// Spark emits this compact layout for primitive and struct fields without metadata. All other
/// layouts, escaped strings and validation errors use the general schema decoder.
fn compact_schema(json: &str, recursion_limit: usize) -> Option<StructType> {
    fn string(input: &str) -> Option<(&str, &str)> {
        let end = input
            .bytes()
            .position(|b| b == b'"' || b == b'\\' || b < 0x20)?;
        Some((&input[..end], input[end..].strip_prefix('"')?))
    }

    fn structure(input: &str, budget: usize, levels: usize) -> Option<(StructType, &str)> {
        // Bound this parser's own stack use; deeper schemas use the stack-growing general decoder.
        if levels == 0 || budget < 3 {
            return None;
        }
        let mut input = input.strip_prefix(r#"{"type":"struct","fields":["#)?;
        let mut fields = Vec::new();
        if let Some(rest) = input.strip_prefix("]}") {
            return Some((StructType::try_new(fields).ok()?, rest));
        }
        loop {
            // The field object and its empty metadata add containers below the struct and array.
            if budget < 5 {
                return None;
            }
            let (name, rest) = string(input.strip_prefix(r#"{"name":""#)?)?;
            let rest = rest.strip_prefix(r#","type":"#)?;
            let (data_type, rest) = if let Some(rest) = rest.strip_prefix('"') {
                let (ty, rest) = string(rest)?;
                (
                    DataType::from_type_name::<serde_json::Error>(ty).ok()?,
                    rest,
                )
            } else {
                let (nested, rest) = structure(rest, budget - 3, levels - 1)?;
                (nested.into(), rest)
            };
            let rest = rest.strip_prefix(r#","nullable":"#)?;
            let (nullable, rest) = if let Some(rest) = rest.strip_prefix("true") {
                (true, rest)
            } else {
                (false, rest.strip_prefix("false")?)
            };
            let rest = rest.strip_prefix(r#","metadata":{}}"#)?;
            fields.push(StructField::new(name, data_type, nullable));
            if let Some(rest) = rest.strip_prefix("]}") {
                return Some((StructType::try_new(fields).ok()?, rest));
            }
            input = rest.strip_prefix(',')?;
        }
    }

    let (schema, rest) = structure(json, recursion_limit, 8)?;
    rest.is_empty().then_some(schema)
}

// Copying keeps sibling values at the same depth without restoring a shared counter on exit.
#[derive(Clone, Copy)]
struct Budget<'a> {
    remaining: usize,
    exceeded: &'a Cell<bool>,
}

impl<'a> Budget<'a> {
    fn wrap<T>(self, inner: T) -> Limited<'a, T> {
        Limited {
            inner,
            budget: self,
        }
    }

    fn enter<E: de::Error>(self) -> KernelResult<Self, E> {
        if self.remaining <= 1 {
            self.exceeded.set(true);
            return Err(E::custom("recursion limit exceeded"));
        }
        Ok(Self {
            remaining: self.remaining - 1,
            ..self
        })
    }
}

struct Limited<'a, T> {
    inner: T,
    budget: Budget<'a>,
}

impl<'de, D: de::Deserializer<'de>> de::Deserializer<'de> for Limited<'_, D> {
    type Error = D::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> KernelResult<V::Value, Self::Error> {
        self.inner.deserialize_any(self.budget.wrap(visitor))
    }

    fn deserialize_option<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> KernelResult<V::Value, Self::Error> {
        self.inner.deserialize_option(self.budget.wrap(visitor))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> KernelResult<V::Value, Self::Error> {
        self.inner
            .deserialize_newtype_struct(name, self.budget.wrap(visitor))
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> KernelResult<V::Value, Self::Error> {
        // Preserve serde_json's iterative skip, which does not consume the recursion budget.
        self.inner.deserialize_ignored_any(visitor)
    }

    // shortcut: schema values are self-describing; add enum dispatch if schema decoding needs it.
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct enum identifier
    }
}

macro_rules! forward_value {
    ($($method:ident($value:ty)),* $(,)?) => {
        $(
            fn $method<E: de::Error>(self, value: $value) -> KernelResult<Self::Value, E> {
                self.inner.$method(value)
            }
        )*
    };
}

impl<'de, V: Visitor<'de>> Visitor<'de> for Limited<'_, V> {
    type Value = V::Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.expecting(formatter)
    }

    forward_value! {
        visit_bool(bool),
        visit_i64(i64),
        visit_u64(u64),
        visit_i128(i128),
        visit_u128(u128),
        visit_f64(f64),
        visit_char(char),
        visit_str(&str),
        visit_borrowed_str(&'de str),
        visit_string(String),
        visit_bytes(&[u8]),
        visit_borrowed_bytes(&'de [u8]),
        visit_byte_buf(Vec<u8>),
    }

    fn visit_unit<E: de::Error>(self) -> KernelResult<Self::Value, E> {
        self.inner.visit_unit()
    }

    fn visit_none<E: de::Error>(self) -> KernelResult<Self::Value, E> {
        self.inner.visit_none()
    }

    fn visit_some<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> KernelResult<Self::Value, D::Error> {
        self.inner.visit_some(self.budget.wrap(deserializer))
    }

    fn visit_newtype_struct<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> KernelResult<Self::Value, D::Error> {
        self.inner
            .visit_newtype_struct(self.budget.wrap(deserializer))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, access: A) -> KernelResult<Self::Value, A::Error> {
        self.inner.visit_seq(self.budget.enter()?.wrap(access))
    }

    fn visit_map<A: MapAccess<'de>>(self, access: A) -> KernelResult<Self::Value, A::Error> {
        self.inner.visit_map(self.budget.enter()?.wrap(access))
    }
}

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for Limited<'_, S> {
    type Value = S::Value;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> KernelResult<Self::Value, D::Error> {
        self.inner.deserialize(self.budget.wrap(deserializer))
    }
}

impl<'de, A: SeqAccess<'de>> SeqAccess<'de> for Limited<'_, A> {
    type Error = A::Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> KernelResult<Option<T::Value>, Self::Error> {
        self.inner.next_element_seed(self.budget.wrap(seed))
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Limited<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> KernelResult<Option<K::Value>, Self::Error> {
        self.inner.next_key_seed(seed)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> KernelResult<V::Value, Self::Error> {
        self.inner.next_value_seed(self.budget.wrap(seed))
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use rstest::rstest;
    use serde::Deserialize;

    use super::{Budget, compact_schema, parse};
    use crate::actions::SCHEMA_RECURSION_LIMIT;
    use crate::schema::{ArrayType, DataType, MapType, StructField, StructType};
    use crate::{Error, KernelError};

    #[derive(Debug, Deserialize, PartialEq)]
    struct NestedArrays(Vec<Vec<u8>>);

    #[rstest]
    #[case::null_has_no_containers("null", 1, true)]
    #[case::wrappers_do_not_consume_depth("[[1],[2]]", 3, true)]
    #[case::wrappers_do_not_bypass_limit("[[1],[2]]", 2, false)]
    fn optional_newtype_preserves_container_budget(
        #[case] json: &str,
        #[case] limit: usize,
        #[case] succeeds: bool,
    ) {
        let expected = serde_json::from_str::<Option<NestedArrays>>(json).unwrap();
        let exceeded = Cell::new(false);
        let budget = Budget {
            remaining: limit,
            exceeded: &exceeded,
        };
        let mut deserializer = serde_json::Deserializer::from_str(json);
        let result = Option::<NestedArrays>::deserialize(budget.wrap(&mut deserializer));
        if succeeds {
            assert_eq!(result.unwrap(), expected);
            assert!(!exceeded.get());
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("recursion limit exceeded")
            );
            assert!(exceeded.get());
        }
    }

    #[rstest]
    #[case::formerly_rejected(160, true)]
    #[case::boundary(996, true)]
    #[case::exceeded(997, false)]
    fn parse_schema_collection_recursion_limit(
        #[values(false, true)] map: bool,
        #[case] depth: usize,
        #[case] succeeds: bool,
    ) {
        let data_type = (0..depth).fold(DataType::INTEGER, |nested, _| {
            if map {
                MapType::new(DataType::STRING, nested, true).into()
            } else {
                ArrayType::new(nested, true).into()
            }
        });
        let expected = StructType::try_new([StructField::nullable("nested", data_type)]).unwrap();
        let json = serde_json::to_string(&expected).unwrap();
        let result = parse(&json, SCHEMA_RECURSION_LIMIT);
        if succeeds {
            let parsed = result.unwrap();
            let cloned = parsed.clone();
            assert_eq!(cloned, expected);
            assert_eq!(serde_json::to_string(&cloned).unwrap(), json);
        } else {
            let Error::Kernel(error) = result.unwrap_err() else {
                panic!("expected Kernel error");
            };
            assert_eq!(
                error.without_backtrace().to_string(),
                "Schema error: Table schema is too deeply nested: decoding \
                 metaData.schemaString reached the JSON recursion limit of 1000"
            );
        }
    }

    #[test]
    fn parse_schema_retains_unknown_field_handling() {
        let json = format!(
            r#"{{"type":"struct","fields":[],"ignored":{}0{}}}"#,
            "[".repeat(1100),
            "]".repeat(1100),
        );
        let expected = serde_json::from_str::<StructType>(&json).unwrap();
        assert_eq!(parse(&json, SCHEMA_RECURSION_LIMIT).unwrap(), expected);
    }

    #[rstest]
    #[case::root_unknown(r#"{"type":"struct","fields":[],"ignored":"#, "}")]
    #[case::field_unknown(
        concat!(r#"{"type":"struct","fields":[{"name":"x","type":"integer","#,
            r#""nullable":true,"metadata":{},"ignored":"#),
        "}]}"
    )]
    #[case::type_unknown(
        concat!(r#"{"type":"struct","fields":[{"name":"x","#,
            r#""type":{"type":"struct","fields":[],"ignored":"#),
        r#"},"nullable":true,"metadata":{}}]}"#
    )]
    #[case::metadata(
        concat!(r#"{"type":"struct","fields":[{"name":"x","type":"integer","#,
            r#""nullable":true,"metadata":{"nested":"#),
        "}}]}"
    )]
    fn schema_json_recursion_preserves_serde_handling(
        #[case] prefix: &str,
        #[case] suffix: &str,
        #[values(0, 1, 123, 124, 125, 127, 128, 129, 253, 300)] nesting: usize,
    ) {
        let json = format!(
            "{prefix}{}0{}{suffix}",
            "[".repeat(nesting),
            "]".repeat(nesting)
        );
        let default = serde_json::from_str::<StructType>(&json);
        let equivalent = parse(&json, 128);
        assert_eq!(default.is_ok(), equivalent.is_ok());
        let result = parse(&json, SCHEMA_RECURSION_LIMIT).unwrap();
        if let Ok(expected) = default {
            assert_eq!(result, expected);
        }
    }

    #[rstest]
    #[case::empty_schema_boundary(r#"{"type":"struct","fields":[]}"#, 3, true)]
    #[case::empty_schema_exceeded(r#"{"type":"struct","fields":[]}"#, 2, false)]
    #[case::field_boundary(
        concat!(r#"{"type":"struct","fields":[{"name":"a","type":"integer","#,
            r#""nullable":true,"metadata":{}}]}"#),
        5, true
    )]
    #[case::field_exceeded(
        concat!(r#"{"type":"struct","fields":[{"name":"a","type":"integer","#,
            r#""nullable":true,"metadata":{}}]}"#),
        4, false
    )]
    #[case::quoted_brackets(
        concat!(r#"{"type":"struct","fields":[{"name":"[\\\"{","type":"string","#,
            r#""nullable":true,"metadata":{"a":"\\\\}]"}}]}"#),
        5, true
    )]
    fn schema_json_depth_counts_decoded_containers(
        #[case] json: &str,
        #[case] limit: usize,
        #[case] succeeds: bool,
    ) {
        let expected = serde_json::from_str::<StructType>(json).unwrap();
        let result = parse(json, limit);
        if succeeds {
            assert_eq!(result.unwrap(), expected);
        } else {
            let Error::Kernel(error) = result.unwrap_err() else {
                panic!("expected Kernel error");
            };
            assert!(matches!(error.without_backtrace(), KernelError::Schema(_)));
            assert_eq!(
                error.without_backtrace().to_string(),
                format!(
                    "Schema error: Table schema is too deeply nested: decoding \
                     metaData.schemaString reached the JSON recursion limit of {limit}"
                )
            );
        }
    }

    #[rstest]
    #[case::schema(include_str!("../../tests/serde/schema.json"))]
    #[case::checkpoint_schema(include_str!("../../tests/serde/checkpoint_schema.json"))]
    fn parse_schema_preserves_schema_fixtures(#[case] json: &str) {
        let expected = serde_json::from_str::<StructType>(json).unwrap();
        assert_eq!(parse(json, SCHEMA_RECURSION_LIMIT).unwrap(), expected);
    }

    #[rstest]
    #[case::trailing_object(r#"{"type":"struct","fields":[]} {}"#)]
    #[case::trailing_text(r#"{"type":"struct","fields":[]} garbage"#)]
    #[case::unclosed_string(r#"{"type":"struct","fields":[],"x":"abc}"#)]
    #[case::unclosed_ignored_array(r#"{"type":"struct","fields":[],"x":[[0]}"#)]
    #[case::ignored_array_trailing_comma(r#"{"type":"struct","fields":[],"x":[0,]}"#)]
    fn parse_schema_rejects_malformed_json(#[case] json: &str) {
        let Error::Kernel(error) = parse(json, SCHEMA_RECURSION_LIMIT).unwrap_err() else {
            panic!("expected Kernel error");
        };
        assert!(matches!(
            error.without_backtrace(),
            KernelError::MalformedJson(_)
        ));
    }

    #[test]
    fn compact_fields_match_the_general_decoder() {
        let json = r#"{"type":"struct","fields":[{"name":"é","type":"decimal(10,2)","nullable":false,"metadata":{}},{"name":"b","type":"long","nullable":true,"metadata":{}}]}"#;
        let pretty =
            serde_json::to_string_pretty(&serde_json::from_str::<serde_json::Value>(json).unwrap())
                .unwrap();
        assert_eq!(
            compact_schema(json, 1000).unwrap(),
            parse(&pretty, 1000).unwrap()
        );
        assert!(parse(json, 4).is_err());
        assert!(compact_schema(&json.replace("é", r#"a\"b"#), 1000).is_none());
        assert!(compact_schema(&json.replace("long", "unknown"), 1000).is_none());
        assert!(compact_schema(&json.replace("é", "B"), 1000).is_none());
    }

    fn assert_matches_general(json: &str, limit: usize) {
        // Leading whitespace selects the general decoder without changing the JSON containers.
        let expected = parse(&format!(" {json}"), limit);
        match (parse(json, limit), expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual, expected),
            (Err(Error::Kernel(actual)), Err(Error::Kernel(expected))) => {
                let actual = actual.without_backtrace();
                let expected = expected.without_backtrace();
                assert_eq!(
                    std::mem::discriminant(actual),
                    std::mem::discriminant(expected)
                );
                // The whitespace shifts serde_json's column, but not the error or its cause.
                assert_eq!(
                    actual.to_string().split(" at line ").next(),
                    expected.to_string().split(" at line ").next()
                );
            }
            (Err(Error::Delta(actual)), Err(Error::Delta(expected))) => {
                assert_eq!(actual.condition(), expected.condition());
                assert_eq!(actual.parameters(), expected.parameters());
                assert_eq!(actual.message(), expected.message());
            }
            (actual, expected) => panic!("different decoding results: {actual:?}, {expected:?}"),
        }
    }

    #[rstest]
    fn compact_nested_budget_matches_general_decoder(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)] depth: usize,
        #[values(false, true)] empty: bool,
    ) {
        let fields = if empty {
            vec![]
        } else {
            vec![
                StructField::nullable("é", DataType::LONG),
                StructField::not_null("b", DataType::STRING),
            ]
        };
        let mut schema = StructType::try_new(fields).unwrap();
        for _ in 0..depth {
            schema = StructType::try_new([
                StructField::nullable("nested", schema),
                StructField::nullable("sibling", DataType::LONG),
            ])
            .unwrap();
        }
        let json = serde_json::to_string(&schema).unwrap();
        for limit in 0..=(3 * depth + 8) {
            assert_matches_general(&json, limit);
        }
        assert_eq!(parse(&json, 1000).unwrap(), schema);
        assert_eq!(compact_schema(&json, 1000).is_some(), depth < 8);
    }

    #[rstest]
    #[case::metadata(
        r#"{"name":"x","type":"long","nullable":true,"metadata":{"delta.columnMapping.id":1}}"#
    )]
    #[case::escaped_name(r#"{"name":"a\"b","type":"long","nullable":true,"metadata":{}}"#)]
    #[case::escaped_type(r#"{"name":"x","type":"lo\u006eg","nullable":true,"metadata":{}}"#)]
    #[case::reordered(r#"{"type":"long","name":"x","nullable":true,"metadata":{}}"#)]
    #[case::omitted_defaults(r#"{"name":"x","type":"long"}"#)]
    #[case::array(r#"{"name":"x","type":{"type":"array","elementType":"long","containsNull":true},"nullable":true,"metadata":{}}"#)]
    #[case::map(r#"{"name":"x","type":{"type":"map","keyType":"string","valueType":"long","valueContainsNull":true},"nullable":true,"metadata":{}}"#)]
    #[case::extra_field(r#"{"name":"x","type":"long","nullable":true,"metadata":{},"extra":true}"#)]
    #[case::invalid_nullable(r#"{"name":"x","type":"long","nullable":null,"metadata":{}}"#)]
    #[case::unknown_type(r#"{"name":"x","type":"unknown","nullable":true,"metadata":{}}"#)]
    #[case::trailing_comma(r#"{"name":"x","type":"long","nullable":true,"metadata":{}},"#)]
    #[case::duplicate(r#"{"name":"x","type":"long","nullable":true,"metadata":{}},{"name":"x","type":"long","nullable":true,"metadata":{}}"#)]
    #[case::case_duplicate(r#"{"name":"x","type":"long","nullable":true,"metadata":{}},{"name":"X","type":"long","nullable":true,"metadata":{}}"#)]
    fn compact_nested_unsupported_fields_use_general_decoder(#[case] fields: &str) {
        let nested = format!(r#"{{"type":"struct","fields":[{fields}]}}"#);
        let json = format!(
            r#"{{"type":"struct","fields":[{{"name":"parent","type":{nested},"nullable":true,"metadata":{{}}}}]}}"#
        );
        assert!(compact_schema(&json, 1000).is_none());
        for limit in 0..=20 {
            assert_matches_general(&json, limit);
        }
    }

    #[rstest]
    #[case::unicode("é")]
    #[case::unicode_multibyte("字段")]
    fn compact_nested_unicode_and_trailing_input(#[case] name: &str) {
        let schema = StructType::try_new([StructField::nullable(
            "parent",
            StructType::try_new([StructField::nullable(name, DataType::LONG)]).unwrap(),
        )])
        .unwrap();
        let json = serde_json::to_string(&schema).unwrap();
        assert_eq!(compact_schema(&json, 1000).unwrap(), schema);
        for suffix in [" ", "{}", "x", ",", "\n"] {
            let json = format!("{json}{suffix}");
            assert!(compact_schema(&json, 1000).is_none());
            assert_matches_general(&json, 1000);
        }
    }
}
