//! Projects file records before Arrow materializes strings from unrequested fields.

use std::borrow::Cow;
use std::fmt;

use serde::Deserializer;
use serde::de::{DeserializeSeed, Error as _, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::arrow::datatypes::Fields;
use crate::engine::arrow_utils::json_projection::BorrowedKey;

const MIN_INPUT_BYTES: usize = 4096;
const MAX_FIELDS: usize = 64;
const MAX_ROWS: usize = 65536;
const MAX_MEMBERS: usize = 65536;
const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

/// Returns a smaller record stream, or leaves unsupported and dense inputs to the original reader.
///
/// Top-level field order, duplicates, selected raw values and record count are preserved. The
/// complete input is checked for UTF-8 and JSON validity, including surrogate pairs in discarded
/// strings. Unsupported framing and validation failures fall back without producing an error.
pub(super) fn project(input: &[u8], fields: &Fields) -> Option<Vec<u8>> {
    if input.len() < MIN_INPUT_BYTES || fields.is_empty() || fields.len() > MAX_FIELDS {
        return None;
    }
    let input = std::str::from_utf8(input).ok()?;
    if !likely_sparse(input, fields) {
        return None;
    }
    let limit = (input.len() / 2).min(MAX_OUTPUT_BYTES);
    let mut budget = Budget {
        remaining: limit,
        members: MAX_MEMBERS,
    };
    let mut rows = Vec::new();
    for line in input.split_terminator('\n') {
        if line.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r')) {
            continue;
        }
        if rows.len() == MAX_ROWS {
            return None;
        }
        let mut deserializer = serde_json::Deserializer::from_str(line);
        let row = ProjectRow {
            fields,
            budget: &mut budget,
        }
        .deserialize(&mut deserializer)
        .ok()?;
        deserializer.end().ok()?;
        rows.push(row);
    }
    let mut output = Vec::with_capacity(limit - budget.remaining);
    for row in rows {
        match row {
            Row::Null => output.extend_from_slice(b"null"),
            Row::Object(members) => {
                output.push(b'{');
                for (index, (key, value)) in members.into_iter().enumerate() {
                    if index != 0 {
                        output.push(b',');
                    }
                    serde_json::to_writer(&mut output, &key).ok()?;
                    output.push(b':');
                    output.extend_from_slice(value.get().as_bytes());
                }
                output.push(b'}');
            }
        }
        output.push(b'\n');
    }
    Some(output)
}

/// Checks whether this small file contains exactly one object with no requested fields.
pub(super) fn single_unprojected_row(input: &[u8], fields: &Fields) -> bool {
    if input.len() >= MIN_INPUT_BYTES || fields.is_empty() {
        return false;
    }
    let Ok(input) = std::str::from_utf8(input) else {
        return false;
    };
    let mut decoder = serde_json::Deserializer::from_str(input);
    // The opening and closing braces use the entire budget. Any selected member
    // aborts the probe, leaving its value and type validation to the Arrow reader.
    let mut budget = Budget {
        remaining: 3,
        members: 0,
    };
    let row = ProjectRow {
        fields,
        budget: &mut budget,
    }
    .deserialize(&mut decoder);
    matches!(row, Ok(Row::Object(_))) && decoder.end().is_ok()
}

fn likely_sparse(input: &str, fields: &Fields) -> bool {
    // First keys cheaply estimate selectivity for record-oriented files. This only gates the
    // optimization; the complete projection below validates records and enforces the byte budget.
    let mut total = 0;
    let mut discarded = 0;
    for line in input.split_terminator('\n') {
        let content = line.trim_start_matches([' ', '\t', '\r']);
        if content.is_empty() {
            continue;
        }
        let Some(rest) = content.strip_prefix('{') else {
            return true;
        };
        let rest = rest.trim_start_matches([' ', '\t', '\r']);
        let Some(rest) = rest.strip_prefix('"') else {
            return true;
        };
        let Some((key, rest)) = rest.split_once('"') else {
            return true;
        };
        if key.contains('\\') || !rest.trim_start_matches([' ', '\t', '\r']).starts_with(':') {
            return true;
        }
        total += line.len();
        if !fields.iter().any(|field| field.name() == key) {
            discarded += line.len();
        }
    }
    discarded > total / 2
}

enum Row<'a> {
    Null,
    Object(Vec<(Cow<'a, str>, &'a RawValue)>),
}

struct Budget {
    remaining: usize,
    members: usize,
}

impl Budget {
    fn reserve<E: serde::de::Error>(&mut self, bytes: usize) -> Result<(), E> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(|| E::custom("file projection exceeds output budget"))?;
        Ok(())
    }
}

struct ProjectRow<'s, 'b> {
    fields: &'s Fields,
    budget: &'b mut Budget,
}

impl<'de> DeserializeSeed<'de> for ProjectRow<'_, '_> {
    type Value = Row<'de>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Row<'de>, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ProjectRow<'_, '_> {
    type Value = Row<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object or null")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        self.budget.reserve(5)?;
        Ok(Row::Null)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        self.budget.reserve(3)?;
        let mut members = Vec::new();
        while let Some(key) = map.next_key_seed(BorrowedKey)? {
            let value: &RawValue = map.next_value()?;
            if self.fields.iter().any(|field| field.name() == key.as_ref()) {
                let bytes = key
                    .len()
                    .checked_mul(6)
                    .and_then(|size| size.checked_add(value.get().len()))
                    .and_then(|size| size.checked_add(4))
                    .ok_or_else(|| A::Error::custom("file projection exceeds output budget"))?;
                self.budget.reserve(bytes)?;
                self.budget.members = self
                    .budget
                    .members
                    .checked_sub(1)
                    .ok_or_else(|| A::Error::custom("file projection exceeds member budget"))?;
                members.push((key, value));
            } else if value.get().contains("\\u") && !valid_surrogates(value.get()) {
                // RawValue validates JSON syntax but permits unpaired UTF-16 surrogates.
                return Err(A::Error::custom(
                    "discarded JSON has an invalid surrogate pair",
                ));
            }
        }
        Ok(Row::Object(members))
    }
}

fn valid_surrogates(mut input: &str) -> bool {
    while let Some((_, tail)) = input.split_once('\\') {
        let Some(escape) = tail.as_bytes().first() else {
            return false;
        };
        if *escape != b'u' {
            let Some(rest) = tail.get(1..) else {
                return false;
            };
            input = rest;
            continue;
        }
        let Some(digits) = tail.get(1..5) else {
            return false;
        };
        let Ok(code) = u16::from_str_radix(digits, 16) else {
            return false;
        };
        let Some(rest) = tail.get(5..) else {
            return false;
        };
        input = match code {
            0xD800..=0xDBFF => {
                let Some(pair) = rest.strip_prefix("\\u") else {
                    return false;
                };
                let Some(digits) = pair.get(..4) else {
                    return false;
                };
                let Ok(low) = u16::from_str_radix(digits, 16) else {
                    return false;
                };
                if !(0xDC00..=0xDFFF).contains(&low) {
                    return false;
                }
                let Some(rest) = pair.get(4..) else {
                    return false;
                };
                rest
            }
            0xDC00..=0xDFFF => return false,
            _ => rest,
        };
    }
    true
}

#[cfg(test)]
mod tests;
