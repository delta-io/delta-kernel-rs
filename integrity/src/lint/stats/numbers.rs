use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::array::{Array, ArrayRef, StringArray, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;

use crate::lint::RawValue;

pub(super) type Tokens = BTreeMap<Vec<String>, String>;

/// Arrow's string decoder retains JSON numeric token bytes; these are never semantic string cells.
pub(super) fn tokens(text: &str, raw: &RawValue) -> Option<Tokens> {
    let fields = number_fields(raw)?;
    let mut reader = ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .with_coerce_primitive(true)
        .build(Cursor::new(text.as_bytes()))
        .ok()?;
    let batch = reader.next()?.ok()?;
    let root: ArrayRef = Arc::new(StructArray::from(batch));
    let mut tokens = Tokens::new();
    collect(&root, &mut Vec::new(), &mut tokens);
    Some(tokens)
}

pub(super) fn same(
    left: &RawValue,
    right: &RawValue,
    a: &Tokens,
    b: &Tokens,
    path: &mut Vec<String>,
) -> Option<bool> {
    match (left, right) {
        (RawValue::Object(left), RawValue::Object(right)) => {
            let l = left.iter().map(|(k, v)| (k, v)).collect::<BTreeMap<_, _>>();
            let r = right
                .iter()
                .map(|(k, v)| (k, v))
                .collect::<BTreeMap<_, _>>();
            if l.len() != left.len() || r.len() != right.len() {
                return None;
            }
            if l.keys().ne(r.keys()) {
                return Some(false);
            }
            for (key, value) in l {
                path.push(key.clone());
                let equal = same(value, r.get(key)?, a, b, path);
                path.pop();
                if equal != Some(true) {
                    return equal;
                }
            }
            Some(true)
        }
        (RawValue::Number(_), RawValue::Number(_)) => {
            Some(normalize(a.get(path)?)? == normalize(b.get(path)?)?)
        }
        _ => Some(left == right),
    }
}

pub(super) fn decimal_fits(token: &str, precision: u8, scale: i8) -> Option<bool> {
    let (_, digits, power) = normalize(token)?;
    if digits == "0" {
        return Some(true);
    }
    let scaled = power.checked_add(scale.into())?;
    Some(
        scaled >= 0
            && i64::try_from(digits.len()).ok()?.checked_add(scaled)? <= i64::from(precision),
    )
}

fn normalize(token: &str) -> Option<(bool, String, i64)> {
    let (negative, token) = token
        .strip_prefix('-')
        .map_or((false, token), |s| (true, s));
    let (mantissa, exponent) = token
        .split_once(['e', 'E'])
        .map_or(Some((token, 0)), |(m, e)| {
            e.parse::<i64>().ok().map(|e| (m, e))
        })?;
    let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let mut power = exponent.checked_sub(i64::try_from(fraction).ok()?)?;
    let mut digits = mantissa.replace('.', "").trim_start_matches('0').to_owned();
    if digits.is_empty() {
        return Some((false, "0".into(), 0));
    }
    while digits.ends_with('0') {
        digits.pop();
        power = power.checked_add(1)?;
    }
    Some((negative, digits, power))
}

fn number_fields(raw: &RawValue) -> Option<Vec<Field>> {
    let RawValue::Object(members) = raw else {
        return None;
    };
    let mut fields = BTreeMap::new();
    for (key, value) in members {
        let dtype = match value {
            RawValue::Number(_) => DataType::Utf8,
            RawValue::Object(_) => DataType::Struct(number_fields(value)?.into()),
            _ => continue,
        };
        if fields.insert(key, Field::new(key, dtype, true)).is_some() {
            return None;
        }
    }
    Some(fields.into_values().collect())
}

fn collect(array: &ArrayRef, path: &mut Vec<String>, tokens: &mut Tokens) {
    if let Some(array) = array.as_any().downcast_ref::<StructArray>() {
        for (field, column) in array.fields().iter().zip(array.columns()) {
            path.push(field.name().clone());
            collect(column, path, tokens);
            path.pop();
        }
    } else if let Some(array) = array.as_any().downcast_ref::<StringArray>()
        && !array.is_null(0)
    {
        tokens.insert(path.clone(), array.value(0).into());
    }
}
