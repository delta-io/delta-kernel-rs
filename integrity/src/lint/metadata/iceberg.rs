//! Point predicates over shared source-qualified canonical schema inputs.
use super::fields::{self, FieldProvider};
use crate::lint::Location;
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField};
use sqlparser::ast::{Expr, UnaryOperator, Value};
use std::collections::BTreeMap;
use std::sync::LazyLock;
/// Checks the iceberg schema point contract.
pub(in crate::lint) fn schema() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_schema)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the iceberg ids point contract.
pub(in crate::lint) fn ids() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_ids)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Resolves compatibility applicability using independent feature and activation evidence.
pub(super) fn active(fields: &fields::Fields, version: u8, d: &mut Diagnostics<'_, '_>) -> bool {
    let key = format!("delta.enableIcebergCompatV{version}");
    match fields.enabled(&key, d) {
        Some(true) => {}
        Some(false) => {
            fields.property(&key, |_, d| d.inapplicable_here(), d);
            return false;
        }
        None => return false,
    }
    match fields.supports(&format!("icebergCompatV{version}"), d) {
        Some(true) => true,
        Some(false) => {
            d.inapplicable_here();
            false
        }
        None => false,
    }
}

/// Applies recursive compatibility to a canonical named or unnamed type occurrence.
pub(super) fn compatible_type(dtype: &DataType, version: u8, d: &mut Diagnostics<'_, '_>) {
    let allowed = if version == 1 {
        !matches!(
            dtype,
            DataType::Array(_) | DataType::Map(_) | DataType::Primitive(PrimitiveType::Void)
        )
    } else {
        match dtype {
            DataType::Primitive(PrimitiveType::Void) => false,
            DataType::Variant(_) => version == 3,
            DataType::Primitive(kind) => matches!(
                kind,
                PrimitiveType::Byte
                    | PrimitiveType::Short
                    | PrimitiveType::Integer
                    | PrimitiveType::Long
                    | PrimitiveType::Float
                    | PrimitiveType::Double
                    | PrimitiveType::String
                    | PrimitiveType::Binary
                    | PrimitiveType::Boolean
                    | PrimitiveType::Timestamp
                    | PrimitiveType::TimestampNtz
                    | PrimitiveType::Date
                    | PrimitiveType::Decimal(_)
            ),
            DataType::Array(_) | DataType::Map(_) | DataType::Struct(_) => true,
            _ => false,
        }
    };
    let name = match dtype {
        DataType::Primitive(kind) => kind.to_string(),
        DataType::Variant(_) => "variant".into(),
        DataType::Array(_) => "array".into(),
        DataType::Map(_) => "map".into(),
        DataType::Struct(_) => "struct".into(),
        _ => {
            d.gap_here("logical type extension compatibility is unverified");
            return;
        }
    };
    if version == 3
        && (name.starts_with("geometry(")
            || name.starts_with("geography(")
            || name.contains("nanos"))
    {
        d.gap_here("geospatial/nanosecond parameters require an unverified producer contract");
    } else if allowed {
        d.evaluated_here();
    } else {
        d.violation_here(
            &format!("Iceberg V{version} compatible recursive type"),
            name,
        );
    }
}

fn check_schema(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    for version in 1..=3 {
        if active(state.fields(), version, d) {
            state.fields().schemas(
                |schema, d| {
                    schema.each_type(
                        &mut (),
                        |_, dtype, _, d| compatible_type(dtype, version, d),
                        d,
                    );
                },
                d,
            );
            if version == 3 {
                state.fields().write_defaults(write_default, d);
            }
        }
    }
}

fn check_ids(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    for version in 1..=3 {
        if !active(state.fields(), version, d) || version < 2 {
            continue;
        }
        state.fields().schemas(
            |schema, d| {
                let mut ids = (BTreeMap::<i64, Vec<Location>>::new(), 0_i64);
                schema.identities(&mut ids, |_, id, _, seen, d| record_id(id, seen, d), d);
                let mut physical = BTreeMap::<Vec<String>, Option<String>>::new();
                schema.each_field(&mut physical, physical_field, d);
                let mut required = (physical, BTreeMap::<Vec<String>, Vec<String>>::new());
                schema.each_type(
                    &mut required,
                    |path, dtype, local, d| {
                        required_collections(path, dtype, &local.0, &mut local.1, d);
                    },
                    d,
                );
                let mut local = (ids, required.1);
                schema.nested_allocations(
                    &mut local,
                    |path, names, local, d| required_keys(path, names, &local.1, d),
                    |_, _, _, _, _| {},
                    d,
                );
                schema.nested_ids(&mut local.0, record_id, d);
                state.fields().property(
                    "delta.columnMapping.maxColumnId",
                    |declared, d| match declared.and_then(|text| text.parse::<i64>().ok()) {
                        Some(value) if value < local.0.1 => d.violation_here(
                            "column-mapping maximum includes named and nested collection IDs",
                            format!("{value} < {}", local.0.1),
                        ),
                        Some(_) => d.evaluated_here(),
                        None => d.gap_here("allocation watermark cannot be established"),
                    },
                    d,
                );
            },
            d,
        );
    }
}

fn record_id(id: i64, seen: &mut (BTreeMap<i64, Vec<Location>>, i64), d: &mut Diagnostics<'_, '_>) {
    if i32::try_from(id).is_err() {
        d.violation_here(
            "signed 32-bit collection or column identifier",
            id.to_string(),
        );
    }
    if let Some(first) = seen.0.get(&id) {
        d.violation_related(
            first,
            "globally distinct named and collection identifiers",
            &format!("identifier {id} is repeated"),
        );
    } else {
        seen.0.insert(id, d.origins_here());
    }
    seen.1 = seen.1.max(id);
    d.evaluated_here();
}

fn physical_field(
    path: &[String],
    field: &StructField,
    physical: &mut BTreeMap<Vec<String>, Option<String>>,
    d: &mut Diagnostics<'_, '_>,
) {
    let name = match field.metadata().get("delta.columnMapping.physicalName") {
        Some(MetadataValue::String(name)) => Some(name.clone()),
        _ => None,
    };
    if name.is_none() && matches!(field.data_type(), DataType::Array(_) | DataType::Map(_)) {
        d.gap_here("collection paths require their nearest named field's physical name");
    }
    physical.insert(path.to_vec(), name);
}

fn required_collections(
    path: &[String],
    dtype: &DataType,
    physical: &BTreeMap<Vec<String>, Option<String>>,
    required: &mut BTreeMap<Vec<String>, Vec<String>>,
    d: &mut Diagnostics<'_, '_>,
) {
    let children: &[&str] = match dtype {
        DataType::Array(_) => &["element"],
        DataType::Map(_) => &["key", "value"],
        _ => return,
    };
    let Some((owner, physical)) = (0..=path.len())
        .rev()
        .find_map(|len| physical.get_key_value(&path[..len]))
    else {
        d.gap_here("collection paths require their nearest named field's physical name");
        return;
    };
    let Some(physical) = physical.as_deref() else {
        d.gap_here("collection paths require their nearest named field's physical name");
        return;
    };
    for child in children {
        let mut parts = vec![physical];
        parts.extend(path[owner.len()..].iter().map(String::as_str));
        parts.push(child);
        required
            .entry(owner.clone())
            .or_default()
            .push(parts.join("."));
    }
}

fn required_keys(
    path: &[String],
    names: &[String],
    required: &BTreeMap<Vec<String>, Vec<String>>,
    d: &mut Diagnostics<'_, '_>,
) {
    if let Some(required) = required.get(path) {
        for name in required {
            if !names.contains(name) {
                d.violation_here(
                    &format!("nested collection id for {name}"),
                    "required id absent",
                );
            }
        }
    }
}

fn write_default(target: &DataType, expr: &Expr, text: &str, d: &mut Diagnostics<'_, '_>) {
    match sql_literal(expr, target, text) {
        Some(true) => d.evaluated_here(),
        Some(false) => d.violation_here(
            "Iceberg V3 literal write default",
            "parsed SQL expression is not a literal value",
        ),
        None => d.gap_here("V3 target-specific literal form cannot be established"),
    }
}

fn sql_literal(expr: &Expr, target: &DataType, text: &str) -> Option<bool> {
    if !matches!(
        target,
        DataType::Variant(_)
            | DataType::Primitive(
                PrimitiveType::Byte
                    | PrimitiveType::Short
                    | PrimitiveType::Integer
                    | PrimitiveType::Long
                    | PrimitiveType::Float
                    | PrimitiveType::Double
                    | PrimitiveType::Decimal(_)
                    | PrimitiveType::Date
                    | PrimitiveType::Timestamp
                    | PrimitiveType::TimestampNtz
                    | PrimitiveType::String
                    | PrimitiveType::Binary
                    | PrimitiveType::Boolean
                    | PrimitiveType::Void
            )
    ) {
        return None;
    }
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Null => Some(true),
            Value::HexStringLiteral(hex) if target == &DataType::BINARY => hex
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
                .then_some(true),
            Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)
                if matches!(
                    target,
                    DataType::Primitive(PrimitiveType::String | PrimitiveType::Binary)
                ) =>
            {
                Some(true)
            }
            Value::Boolean(_) if target == &DataType::BOOLEAN => Some(true),
            Value::Number(..) => numeric_literal(text, target),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(value) if matches!(value.value, Value::Number(..)) => {
                numeric_literal(text, target)
            }
            _ => None,
        },
        Expr::BinaryOp { .. } | Expr::Function(_) => Some(false),
        _ => None,
    }
}

fn numeric_literal(text: &str, target: &DataType) -> Option<bool> {
    let supported = match target {
        DataType::Primitive(PrimitiveType::Long) => text.parse::<i64>().is_ok(),
        DataType::Primitive(
            PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer,
        ) => text.parse::<i32>().is_ok(),
        DataType::Primitive(PrimitiveType::Float) => text.parse::<f32>().is_ok(),
        DataType::Primitive(PrimitiveType::Double) => text.parse::<f64>().is_ok(),
        _ => false,
    };
    supported.then_some(true)
}
