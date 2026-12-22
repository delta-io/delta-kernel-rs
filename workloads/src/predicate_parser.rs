//! Parses SQL WHERE clause expressions into kernel [`KPred`] types.
//!
//! Supports a subset of SQL sufficient for workload predicates:
//! - Binary comparisons: `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`
//! - Null-safe equals: `<=>`
//! - Logical operators: `AND`, `OR`, `NOT`
//! - Arithmetic operators: `+`, `-`, `*`, `/`, `%`
//! - `IS NULL`, `IS NOT NULL`
//! - `IN (...)`, `NOT IN (...)`
//! - `BETWEEN ... AND ...`
//! - Column references and literal values (integers, floats, strings, booleans)
//! - Typed literals: `DATE'...'`, `TIMESTAMP'...'`, `TIMESTAMP_NTZ'...'`
//! - Numeric literal casts to integer types and `FLOAT`
//!
//! Unsupported (returns error): `LIKE`, function calls (`HEX`, `size`, `length`),
//! `TIME '...'` typed literals.
//!
//! # Type resolution
//!
//! This module uses bidirectional type checking to infer the correct types for literals and to
//! verify that the resulting predicate is well-typed. Bidirectional type checking has two modes:
//!
//! 1) **Type synthesis**: Given an expression, try to infer its type. For example, given a schema
//!    where `int_col` has type `Integer`, the column reference `int_col` synthesizes to `Integer`.
//!    Synthesis returns `Some(type)` for unambiguous types, or `None` when the type is ambiguous.
//!
//! 2) **Type checking**: Given an expression and a target type, check that the expression can
//!    resolve to that type. For example, the literal `5` will successfully type check against
//!    `Integer`, `Short`, or `Long`, but will fail against `String`.
//!
//! The predicate parser uses synthesis and checking to correctly resolve the types of literals so
//! that predicates are well-formed. Consider the predicate `double_col > 3.14`:
//!
//! 1) Synthesize the LHS `double_col`. The schema lookup determines the type is `Double`.
//! 2) Synthesize the RHS `3.14`. The type is ambiguous (`Float` or `Double`), so synthesis returns
//!    `None`.
//! 3) Since LHS has a concrete type (`Double`) and RHS is ambiguous, use `Double` as the target.
//! 4) Type check both sides against `Double`, producing `Column("double_col")` on the LHS and
//!    `Scalar::Double(3.14)` on the RHS.
//! 5) Return the resolved predicate: `Predicate::gt(Column("double_col"), Scalar::Double(3.14))`

use std::borrow::Cow;

use bigdecimal::BigDecimal;
// Imports use a naming convention to distinguish kernel types from sqlparser types:
// - K-prefix: Kernel types (KExpr, KPred, KBinOp, KPredOp)
// - P-prefix: Parser/sqlparser types (PExpr, PBinOp, PUnaryOp, PVal)
use delta_kernel::expressions::{
    ArrayData, BinaryExpressionOp as KBinOp, BinaryPredicateOp as KPredOp, ColumnName,
    Expression as KExpr, Predicate as KPred, Scalar, lit, null_lit,
};
use delta_kernel::schema::{ArrayType, DataType, DecimalType, PrimitiveType, Schema};
use itertools::Itertools as _;
use sqlparser::ast::{
    BinaryOperator as PBinOp, DataType as PDataType, Expr as PExpr, UnaryOperator as PUnaryOp,
    Value as PVal,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

/// Preprocesses SQL to replace `TIMESTAMP_NTZ` with `TIMESTAMP` since sqlparser doesn't
/// recognize `TIMESTAMP_NTZ`.
///
/// The actual type (Timestamp vs TimestampNtz) is determined by schema-based type inference
/// (the column's type determines parsing).
///
/// Note: This may incorrectly match `TIMESTAMP_NTZ` inside string literals
/// (e.g., `str_col = 'TIMESTAMP_NTZ is cool'`), but this is acceptable for benchmark
/// predicates which don't contain such edge cases.
fn preprocess_timestamp_ntz(input: &str) -> Cow<'_, str> {
    if input.contains("TIMESTAMP_NTZ") {
        Cow::Owned(input.replace("TIMESTAMP_NTZ", "TIMESTAMP"))
    } else {
        Cow::Borrowed(input)
    }
}

/// Parses a SQL WHERE clause expression string into a kernel [`KPred`] with type checking.
///
/// Performs bidirectional type checking using the provided schema:
/// - Column types are looked up in the schema
/// - Literals are checked against expected types from columns
/// - Type mismatches produce detailed error messages
///
/// # Note
///
/// `TIMESTAMP_NTZ` literals are preprocessed by stripping the prefix, since sqlparser doesn't
/// recognize this keyword. This preprocessing uses simple string matching and may incorrectly
/// match `TIMESTAMP_NTZ` inside string literals (e.g., `str_col = 'TIMESTAMP_NTZ is cool'`).
/// This is acceptable for benchmark predicates which don't contain such edge cases.
///
/// # Example
/// ```ignore
/// let schema = Schema::try_new(vec![
///     StructField::not_null("id", DataType::LONG),
///     StructField::not_null("name", DataType::STRING),
/// ])?;
/// let pred = parse_predicate("id < 500 AND name = 'alice'", &schema).unwrap();
/// ```
pub fn parse_predicate(sql: &str, schema: &Schema) -> Result<KPred, Box<dyn std::error::Error>> {
    let sql = preprocess_timestamp_ntz(sql);
    let dialect = GenericDialect {};
    let expr = Parser::new(&dialect)
        .try_with_sql(&sql)?
        .parse_expr()
        .map_err(|e| format!("Failed to parse predicate: {e}"))?;
    expr_to_predicate(schema, &expr)
}

/// Parses the right-hand side of a DAT update assignment using the target column type.
pub fn parse_assignment(
    sql: &str,
    schema: &Schema,
    target: &DataType,
) -> Result<KExpr, Box<dyn std::error::Error>> {
    let sql = preprocess_timestamp_ntz(sql);
    let mut parser = Parser::new(&GenericDialect {}).try_with_sql(&sql)?;
    let expr = parser.parse_expr()?;
    parser.expect_token(&sqlparser::tokenizer::Token::EOF)?;
    check_expr(schema, target, &expr)
}

////////////////////////////////////////////////////////////////////////
// Typed (bidirectional) conversion functions
////////////////////////////////////////////////////////////////////////

/// Tries to infer an expression's type, returning both the KExpr and its DataType.
///
/// Returns `None` if the expression needs type context, such as an untyped numeric, string, or
/// null literal.
fn synthesize_expr(schema: &Schema, expr: &PExpr) -> Option<(KExpr, DataType)> {
    match expr {
        PExpr::Identifier(ident) => {
            let ty = schema.field(ident.value.as_str())?.data_type().clone();
            let expr = KExpr::column([ident.value.clone()]);
            Some((expr, ty))
        }
        PExpr::CompoundIdentifier(parts) => {
            let col_name = ColumnName::new(parts.iter().map(|p| p.value.clone()));
            let ty = schema.field_at(&col_name).ok()?.data_type().clone();
            let expr = KExpr::column(parts.iter().map(|p| p.value.clone()));
            Some((expr, ty))
        }
        PExpr::Value(v) => match &v.value {
            PVal::Boolean(b) => Some((lit(*b), DataType::BOOLEAN)),
            _ => None, // Numeric, string, null need type context
        },
        // Typed literals need type context from the other side of comparison
        // because TIMESTAMP and TIMESTAMP_NTZ use the same syntax after preprocessing
        PExpr::TypedString { .. } => None,
        PExpr::Cast {
            expr, data_type, ..
        } => {
            let target = sql_cast_type(data_type)?;
            if !is_numeric_literal(expr) {
                return None;
            }
            let expr = check_expr(schema, &target, expr).ok()?;
            Some((expr, target))
        }
        PExpr::Nested(inner) => synthesize_expr(schema, inner),
        PExpr::BinaryOp { left, op, right } => {
            let (l, r, ty) = synthesize_binary_exprs(schema, left, right).ok()?;
            let expr = match op {
                PBinOp::Plus => KExpr::binary(KBinOp::Plus, l, r),
                PBinOp::Minus => KExpr::binary(KBinOp::Minus, l, r),
                PBinOp::Multiply => KExpr::binary(KBinOp::Multiply, l, r),
                PBinOp::Divide => KExpr::binary(KBinOp::Divide, l, r),
                // Modulo: a % b = a - (b * (a / b))
                // This relies on kernel's Divide producing integer division for integer types,
                // which truncates toward zero (like Rust/C, matching Spark behavior).
                // Examples:
                //   7 % 3  =  7 - (3 * (7 / 3))  =  7 - (3 * 2)  =  1
                //  -7 % 3  = -7 - (3 * (-7 / 3)) = -7 - (3 * -2) = -1
                //   7 % -3 =  7 - (-3 * (7 / -3)) = 7 - (-3 * -2) = 1
                PBinOp::Modulo => {
                    let a_div_b = KExpr::binary(KBinOp::Divide, l.clone(), r.clone());
                    let b_times_quotient = KExpr::binary(KBinOp::Multiply, r, a_div_b);
                    KExpr::binary(KBinOp::Minus, l, b_times_quotient)
                }
                _ => return None,
            };
            Some((expr, ty))
        }
        _ => None,
    }
}

fn is_numeric_literal(expr: &PExpr) -> bool {
    match expr {
        PExpr::Value(value) => matches!(value.value, PVal::Number(_, _)),
        PExpr::Nested(inner) => is_numeric_literal(inner),
        PExpr::UnaryOp {
            op: PUnaryOp::Minus,
            expr: inner,
        } => is_numeric_literal(inner),
        _ => false,
    }
}

fn sql_cast_type(data_type: &PDataType) -> Option<DataType> {
    match data_type {
        PDataType::TinyInt(None) => Some(DataType::BYTE),
        PDataType::SmallInt(None) => Some(DataType::SHORT),
        PDataType::Int(None) | PDataType::Integer(None) => Some(DataType::INTEGER),
        PDataType::BigInt(None) => Some(DataType::LONG),
        PDataType::Float(None) => Some(DataType::FLOAT),
        PDataType::Custom(name, modifiers) if modifiers.is_empty() && name.0.len() == 1 => {
            match name.0[0].as_ident()?.value.to_ascii_uppercase().as_str() {
                "BYTE" => Some(DataType::BYTE),
                "SHORT" => Some(DataType::SHORT),
                "LONG" => Some(DataType::LONG),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Checks that an expression has the expected type, returning the typed KExpr.
fn check_expr(
    schema: &Schema,
    expected_ty: &DataType,
    expr: &PExpr,
) -> Result<KExpr, Box<dyn std::error::Error>> {
    match expr {
        PExpr::Value(_) => check_literal(expected_ty, expr, false),
        PExpr::UnaryOp {
            op: PUnaryOp::Minus,
            expr: inner,
        } => check_literal(expected_ty, inner, true),
        // Typed literals like DATE'2024-01-01' and TIMESTAMP '2024-01-01 00:00:00'
        // Use expected_ty from column to parse with correct type (Timestamp vs TimestampNtz)
        PExpr::TypedString { value, .. } => {
            let (PVal::SingleQuotedString(s) | PVal::DoubleQuotedString(s)) = value else {
                return Err(format!("Invalid typed string value: {value}").into());
            };
            let DataType::Primitive(prim) = expected_ty else {
                return Err(
                    format!("Typed literal cannot be used for type: {expected_ty:?}").into(),
                );
            };
            Ok(lit(prim.parse_scalar(s).map_err(|e| e.to_string())?))
        }
        PExpr::Nested(inner) => check_expr(schema, expected_ty, inner),
        _ => {
            // Kernel expressions must have the exact resolved type. Accepting a merely
            // widenable expression here would produce mixed-width predicates.
            let (e, actual_ty) = synthesize_expr(schema, expr)
                .ok_or_else(|| format!("Cannot determine type for: {expr}"))?;
            if actual_ty == *expected_ty {
                Ok(e)
            } else {
                Err(format!("Type mismatch: expected {expected_ty:?}, got {actual_ty:?}").into())
            }
        }
    }
}

/// Checks a literal expression against an expected type and converts it to that type.
/// Uses kernel's `PrimitiveType::parse_scalar` for parsing.
fn check_literal(
    expected_ty: &DataType,
    expr: &PExpr,
    is_negative: bool,
) -> Result<KExpr, Box<dyn std::error::Error>> {
    let value = match expr {
        PExpr::Nested(inner) => return check_literal(expected_ty, inner, is_negative),
        PExpr::Value(value) => &value.value,
        _ => return Err(format!("Unsupported literal: {expr}").into()),
    };

    // Local import to avoid conflict with Scalar::* variants (Long, Integer, etc.) used in tests
    use PrimitiveType::*;
    match (expected_ty, value) {
        (DataType::Primitive(Decimal(dtype)), PVal::Number(n, _)) => {
            let sign = if is_negative { "-" } else { "" };
            let scalar = parse_decimal_literal(&format!("{sign}{n}"), dtype)?;
            Ok(lit(scalar))
        }
        // Numeric literals - only for numeric primitive types
        (
            DataType::Primitive(prim @ (Byte | Short | Integer | Long | Float | Double)),
            PVal::Number(n, _),
        ) => {
            let raw = format!("{}{n}", if is_negative { "-" } else { "" });
            let scalar = prim.parse_scalar(&raw).map_err(|e| e.to_string())?;
            if matches!(&scalar, Scalar::Float(value) if !value.is_finite()) {
                return Err(format!("Non-finite float literal: {raw}").into());
            }
            Ok(lit(scalar))
        }

        // SQL string literals are values, while parse_scalar follows partition serialization and
        // treats an empty string as null. Preserve empty strings in predicates.
        (
            DataType::Primitive(String),
            PVal::SingleQuotedString(s) | PVal::DoubleQuotedString(s),
        ) => Ok(lit(Scalar::String(s.clone()))),
        (
            DataType::Primitive(Binary),
            PVal::SingleQuotedString(s) | PVal::DoubleQuotedString(s),
        ) if s.is_empty() => Ok(lit(Scalar::Binary(Vec::new()))),

        // Other quoted literals use parse_scalar for Date, Timestamp, and similar types.
        (DataType::Primitive(prim), PVal::SingleQuotedString(s) | PVal::DoubleQuotedString(s)) => {
            let scalar = prim.parse_scalar(s).map_err(|e| e.to_string())?;
            Ok(lit(scalar))
        }

        // Boolean literals
        (DataType::Primitive(Boolean), PVal::Boolean(b)) => Ok(lit(*b)),

        // NULL can be any type
        (ty, PVal::Null) => Ok(null_lit(ty.clone())),

        // Type mismatches
        (expected, actual) => Err(format!(
            "Type mismatch: cannot use {:?} for column of type {:?}",
            actual, expected
        )
        .into()),
    }
}

/// Converts a SQL decimal literal into a Kernel scalar without rounding.
///
/// For example, `1.5` has one digit after the decimal point, so its scale is one. A
/// `DECIMAL(10,2)` needs a scale of two, so the equivalent unscaled value is `150`.
fn parse_decimal_literal(value: &str, dtype: &DecimalType) -> Result<Scalar, String> {
    let decimal = value
        .parse::<BigDecimal>()
        .map_err(|error| error.to_string())?;
    if decimal == 0 {
        return Scalar::decimal(0, dtype.precision(), dtype.scale())
            .map_err(|error| error.to_string());
    }
    let target_scale = i64::from(dtype.scale());
    let source_scale = decimal.fractional_digit_count();
    let scale_difference = source_scale.abs_diff(target_scale);

    // Avoid asking BigDecimal to allocate a power of ten larger than the final value can hold.
    if source_scale < target_scale
        && decimal.digits().saturating_add(scale_difference) > u64::from(dtype.precision())
    {
        return Err(format!(
            "Decimal literal exceeds precision {}: {value}",
            dtype.precision()
        ));
    }
    if source_scale > target_scale && scale_difference >= decimal.digits() {
        return Err(format!(
            "Decimal literal has more than {} fractional digits: {value}",
            dtype.scale()
        ));
    }

    let rescaled = decimal.with_scale(target_scale);
    if rescaled != decimal {
        return Err(format!(
            "Decimal literal has more than {} fractional digits: {value}",
            dtype.scale()
        ));
    }
    let (unscaled, scale) = rescaled.into_bigint_and_exponent();
    debug_assert_eq!(scale, target_scale);
    let unscaled = unscaled
        .to_string()
        .parse::<i128>()
        .map_err(|error| error.to_string())?;
    Scalar::decimal(unscaled, dtype.precision(), dtype.scale()).map_err(|error| error.to_string())
}

/// Synthesizes both operands of a binary operation and resolves their shared type.
/// Returns `Ok((left_expr, right_expr, common_type))` on success.
fn synthesize_binary_exprs(
    schema: &Schema,
    left: &PExpr,
    right: &PExpr,
) -> Result<(KExpr, KExpr, DataType), Box<dyn std::error::Error>> {
    let l_syn = synthesize_expr(schema, left);
    let r_syn = synthesize_expr(schema, right);

    let common_ty = match (&l_syn, &r_syn) {
        (Some((_, l_ty)), Some((_, r_ty))) if l_ty == r_ty => l_ty.clone(),
        (Some((_, l_ty)), Some((_, r_ty))) => {
            // TODO: Support compatible numeric types by casting the narrower expression to the
            // shared wider type before constructing the Kernel expression.
            return Err(format!("Type mismatch: cannot compare {l_ty:?} with {r_ty:?}").into());
        }
        (Some((_, ty)), None) | (None, Some((_, ty))) => ty.clone(),
        (None, None) => {
            return Err(format!("Cannot determine types for: {left:?} and {right:?}").into());
        }
    };

    // Type check ambiguous literals against the resolved type. Synthesized expressions must
    // already have that exact type.
    let l = check_expr(schema, &common_ty, left)?;
    let r = check_expr(schema, &common_ty, right)?;

    Ok((l, r, common_ty))
}

/// Converts a sqlparser AST expression into a kernel [`KPred`] with type checking.
fn expr_to_predicate(schema: &Schema, expr: &PExpr) -> Result<KPred, Box<dyn std::error::Error>> {
    match expr {
        PExpr::BinaryOp { left, op, right } => binary_op_to_predicate(schema, left, op, right),
        PExpr::UnaryOp {
            op: PUnaryOp::Not,
            expr,
        } => Ok(KPred::not(expr_to_predicate(schema, expr)?)),
        PExpr::IsNull(e) | PExpr::IsNotNull(e) => {
            let (col_expr, _) = synthesize_expr(schema, e)
                .ok_or_else(|| format!("Cannot synthesize type for IS NULL operand: {e}"))?;
            match expr {
                PExpr::IsNull(_) => Ok(KPred::is_null(col_expr)),
                _ => Ok(KPred::is_not_null(col_expr)),
            }
        }
        PExpr::Nested(inner) => expr_to_predicate(schema, inner),
        PExpr::Value(v) => match &v.value {
            PVal::Boolean(b) => Ok(KPred::literal(*b)),
            _ => Err(format!("Unsupported literal in predicate position: {v}").into()),
        },
        PExpr::Identifier(_) | PExpr::CompoundIdentifier(_) => {
            let (col_expr, _) =
                synthesize_expr(schema, expr).ok_or_else(|| format!("Unknown column: {expr}"))?;
            Ok(KPred::from_expr(col_expr))
        }
        PExpr::InList {
            expr,
            list,
            negated,
        } => in_list_to_pred(schema, expr, list, *negated),
        PExpr::Between {
            expr,
            negated,
            low,
            high,
        } => between_to_pred(schema, expr, *negated, low, high),
        _ => Err(format!("Unsupported expression: {expr}").into()),
    }
}

/// Converts a binary comparison into a kernel [`KPred`] with bidirectional type checking.
fn binary_op_to_predicate(
    schema: &Schema,
    left: &PExpr,
    op: &PBinOp,
    right: &PExpr,
) -> Result<KPred, Box<dyn std::error::Error>> {
    match op {
        PBinOp::Eq
        | PBinOp::NotEq
        | PBinOp::Lt
        | PBinOp::LtEq
        | PBinOp::Gt
        | PBinOp::GtEq
        | PBinOp::Spaceship => {
            let (l, r, _) = synthesize_binary_exprs(schema, left, right)?;
            Ok(match op {
                PBinOp::Eq => KPred::eq(l, r),
                PBinOp::NotEq => KPred::ne(l, r),
                PBinOp::Lt => KPred::lt(l, r),
                PBinOp::LtEq => KPred::le(l, r),
                PBinOp::Gt => KPred::gt(l, r),
                PBinOp::GtEq => KPred::ge(l, r),
                PBinOp::Spaceship => KPred::not(KPred::distinct(l, r)),
                _ => unreachable!(),
            })
        }
        PBinOp::And => {
            let l = expr_to_predicate(schema, left)?;
            let r = expr_to_predicate(schema, right)?;
            Ok(KPred::and(l, r))
        }
        PBinOp::Or => {
            let l = expr_to_predicate(schema, left)?;
            let r = expr_to_predicate(schema, right)?;
            Ok(KPred::or(l, r))
        }
        _ => Err(format!("Unsupported binary operator: {op}").into()),
    }
}

/// Converts an IN/NOT IN list into a kernel [`KPred`] with type checking.
fn in_list_to_pred(
    schema: &Schema,
    expr: &PExpr,
    list: &[PExpr],
    negated: bool,
) -> Result<KPred, Box<dyn std::error::Error>> {
    let (col_expr, col_ty) = synthesize_expr(schema, expr)
        .ok_or_else(|| format!("IN requires a column, got: {expr}"))?;

    let scalars: Vec<Scalar> = list
        .iter()
        .map(|e| -> Result<_, Box<dyn std::error::Error>> {
            match check_expr(schema, &col_ty, e)? {
                KExpr::Literal(s) => Ok(s),
                _ => Err(format!("IN list elements must be literals, got: {e}").into()),
            }
        })
        .try_collect()?;

    // Check if any scalar is null to determine array nullability
    let contains_null = scalars.iter().any(|s| s.is_null());
    let array_data = ArrayData::try_new(ArrayType::new(col_ty, contains_null), scalars)?;
    let pred = KPred::binary(KPredOp::In, col_expr, lit(array_data));
    Ok(if negated { KPred::not(pred) } else { pred })
}

/// Converts BETWEEN into `col >= low AND col <= high` with type checking.
fn between_to_pred(
    schema: &Schema,
    expr: &PExpr,
    negated: bool,
    low: &PExpr,
    high: &PExpr,
) -> Result<KPred, Box<dyn std::error::Error>> {
    let (expr_checked, low_checked, common_ty) = synthesize_binary_exprs(schema, expr, low)?;
    let high_checked = check_expr(schema, &common_ty, high)?;

    let pred = KPred::and(
        KPred::ge(expr_checked.clone(), low_checked),
        KPred::le(expr_checked, high_checked),
    );
    Ok(if negated { KPred::not(pred) } else { pred })
}

#[cfg(test)]
mod tests {
    use delta_kernel::expressions::Scalar::*;
    use delta_kernel::expressions::{col, expr};
    use delta_kernel::schema::{Schema, StructField, schema};
    use rstest::rstest;

    use super::*;

    /// Test schema with columns for all test cases.
    fn test_schema() -> Schema {
        schema! {
            nullable "id": LONG,
            nullable "a": LONG,
            nullable "b": LONG,
            nullable "c": LONG,
            nullable "name": STRING,
            nullable "value": LONG,
            nullable "flag": BOOLEAN,
            nullable "partCol": LONG,
            nullable "version_tag": STRING,
            nullable "c3": DOUBLE,
            nullable "c4": DOUBLE,
            nullable "val": DOUBLE,
            nullable "cc9": BOOLEAN,
            nullable "long_val": LONG,
            nullable "fruit": STRING,
            nullable "cc8": STRING,
            nullable "s": STRING,
            nullable "time_col": TIMESTAMP,
            nullable "items": [ nullable LONG ],
            nullable "null_v_struct": {
                nullable "v": LONG,
            },
            nullable "data": {
                nullable "value": LONG,
            },
            nullable "int_col": INTEGER,
            nullable "str_col": STRING,
            nullable "long_col": LONG,
            nullable "double_col": DOUBLE,
            nullable "short_col": SHORT,
            nullable "byte_col": BYTE,
            nullable "float_col": FLOAT,
            nullable "binary_col": BINARY,
            nullable "bool_col": BOOLEAN,
            nullable "date_col": DATE,
            nullable "ts_col": TIMESTAMP,
            nullable "ts_ntz_col": TIMESTAMP_NTZ,
            nullable "struct_col": {
                nullable "inner_int": INTEGER,
                nullable "inner_str": STRING,
            },
            nullable "array_col": [ nullable LONG ],
            nullable "map_col": { STRING => nullable LONG },
        }
    }

    // Helper to build an IN predicate: `col IN (scalars...)`
    fn in_list(col: impl Into<KExpr>, scalars: Vec<Scalar>) -> KPred {
        let col = col.into();
        let element_type = scalars
            .first()
            .map(|s| s.data_type())
            .unwrap_or(DataType::LONG);
        let array = ArrayData::try_new(ArrayType::new(element_type, false), scalars).unwrap();
        KPred::binary(KPredOp::In, col, lit(Array(array)))
    }

    // -- Comparisons --
    #[rstest]
    #[case("id < 5", KPred::from_expr(expr!(col("id") < 5_i64)))]
    #[case("id = 999", KPred::from_expr(expr!(col("id") == 999_i64)))]
    #[case("id > 250", KPred::from_expr(expr!(col("id") > 250_i64)))]
    #[case("id <= 2", KPred::from_expr(expr!(col("id") <= 2_i64)))]
    #[case("id >= 100", KPred::from_expr(expr!(col("id") >= 100_i64)))]
    #[case("a <> 1", KPred::from_expr(expr!(col("a") != 1_i64)))]
    #[case("a != 1", KPred::from_expr(expr!(col("a") != 1_i64)))]
    // Literal on the left
    #[case("1 < a", KPred::from_expr(expr!(1_i64 < col("a"))))]
    #[case("1 = a", KPred::from_expr(expr!(1_i64 == col("a"))))]
    #[case("1 != a", KPred::from_expr(expr!(1_i64 != col("a"))))]
    fn comparison(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- Literal types --
    #[rstest]
    #[case("name = 'bob'", KPred::from_expr(expr!(col("name") == "bob")))]
    #[case("name = ''", KPred::from_expr(expr!(col("name") == "")))]
    #[case(
        "binary_col = ''",
        KPred::from_expr(expr!(col("binary_col") == lit(Binary(Vec::new()))))
    )]
    #[case("c3 < 1.5", KPred::from_expr(expr!(col("c3") < 1.5_f64)))]
    #[case("val < -2.5", KPred::from_expr(expr!(col("val") < -2.5_f64)))]
    #[case("c4 > 5.0", KPred::from_expr(expr!(col("c4") > 5.0_f64)))]
    #[case("flag = true", KPred::from_expr(expr!(col("flag") == true)))]
    #[case("cc9 = false", KPred::from_expr(expr!(col("cc9") == false)))]
    #[case("a = NULL", KPred::from_expr(expr!(col("a") == null(LONG))))]
    #[case("id > -100", KPred::from_expr(expr!(col("id") > -100_i64)))]
    #[case("val > 1.0E300", KPred::from_expr(expr!(col("val") > 1.0E300_f64)))]
    #[case("a > 2147483647", KPred::from_expr(expr!(col("a") > 2147483647_i64)))]
    #[case("long_val < 50000000000", KPred::from_expr(expr!(col("long_val") < 50000000000_i64)))]
    #[case(
        "byte_col = CAST(127 AS BYTE)",
        KPred::from_expr(expr!(col("byte_col") == 127_i8))
    )]
    #[case(
        "byte_col = CAST((127) AS BYTE)",
        KPred::from_expr(expr!(col("byte_col") == 127_i8))
    )]
    #[case(
        "byte_col = CAST(127 AS TINYINT)",
        KPred::from_expr(expr!(col("byte_col") == 127_i8))
    )]
    #[case(
        "short_col = CAST(-32768 AS SHORT)",
        KPred::from_expr(expr!(col("short_col") == -32768_i16))
    )]
    #[case(
        "short_col = CAST(-(12) AS SHORT)",
        KPred::from_expr(expr!(col("short_col") == -12_i16))
    )]
    #[case(
        "short_col = CAST(12 AS SHORT)",
        KPred::from_expr(expr!(col("short_col") == 12_i16))
    )]
    #[case(
        "short_col = CAST(12 AS SMALLINT)",
        KPred::from_expr(expr!(col("short_col") == 12_i16))
    )]
    #[case(
        "float_col > CAST(0.0 AS FLOAT)",
        KPred::from_expr(expr!(col("float_col") > 0.0_f32))
    )]
    #[case(
        "int_col = CAST(2147483647 AS INT)",
        KPred::from_expr(expr!(col("int_col") == 2147483647_i32))
    )]
    #[case(
        "int_col = CAST(-2147483648 AS INTEGER)",
        KPred::from_expr(expr!(col("int_col") == -2147483648_i32))
    )]
    #[case(
        "long_col = CAST(9223372036854775807 AS BIGINT)",
        KPred::from_expr(expr!(col("long_col") == 9223372036854775807_i64))
    )]
    #[case(
        "long_col = CAST(-9223372036854775808 AS LONG)",
        KPred::from_expr(expr!(col("long_col") == -9223372036854775808_i64))
    )]
    fn literal_types(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    #[rstest]
    #[case(
        "price > 100",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(10000, 10, 2).unwrap())))
    )]
    #[case(
        "price > 1.5",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(150, 10, 2).unwrap())))
    )]
    #[case(
        "price > 1e2",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(10000, 10, 2).unwrap())))
    )]
    #[case(
        "price > 1E-1",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(10, 10, 2).unwrap())))
    )]
    #[case(
        "price > 0.05",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(5, 10, 2).unwrap())))
    )]
    #[case(
        "price = 0e2147483647",
        KPred::from_expr(expr!(col("price") == lit(Scalar::decimal(0, 10, 2).unwrap())))
    )]
    #[case(
        "price = 0e-5",
        KPred::from_expr(expr!(col("price") == lit(Scalar::decimal(0, 10, 2).unwrap())))
    )]
    #[case(
        "price > 1.500",
        KPred::from_expr(expr!(col("price") > lit(Scalar::decimal(150, 10, 2).unwrap())))
    )]
    #[case(
        "price = -100",
        KPred::from_expr(expr!(col("price") == lit(Scalar::decimal(-10000, 10, 2).unwrap())))
    )]
    fn decimal_literals_are_rescaled(#[case] sql: &str, #[case] expected: KPred) {
        let decimal = PrimitiveType::decimal(10, 2).unwrap();
        let schema = Schema::try_new([StructField::nullable("price", decimal)]).unwrap();

        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    #[test]
    fn zero_scale_decimal_literal_is_unchanged() {
        let decimal = PrimitiveType::decimal(5, 0).unwrap();
        let schema = Schema::try_new([StructField::nullable("price", decimal)]).unwrap();
        let expected = KPred::from_expr(expr!(
            col("price") == lit(Scalar::decimal(12, 5, 0).unwrap())
        ));

        assert_eq!(parse_predicate("price = 12", &schema).unwrap(), expected);
    }

    #[rstest]
    #[case("price = 0.12", Scalar::decimal(12, 2, 2).unwrap())]
    #[case("price = 0.01", Scalar::decimal(1, 2, 2).unwrap())]
    fn leading_decimal_zeros_do_not_consume_precision(#[case] sql: &str, #[case] expected: Scalar) {
        let decimal = PrimitiveType::decimal(2, 2).unwrap();
        let schema = Schema::try_new([StructField::nullable("price", decimal)]).unwrap();

        assert_eq!(
            parse_predicate(sql, &schema).unwrap(),
            KPred::from_expr(expr!(col("price") == lit(expected)))
        );
    }

    #[test]
    fn exponent_trailing_zeros_are_normalized() {
        let decimal = PrimitiveType::decimal(3, 2).unwrap();
        let schema = Schema::try_new([StructField::nullable("price", decimal)]).unwrap();
        let expected = KPred::from_expr(expr!(
            col("price") == lit(Scalar::decimal(100, 3, 2).unwrap())
        ));

        assert_eq!(
            parse_predicate("price = 1000e-3", &schema).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case("price > 1.234")]
    #[case("price > 1e2147483647")]
    #[case("price > 1e-2147483648")]
    #[case("price > 12345678901")]
    fn invalid_decimal_literal_fails(#[case] sql: &str) {
        let decimal = PrimitiveType::decimal(10, 2).unwrap();
        let schema = Schema::try_new([StructField::nullable("price", decimal)]).unwrap();

        assert!(parse_predicate(sql, &schema).is_err());
    }

    #[rstest]
    #[case("int_col = CAST(2147483648 AS INT)")]
    #[case("long_col = CAST(9223372036854775808 AS LONG)")]
    #[case("float_col = CAST(1 AS FLOAT(8))")]
    #[case("byte_col = CAST(128 AS BYTE)")]
    #[case("byte_col = CAST(1.9 AS BYTE)")]
    #[case("byte_col = CAST(NULL AS BYTE)")]
    #[case("byte_col = CAST('1' AS BYTE)")]
    #[case("short_col = CAST(byte_col AS SHORT)")]
    #[case("int_col = CAST(12 AS SHORT)")]
    #[case("byte_col = CAST(1 AS SHORT)")]
    #[case("double_col > CAST(0.1 AS FLOAT)")]
    #[case("float_col > CAST(1e39 AS FLOAT)")]
    #[case("int_col = (CAST(12 AS SHORT) + 0)")]
    #[case("double_col > (CAST(0.1 AS FLOAT) + 0.0)")]
    #[case("int_col BETWEEN (CAST(1 AS SHORT) + 0) AND 3")]
    fn unsupported_cast_fails(#[case] sql: &str) {
        let schema = test_schema();
        assert!(parse_predicate(sql, &schema).is_err());
    }

    // -- Compound identifiers (nested columns) --
    #[rstest]
    #[case("data.value > 150", KPred::from_expr(expr!(col("data.value") > 150_i64)))]
    #[case("null_v_struct.v > 1", KPred::from_expr(expr!(col("null_v_struct.v") > 1_i64)))]
    #[case(
        "struct_col.inner_int = 2",
        KPred::from_expr(expr!(col("struct_col.inner_int") == 2_i32))
    )]
    fn nested_columns(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- Boolean literals --
    #[rstest]
    #[case("TRUE", KPred::TRUE)]
    #[case("FALSE", KPred::FALSE)]
    fn boolean_literals(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- IS NULL / IS NOT NULL --
    #[rstest]
    #[case("a IS NULL", KPred::from_expr(expr!(is_null(col("a")))))]
    #[case("a IS NOT NULL", KPred::from_expr(expr!(is_not_null(col("a")))))]
    #[case("null_v_struct.v IS NULL", KPred::from_expr(expr!(is_null(col("null_v_struct.v")))))]
    fn is_null(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- NOT --
    #[rstest]
    #[case("NOT a = 1", KPred::from_expr(expr!(not(col("a") == 1_i64))))]
    #[case("NOT a = NULL", KPred::from_expr(expr!(not(col("a") == null(LONG)))))]
    #[case(
        "NOT(a < 1 OR b > 20)",
        KPred::from_expr(expr!(not(or(col("a") < 1_i64, col("b") > 20_i64))))
    )]
    fn not_predicate(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- AND / OR --
    #[rstest]
    #[case(
        "id < 500 AND value > 10",
        KPred::from_expr(expr!(and(col("id") < 500_i64, col("value") > 10_i64)))
    )]
    #[case(
        "id = 1 OR id = 2",
        KPred::from_expr(expr!(or(col("id") == 1_i64, col("id") == 2_i64)))
    )]
    #[case(
        "a = 0 AND b = 0 AND c = 0",
        KPred::from_expr(expr!(and(and(col("a") == 0_i64, col("b") == 0_i64), col("c") == 0_i64)))
    )]
    #[case(
        "(a < 3 AND b < 3) OR (a > 7 AND b > 7)",
        KPred::from_expr(expr!(or(
            and(col("a") < 3_i64, col("b") < 3_i64),
            and(col("a") > 7_i64, col("b") > 7_i64),
        )))
    )]
    #[case(
        "(a = 5 OR a = 7) AND b < 5",
        KPred::from_expr(expr!(and(or(col("a") == 5_i64, col("a") == 7_i64), col("b") < 5_i64)))
    )]
    fn and_or(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- Null-safe equals (<=>)  ->  NOT DISTINCT --
    #[rstest]
    #[case("a <=> 1", KPred::from_expr(expr!(not(distinct(col("a"), 1_i64)))))]
    #[case("a <=> NULL", KPred::from_expr(expr!(not(distinct(col("a"), null(LONG))))))]
    #[case("1 <=> a", KPred::from_expr(expr!(not(distinct(1_i64, col("a"))))))]
    #[case(
        "NOT a <=> 1",
        KPred::from_expr(expr!(not(not(distinct(col("a"), 1_i64)))))
    )]
    fn null_safe_equals(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- IN / NOT IN --
    #[rstest]
    #[case(
        "a in (1, 2, 3)",
        in_list(col!("a"), vec![Long(1), Long(2), Long(3)])
    )]
    #[case(
        "a in (1)",
        in_list(col!("a"), vec![Long(1)])
    )]
    #[case(
        "value in (300, 787, 239)",
        in_list(col!("value"), vec![Long(300), Long(787), Long(239)])
    )]
    #[case(
        "name in ('alice', 'bob')",
        in_list(col!("name"), vec![String("alice".to_string()), String("bob".to_string())])
    )]
    fn in_predicate(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    #[rstest]
    #[case(
        "a NOT IN (1, 2)",
        KPred::not(in_list(col!("a"), vec![Long(1), Long(2)]))
    )]
    #[case(
        "a NOT IN (10, 20, 30)",
        KPred::not(in_list(col!("a"), vec![Long(10), Long(20), Long(30)]))
    )]
    fn not_in_predicate(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- BETWEEN  ->  col >= low AND col <= high --
    #[rstest]
    #[case(
        "id BETWEEN 10 AND 20",
        KPred::from_expr(expr!(and(col("id") >= 10_i64, col("id") <= 20_i64)))
    )]
    #[case(
        "id BETWEEN -10 AND -1",
        KPred::from_expr(expr!(and(col("id") >= -10_i64, col("id") <= -1_i64)))
    )]
    #[case(
        "id NOT BETWEEN 10 AND 20",
        KPred::from_expr(expr!(not(and(col("id") >= 10_i64, col("id") <= 20_i64))))
    )]
    fn between(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // -- Complex predicates (multi-feature) --
    #[rstest]
    #[case(
        "id >= 0 AND id < 1000 AND version_tag = 'v0'",
        KPred::from_expr(expr!(and(
            and(col("id") >= 0_i64, col("id") < 1000_i64),
            col("version_tag") == "v0",
        )))
    )]
    #[case(
        "int_col IS NOT NULL AND str_col IS NOT NULL",
        KPred::from_expr(expr!(and(is_not_null(col("int_col")), is_not_null(col("str_col")))))
    )]
    #[case(
        "NOT (a >= 5 AND NOT (b < 5))",
        KPred::from_expr(expr!(not(and(col("a") >= 5_i64, not(col("b") < 5_i64)))))
    )]
    #[case(
        "partCol = 3 and id > 25",
        KPred::from_expr(expr!(and(col("partCol") == 3_i64, col("id") > 25_i64)))
    )]
    fn complex(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    #[rstest]
    // LIKE (no kernel support)
    #[case("a like 'C%'")]
    #[case("fruit like 'b%'")]
    #[case("a > 0 AND b like '2016-%'")]
    // Function calls
    #[case("cc8 = HEX('1111')")]
    #[case("size(items) > 2")]
    #[case("length(s) < 4")]
    // Typed literals (TIME keyword)
    #[case("time_col >= TIME '00:00:00'")]
    #[case("time_col < TIME '12:00:00'")]
    // IS NULL on non-column expressions
    #[case("(a > 0) IS NULL")]
    #[case("(a > 0 AND b > 1) IS NULL")]
    fn unsupported_predicates_fail_gracefully(#[case] sql: &str) {
        let schema = test_schema();
        let result = parse_predicate(sql, &schema);
        assert!(
            result.is_err(),
            "Expected {sql:?} to fail, but it parsed as: {:?}",
            result.unwrap()
        );
    }

    // ========== New features: type checking, arithmetic, timestamps ==========

    // Type errors (schema-based type checking)
    #[rstest]
    #[case("long_col > 'CD'", "Failed to parse")] // String literal for Long column
    #[case("long_col = false", "Type mismatch")] // Boolean vs Long
    #[case("str_col = 123", "Type mismatch")] // Number literal for String column
    #[case("short_col < 100000", "Failed to parse")] // Overflow: 100000 > i16::MAX
    #[case("int_col < long_col", "Type mismatch")]
    #[case("byte_col = short_col", "Type mismatch")]
    fn type_error_rejected(#[case] sql: &str, #[case] error_contains: &str) {
        let schema = test_schema();
        let result = parse_predicate(sql, &schema);
        assert!(result.is_err(), "Expected error for: {}", sql);
        assert!(
            result.unwrap_err().to_string().contains(error_contains),
            "Error should contain '{}'",
            error_contains
        );
    }

    #[test]
    fn unknown_column_produces_error() {
        let schema = test_schema();
        let result = parse_predicate("unknown_col < 500", &schema);
        assert!(result.is_err(), "Unknown columns should produce an error");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Cannot determine type")
        );
    }

    #[test]
    fn literal_only_comparison_fails() {
        // When both sides are literals (no column context), types cannot be determined
        let schema = test_schema();
        let result = parse_predicate("5 > 3", &schema);
        assert!(result.is_err(), "Literal-only comparisons should fail");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Cannot determine types")
        );
    }

    // IN list with NULL values (tests ArrayType nullability)
    #[test]
    fn in_list_with_null_values() {
        let schema = test_schema();
        let pred = parse_predicate("a IN (1, 2, NULL)", &schema).unwrap();
        // The array should be nullable since it contains NULL
        let expected_array = ArrayData::try_new(
            ArrayType::new(DataType::LONG, true), // nullable = true
            vec![Long(1), Long(2), Null(DataType::LONG)],
        )
        .unwrap();
        let expected = KPred::binary(KPredOp::In, col!("a"), lit(expected_array));
        assert_eq!(pred, expected);
    }

    // Arithmetic expressions (now supported)
    #[rstest]
    #[case(
        "a % 100 < 10 OR b > 20",
        KPred::or(
            KPred::lt(
                KExpr::binary(
                    KBinOp::Minus,
                    col!("a"),
                    KExpr::binary(
                        KBinOp::Multiply,
                        Long(100),
                        KExpr::binary(KBinOp::Divide, col!("a"), Long(100))
                    )
                ),
                Long(10)
            ),
            KPred::from_expr(expr!(col("b") > 20_i64))
        )
    )]
    #[case(
        "long_col + 10 > 100",
        KPred::gt(KExpr::binary(KBinOp::Plus, col!("long_col"), Long(10)), Long(100))
    )]
    #[case(
        "long_col * 2 = 10",
        KPred::eq(KExpr::binary(KBinOp::Multiply, col!("long_col"), Long(2)), Long(10))
    )]
    fn arithmetic(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    #[rstest]
    #[case("id + 1", DataType::LONG, KExpr::binary(KBinOp::Plus, col!("id"), Long(1)))]
    #[case("'active'", DataType::STRING, lit("active"))]
    fn update_assignment(#[case] sql: &str, #[case] target: DataType, #[case] expected: KExpr) {
        assert_eq!(
            parse_assignment(sql, &test_schema(), &target).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case("name")]
    #[case("missing + 1")]
    #[case("id + 1 trailing")]
    fn invalid_long_assignment(#[case] sql: &str) {
        assert!(parse_assignment(sql, &test_schema(), &DataType::LONG).is_err());
    }

    // Typed literals (DATE, TIMESTAMP, TIMESTAMP_NTZ)
    #[test]
    fn parse_date_typed_literal() {
        let schema = test_schema();
        let pred = parse_predicate("date_col = DATE'2024-01-15'", &schema).unwrap();
        let expected = KPred::from_expr(expr!(col("date_col") == lit(Date(19737))));
        assert_eq!(pred, expected);
    }

    #[test]
    fn parse_timestamp_typed_literal() {
        let schema = test_schema();
        let pred = parse_predicate("ts_col = TIMESTAMP'2024-01-15 12:30:00'", &schema).unwrap();
        let expected = KPred::from_expr(expr!(col("ts_col") == lit(Timestamp(1705321800000000))));
        assert_eq!(pred, expected);
    }

    #[test]
    fn parse_timestamp_ntz_typed_literal() {
        let schema = test_schema();
        let pred =
            parse_predicate("ts_ntz_col = TIMESTAMP_NTZ'2024-01-15 12:30:00'", &schema).unwrap();
        let expected = KPred::from_expr(expr!(
            col("ts_ntz_col") == lit(TimestampNtz(1705321800000000))
        ));
        assert_eq!(pred, expected);
    }

    #[rstest]
    #[case("TIMESTAMP_NTZ'2024-01-01'", "TIMESTAMP'2024-01-01'")]
    #[case("TIMESTAMP_NTZ '2024-01-01'", "TIMESTAMP '2024-01-01'")]
    #[case("col = TIMESTAMP_NTZ'2024-01-01'", "col = TIMESTAMP'2024-01-01'")]
    #[case("TIMESTAMP'2024-01-01'", "TIMESTAMP'2024-01-01'")]
    #[case("col = 'test'", "col = 'test'")]
    fn preprocess_timestamp_ntz_replaces_keyword(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(preprocess_timestamp_ntz(input), expected);
    }

    // Typed scalar inference from schema
    #[rstest]
    #[case("int_col > 100", KPred::from_expr(expr!(col("int_col") > 100_i32)))]
    #[case("short_col < 50", KPred::from_expr(expr!(col("short_col") < 50_i16)))]
    #[case("byte_col <= 127", KPred::from_expr(expr!(col("byte_col") <= 127_i8)))]
    #[case("float_col < 1.5", KPred::from_expr(expr!(col("float_col") < 1.5_f32)))]
    fn typed_scalar_inference(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }

    // Nested struct column tests
    #[rstest]
    #[case(
        "struct_col.inner_int > 25",
        KPred::from_expr(expr!(col("struct_col.inner_int") > 25_i32))
    )]
    #[case(
        "struct_col.inner_str = 'alice'",
        KPred::from_expr(expr!(col("struct_col.inner_str") == "alice"))
    )]
    fn nested_struct_columns(#[case] sql: &str, #[case] expected: KPred) {
        let schema = test_schema();
        assert_eq!(parse_predicate(sql, &schema).unwrap(), expected);
    }
}
