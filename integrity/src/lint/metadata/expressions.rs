use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, UnaryOperator,
    Value as SqlValue,
};
use sqlparser::dialect::DatabricksDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use super::{Kind, MetadataFacts, Node, schema};
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::Diagnostics;
use delta_kernel::schema::{DataType, PrimitiveType};

/// The supported SQL inference family; exact assignment still needs a canonical target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Type {
    Null,
    Boolean,
    Number,
    String,
    Other,
}

impl Type {
    /// Classifies a canonical target without adding assignment or coercion support.
    pub(super) fn from_data_type(dtype: &DataType) -> Self {
        match dtype {
            DataType::Primitive(PrimitiveType::Void) => Self::Null,
            DataType::Primitive(PrimitiveType::Boolean) => Self::Boolean,
            DataType::Primitive(
                PrimitiveType::Byte
                | PrimitiveType::Short
                | PrimitiveType::Integer
                | PrimitiveType::Long
                | PrimitiveType::Float
                | PrimitiveType::Double
                | PrimitiveType::Decimal(_),
            ) => Self::Number,
            DataType::Primitive(PrimitiveType::String) => Self::String,
            _ => Self::Other,
        }
    }

    fn from_name(name: &str) -> Self {
        match name {
            "boolean" => Self::Boolean,
            "byte" | "short" | "integer" | "long" | "float" | "double" => Self::Number,
            name if name.starts_with("decimal(") => Self::Number,
            "string" => Self::String,
            "void" => Self::Null,
            _ => Self::Other,
        }
    }
}

/// Keeps missing input, type contradictions and unsupported SQL as distinct analysis results.
pub(super) enum Issue {
    Missing(String),
    Type(String),
    Unsupported(String),
}

/// Checks native constraints and actual serialized schema syntax using prepared SQL outcomes.
pub(super) fn syntax(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    for metadata in facts.metadata_inputs() {
        for config in field_inputs(&metadata, "configuration") {
            if config.usable(Kind::Object, run) {
                for (key, expression) in config.members() {
                    if key.starts_with("delta.constraints.") {
                        syntax_value(&expression, facts.point_fields(), run);
                    }
                }
            }
        }
    }
    facts
        .source
        .expression_schema_syntax(facts.point_fields(), run);
}

/// Parses one complete expression in the existing conservative Databricks SQL subset.
pub(super) fn parse_sql(sql: &str) -> Result<Expr, String> {
    let dialect = DatabricksDialect {};
    let parsed = Parser::new(&dialect)
        .try_with_sql(sql)
        .and_then(|mut parser| {
            let expression = parser.parse_expr()?;
            Ok((expression, parser.peek_token().token == Token::EOF))
        });
    match parsed {
        Ok((expression, true)) => Ok(expression),
        Ok((_, false)) => {
            Err("expression has unconsumed SQL tokens; full Spark syntax is not implemented".into())
        }
        Err(error) => Err(format!(
            "Databricks SQL expression could not be parsed; Spark compatibility is not \
             established: {error}"
        )),
    }
}

/// Visits supported identifier branches while reporting unsupported independent siblings.
pub(super) fn identifiers(
    expression: &Expr,
    d: &mut Diagnostics<'_, '_>,
    on_column: &mut impl FnMut(&[String], &mut Diagnostics<'_, '_>),
    depth: usize,
) {
    if depth > 64 {
        d.gap_here("expression depth exceeds the bounded identifier resolver");
        return;
    }
    match expression {
        Expr::Identifier(name) => {
            on_column(std::slice::from_ref(&name.value), d);
        }
        Expr::CompoundIdentifier(names) => {
            let path: Vec<_> = names.iter().map(|name| name.value.clone()).collect();
            on_column(&path, d);
        }
        Expr::Value(value) => {
            if !matches!(
                &value.value,
                SqlValue::Null
                    | SqlValue::Boolean(_)
                    | SqlValue::Number(_, _)
                    | SqlValue::SingleQuotedString(_)
                    | SqlValue::DoubleQuotedString(_)
            ) {
                d.gap_here("literal semantics are outside the supported subset");
            }
        }
        Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => {
            identifiers(expr, d, on_column, depth + 1);
        }
        Expr::UnaryOp { op, expr } => {
            if !matches!(
                op,
                UnaryOperator::Not
                    | UnaryOperator::BangNot
                    | UnaryOperator::Plus
                    | UnaryOperator::Minus
            ) {
                d.gap_here(&format!("unary operator {op} is not implemented"));
            }
            identifiers(expr, d, on_column, depth + 1);
        }
        Expr::BinaryOp { left, op, right } => {
            if !matches!(
                op,
                BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Xor
                    | BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Spaceship
            ) {
                d.gap_here(&format!("binary operator {op} is not implemented"));
            }
            identifiers(left, d, on_column, depth + 1);
            identifiers(right, d, on_column, depth + 1);
        }
        Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
            identifiers(left, d, on_column, depth + 1);
            identifiers(right, d, on_column, depth + 1);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            for child in [expr, low, high] {
                identifiers(child, d, on_column, depth + 1);
            }
        }
        Expr::InList { expr, list, .. } => {
            identifiers(expr, d, on_column, depth + 1);
            for child in list {
                identifiers(child, d, on_column, depth + 1);
            }
        }
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_lowercase();
            if !matches!(
                name.as_str(),
                "abs" | "lower" | "upper" | "length" | "coalesce"
            ) {
                d.gap_here(&format!("function {name} is outside the supported subset"));
            }
            if function.over.is_some()
                || function.filter.is_some()
                || !function.within_group.is_empty()
                || function.null_treatment.is_some()
                || function.uses_odbc_syntax
                || function.parameters != FunctionArguments::None
            {
                d.gap_here("function modifiers are outside the supported subset");
            }
            if let FunctionArguments::List(args) = &function.args {
                if args.duplicate_treatment.is_some() || !args.clauses.is_empty() {
                    d.gap_here("function argument clauses are not implemented");
                }
                for argument in &args.args {
                    match argument {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                            identifiers(expr, d, on_column, depth + 1);
                        }
                        _ => d.gap_here("named or wildcard arguments are not implemented"),
                    }
                }
            } else {
                d.gap_here("function argument form is outside the supported subset");
            }
        }
        _ => d.gap_here("SQL AST semantics are outside the supported subset"),
    }
    d.evaluated_here();
}

/// Infers the supported SQL family while retaining independent operand issues.
pub(super) fn infer(
    expression: &Expr,
    root: &Node,
    depth: usize,
    issues: &mut Vec<Issue>,
) -> Option<Type> {
    if depth > 64 {
        return record_issue(
            Err(Issue::Unsupported(
                "expression depth exceeds the bounded type checker".to_owned(),
            )),
            issues,
        );
    }
    match expression {
        Expr::Identifier(name) => {
            record_issue(column(root, std::slice::from_ref(&name.value)), issues)
        }
        Expr::CompoundIdentifier(names) => record_issue(
            column(
                root,
                &names
                    .iter()
                    .map(|name| name.value.clone())
                    .collect::<Vec<_>>(),
            ),
            issues,
        ),
        Expr::Value(value) => record_issue(
            match &value.value {
                SqlValue::Null => Ok(Type::Null),
                SqlValue::Boolean(_) => Ok(Type::Boolean),
                SqlValue::Number(_, _) => Ok(Type::Number),
                SqlValue::SingleQuotedString(_) | SqlValue::DoubleQuotedString(_) => {
                    Ok(Type::String)
                }
                _ => Err(Issue::Unsupported(
                    "literal semantics are outside the supported subset".to_owned(),
                )),
            },
            issues,
        ),
        Expr::Nested(expr) => infer(expr, root, depth + 1, issues),
        Expr::UnaryOp { op, expr } => {
            let actual = infer(expr, root, depth + 1, issues);
            match op {
                UnaryOperator::Not | UnaryOperator::BangNot => {
                    actual.and_then(|actual| record_issue(require(actual, Type::Boolean), issues))
                }
                UnaryOperator::Plus | UnaryOperator::Minus => {
                    actual.and_then(|actual| record_issue(require(actual, Type::Number), issues))
                }
                _ => record_issue(
                    Err(Issue::Unsupported(format!(
                        "unary operator {op} is not implemented"
                    ))),
                    issues,
                ),
            }
        }
        Expr::BinaryOp { left, op, right } => {
            let left = infer(left, root, depth + 1, issues);
            let right = infer(right, root, depth + 1, issues);
            match op {
                BinaryOperator::And
                | BinaryOperator::Or
                | BinaryOperator::Xor
                | BinaryOperator::Plus
                | BinaryOperator::Minus
                | BinaryOperator::Multiply
                | BinaryOperator::Divide
                | BinaryOperator::Modulo => {
                    let expected = if matches!(
                        op,
                        BinaryOperator::And | BinaryOperator::Or | BinaryOperator::Xor
                    ) {
                        Type::Boolean
                    } else {
                        Type::Number
                    };
                    let left = left.and_then(|ty| record_issue(require(ty, expected), issues));
                    let right = right.and_then(|ty| record_issue(require(ty, expected), issues));
                    left.zip(right).map(|_| expected)
                }
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Spaceship => {
                    let (left, right) = (left?, right?);
                    record_issue(compatible(left, right), issues).map(|_| Type::Boolean)
                }
                _ => record_issue(
                    Err(Issue::Unsupported(format!(
                        "binary operator {op} is not implemented"
                    ))),
                    issues,
                ),
            }
        }
        Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            infer(expr, root, depth + 1, issues).map(|_| Type::Boolean)
        }
        Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => {
            let actual = infer(expr, root, depth + 1, issues)?;
            record_issue(require(actual, Type::Boolean), issues).map(|_| Type::Boolean)
        }
        Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
            let left = infer(left, root, depth + 1, issues);
            let right = infer(right, root, depth + 1, issues);
            record_issue(compatible(left?, right?), issues).map(|_| Type::Boolean)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            let actual = infer(expr, root, depth + 1, issues);
            let low = infer(low, root, depth + 1, issues);
            let high = infer(high, root, depth + 1, issues);
            let mut valid = actual.is_some() && low.is_some() && high.is_some();
            if let Some(actual) = actual {
                for bound in [low, high].into_iter().flatten() {
                    valid &= record_issue(compatible(actual, bound), issues).is_some();
                }
            }
            valid.then_some(Type::Boolean)
        }
        Expr::InList { expr, list, .. } => {
            let actual = infer(expr, root, depth + 1, issues);
            let values: Vec<_> = list
                .iter()
                .map(|value| infer(value, root, depth + 1, issues))
                .collect();
            let mut valid = actual.is_some() && values.iter().all(Option::is_some);
            if let Some(actual) = actual {
                for value in values.into_iter().flatten() {
                    valid &= record_issue(compatible(actual, value), issues).is_some();
                }
            }
            valid.then_some(Type::Boolean)
        }
        Expr::Function(function) => {
            if function.over.is_some()
                || function.filter.is_some()
                || !function.within_group.is_empty()
                || function.null_treatment.is_some()
                || function.uses_odbc_syntax
                || function.parameters != FunctionArguments::None
            {
                return record_issue(
                    Err(Issue::Unsupported(
                        "function modifiers are outside the supported subset".to_owned(),
                    )),
                    issues,
                );
            }
            let name = function.name.to_string().to_ascii_lowercase();
            if !matches!(
                name.as_str(),
                "abs" | "lower" | "upper" | "length" | "coalesce"
            ) {
                return record_issue(
                    Err(Issue::Unsupported(format!(
                        "function {name} is outside the supported subset"
                    ))),
                    issues,
                );
            }
            let FunctionArguments::List(args) = &function.args else {
                return record_issue(
                    Err(Issue::Unsupported(
                        "function argument form is outside the supported subset".to_owned(),
                    )),
                    issues,
                );
            };
            if args.duplicate_treatment.is_some() || !args.clauses.is_empty() {
                return record_issue(
                    Err(Issue::Unsupported(
                        "function argument clauses are not implemented".to_owned(),
                    )),
                    issues,
                );
            }
            let mut types = Vec::with_capacity(args.args.len());
            let mut supported = true;
            for argument in &args.args {
                match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        types.push(infer(expr, root, depth + 1, issues));
                    }
                    _ => {
                        issues.push(Issue::Unsupported(
                            "named or wildcard arguments are not implemented".to_owned(),
                        ));
                        supported = false;
                        types.push(None);
                    }
                }
            }
            if !supported {
                return None;
            }
            if name == "coalesce" {
                if types.is_empty() {
                    return record_issue(
                        Err(Issue::Type("coalesce requires arguments".to_owned())),
                        issues,
                    );
                }
                let mut valid = types.iter().all(Option::is_some);
                let first = types.iter().flatten().copied().find(|ty| *ty != Type::Null);
                if let Some(first) = first {
                    for ty in types.into_iter().flatten() {
                        valid &= record_issue(compatible(first, ty), issues).is_some();
                    }
                    valid.then_some(first)
                } else {
                    valid.then_some(Type::Null)
                }
            } else {
                let [actual] = types.as_slice() else {
                    return record_issue(
                        Err(Issue::Type(format!("{name} requires one argument"))),
                        issues,
                    );
                };
                record_issue(
                    require(
                        (*actual)?,
                        if name == "abs" {
                            Type::Number
                        } else {
                            Type::String
                        },
                    ),
                    issues,
                )?;
                Some(if name == "length" || name == "abs" {
                    Type::Number
                } else {
                    Type::String
                })
            }
        }
        _ => record_issue(
            Err(Issue::Unsupported(
                "SQL AST semantics are outside the supported subset".to_owned(),
            )),
            issues,
        ),
    }
}

/// Returns the exact declared type only for a directly referenced logical column.
pub(super) fn direct_column_type(expression: &Expr, root: &Node) -> Option<String> {
    let field = match expression {
        Expr::Identifier(name) => schema::resolve(root, std::slice::from_ref(&name.value), false),
        Expr::CompoundIdentifier(names) => schema::resolve(
            root,
            &names
                .iter()
                .map(|name| name.value.clone())
                .collect::<Vec<_>>(),
            false,
        ),
        Expr::Nested(expression) => return direct_column_type(expression, root),
        _ => return None,
    };
    field.field("type").string().map(str::to_owned)
}

fn column(root: &Node, path: &[String]) -> Result<Type, Issue> {
    let field = schema::resolve(root, path, false);
    if field.absent() {
        return Err(Issue::Missing(format!(
            "SQL column path does not exist: {path:?}"
        )));
    }
    if field.value().is_none() {
        return Err(Issue::Unsupported(format!(
            "SQL column resolution is ambiguous or unavailable: {path:?}"
        )));
    }
    let dtype = field.field("type");
    match dtype.string() {
        Some(name) => Ok(Type::from_name(name)),
        None if dtype.kind(Kind::Object) => Ok(Type::Other),
        _ => Err(Issue::Unsupported(format!(
            "SQL column type is ambiguous or malformed: {path:?}"
        ))),
    }
}

fn require(actual: Type, expected: Type) -> Result<Type, Issue> {
    if actual == Type::Null || actual == expected {
        return Ok(expected);
    }
    if (actual == Type::Boolean && expected == Type::Number)
        || (actual == Type::Number && expected == Type::Boolean)
    {
        Err(Issue::Type(format!(
            "expected {expected:?}, observed {actual:?}"
        )))
    } else {
        Err(Issue::Unsupported(format!(
            "Spark coercion from {actual:?} to {expected:?} is not implemented"
        )))
    }
}

fn compatible(left: Type, right: Type) -> Result<(), Issue> {
    if left == Type::Other || right == Type::Other {
        return Err(Issue::Unsupported(
            "comparison of complex or nonprimitive types is not implemented".to_owned(),
        ));
    }
    if left == right || left == Type::Null || right == Type::Null {
        return Ok(());
    }
    Err(Issue::Unsupported(format!(
        "Spark comparison coercion between {left:?} and {right:?} is not implemented"
    )))
}

fn record_issue<T>(result: Result<T, Issue>, issues: &mut Vec<Issue>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(issue) => {
            issues.push(issue);
            None
        }
    }
}

fn field_inputs(parent: &Node, key: &str) -> Vec<Node> {
    let values: Vec<_> = parent
        .members()
        .into_iter()
        .filter(|(name, _)| name == key)
        .map(|(_, value)| value)
        .collect();
    if values.is_empty() {
        vec![parent.field(key)]
    } else {
        values
    }
}

fn syntax_value(node: &Node, fields: &super::fields::Fields, run: &mut RuleRun<'_>) {
    if !node.usable(Kind::String, run) {
        return;
    }
    let Some(sql) = node.string() else {
        return;
    };
    if sql.trim().is_empty() {
        node.violation(run, "nonempty SQL expression", "empty expression");
        return;
    }
    match fields.sql_expression(&node.subject, node.origins()) {
        Some(Ok(_)) => node.evaluated(run),
        Some(Err(reason)) => node.block(run, reason.clone()),
        None => node.block(run, "SQL expression parse outcome was not prepared"),
    }
}
