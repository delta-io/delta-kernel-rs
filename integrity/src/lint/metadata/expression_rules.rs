//! SQL expression policies over the shared selected-metadata analyses.

use std::sync::LazyLock;

use super::expressions::{Issue, Type};
use super::fields::{self, FieldProvider};
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use delta_kernel::schema::DataType;

/// Checks operand and assignment compatibility within the supported SQL subset.
pub(in crate::lint) fn types() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_types)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks table-owned references against their qualified governing schema.
pub(in crate::lint) fn resolution() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_references)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks original SQL syntax without requiring semantic binding of alternative containers.
pub(in crate::lint) fn syntax() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: fn(&super::MetadataFacts<'_>, &mut crate::lint::rules::RuleRun<'_>) =
        super::expression_syntax;
    &CHECK
}

/// Records unavailable SQL support independently of operand compatibility.
pub(in crate::lint) fn coverage() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_support)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn check_types(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().expression_types(type_check, d);
}

fn type_check(
    actual: Option<Type>,
    target: Option<&DataType>,
    exact_numeric_column: bool,
    issues: &[Issue],
    d: &mut Diagnostics<'_, '_>,
) {
    let mut errors = Vec::new();
    for issue in issues {
        match issue {
            Issue::Missing(message) | Issue::Unsupported(message) => d.gap_here(message),
            Issue::Type(message) => errors.push(message.as_str()),
        }
    }
    if !errors.is_empty() {
        errors.sort();
        errors.dedup();
        d.violation_here("compatible operand types", errors.join("; "));
        d.evaluated_here();
    }
    let Some(actual) = actual else {
        d.evaluated_here();
        return;
    };
    let Some(expected) = target
        .map(Type::from_data_type)
        .filter(|ty| *ty != Type::Other)
    else {
        d.gap_here("result compatibility with this target type is outside the supported subset");
        return;
    };
    if actual == Type::Number && expected == Type::Number && !exact_numeric_column {
        d.gap_here("precise numeric result type and Spark assignment coercion are not established");
    } else if actual != Type::Null && actual != expected {
        if (actual == Type::Boolean && expected == Type::Number)
            || (actual == Type::Number && expected == Type::Boolean)
        {
            d.violation_here(
                "expression result matching the target type",
                format!("expression returns {actual:?}, expected {expected:?}"),
            );
            d.evaluated_here();
        } else {
            d.gap_here(&format!(
                "Spark coercion from {actual:?} to {expected:?} is not implemented"
            ));
        }
    } else {
        d.evaluated_here();
    }
}

fn check_references(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().expression_references(existing_columns, d);
}

fn existing_columns(missing: &[Vec<String>], d: &mut Diagnostics<'_, '_>) {
    if !missing.is_empty() {
        let mut missing = missing.to_vec();
        missing.sort();
        missing.dedup();
        d.violation_here(
            "existing referenced columns",
            format!("SQL column paths do not exist: {missing:?}"),
        );
        d.evaluated_here();
    }
}

fn check_support(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().expression_support(supported_sql, d);
}

fn supported_sql(issues: &[Issue], d: &mut Diagnostics<'_, '_>) {
    for issue in issues {
        if let Issue::Unsupported(message) = issue {
            d.gap_here(message);
        }
    }
    d.evaluated_here();
}
