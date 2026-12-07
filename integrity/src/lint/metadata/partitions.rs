//! Partition references against their governing canonical table schema.

use std::collections::{BTreeMap, BTreeSet};

use delta_kernel::schema::{DataType, PrimitiveType, StructType};

use super::schema::PartitionDiagnostics;
use crate::lint::visit::metadata::MetadataRoot;
use crate::lint::visit::typed::{Diagnostics, Finished};

/// Checks logical partition references independently of whole table configuration.
pub(in crate::lint) fn rule() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: fn(&super::MetadataFacts<'_>, &mut crate::lint::rules::RuleRun<'_>) = inputs;
    &CHECK
}

/// Checks distinct top-level partition references and their canonical atomic types.
pub(super) fn check(
    schema: &StructType,
    columns: &[String],
    diagnostics: &mut PartitionDiagnostics<'_, '_, '_>,
) {
    let mut fields = BTreeMap::new();
    crate::lint::visit::schema::walk(
        schema,
        &mut fields,
        |path, _, _| path.len() == 1,
        |path, _, _| path.len() == 1,
        |_, field, fields| {
            fields.insert(field.name().clone(), field);
        },
        |_, _, _| {},
    );
    let mut seen = BTreeSet::new();
    for (index, name) in columns.iter().enumerate() {
        if let Some(observed) = duplicate_problem(name, !seen.insert(name.to_lowercase())) {
            diagnostics.violation(index, "distinct partition column names", observed);
        }
        match fields.get(name) {
            None => {
                if let Some(observed) = missing_problem(name, false) {
                    diagnostics.violation(index, "existing top-level schema column", observed);
                }
            }
            Some(field) => {
                let kind = match field.data_type() {
                    DataType::Primitive(PrimitiveType::Void) => "void",
                    DataType::Primitive(_) => "primitive",
                    DataType::Variant(_) => "variant",
                    DataType::File(_) => "file",
                    _ => "complex type",
                };
                if let Some(observed) = type_problem(kind) {
                    diagnostics.violation(index, "eligible atomic partition type", observed);
                } else {
                    diagnostics.evaluated(index);
                }
            }
        }
    }
}

/// Applies logical-name uniqueness to an independently qualified original reference.
pub(super) fn duplicate(name: &str, repeated: bool, d: &mut Diagnostics<'_, '_>) {
    if let Some(observed) = duplicate_problem(name, repeated) {
        d.violation_here("distinct partition column names", observed);
        d.evaluated_here();
    }
}

/// Checks membership only after the query establishes a closed logical-name population.
pub(super) fn existing(name: &str, present: bool, d: &mut Diagnostics<'_, '_>) {
    if let Some(observed) = missing_problem(name, present) {
        d.violation_here("existing top-level schema column", observed);
        d.evaluated_here();
    }
}

/// Checks a qualified canonical kind or a source-proved built-in collection kind.
pub(super) fn eligible(kind: &str, d: &mut Diagnostics<'_, '_>) {
    if let Some(observed) = type_problem(kind) {
        d.violation_here("eligible atomic partition type", observed);
    }
    d.evaluated_here();
}

fn inputs(facts: &super::MetadataFacts<'_>, run: &mut crate::lint::rules::RuleRun<'_>) {
    let mut diagnostics = Diagnostics::from_prepared(&facts.metadata, &facts.protocol, run);
    super::schema::partition_inputs(facts, &mut diagnostics);
}

fn duplicate_problem(name: &str, repeated: bool) -> Option<String> {
    repeated.then(|| format!("duplicate partition column {name}"))
}

fn missing_problem(name: &str, present: bool) -> Option<String> {
    (!present).then(|| format!("partition column {name} is absent"))
}

fn type_problem(kind: &str) -> Option<&'static str> {
    match kind {
        "void" => Some("void"),
        "variant" => Some("variant"),
        "file" => Some("file"),
        "complex type" => Some("complex type"),
        _ => None,
    }
}
