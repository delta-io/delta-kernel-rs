//! Default and identity point rules over canonical fields and prepared source analyses.

use std::sync::LazyLock;

use delta_kernel::schema::{DataType, PrimitiveType};

use super::fields::{self, FieldProvider};
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};

/// Checks supported annotation contracts while retaining independent malformed source witnesses.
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
/// Checks only established Variant default nullness, independently of configuration construction.
pub(in crate::lint) fn variant_defaults() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_defaults)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}
fn check_schema(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().annotation_shapes(d);
    state
        .fields()
        .scalar_annotations(identity_step, |_, _, _| {}, d);
    state
        .fields()
        .annotation_values(annotation, identity_target, d);
}
fn annotation(dtype: &DataType, key: &str, d: &mut Diagnostics<'_, '_>) {
    match key {
        "delta.generationExpression" if matches!(dtype, DataType::Variant(_)) => {
            d.violation_here(
                "generated expression with non-variant target",
                "variant result type",
            );
        }
        name if name.starts_with("delta.identity.")
            && !matches!(
                name,
                "delta.identity.start"
                    | "delta.identity.step"
                    | "delta.identity.highWaterMark"
                    | "delta.identity.allowExplicitInsert"
            ) =>
        {
            d.gap_here("unknown identity annotation semantics");
        }
        "__COLLATIONS" => d.gap_here("collation identifier and path contracts are not implemented"),
        "delta.typeChanges"
        | "delta.columnMapping.id"
        | "delta.columnMapping.physicalName"
        | "delta.columnMapping.nested.ids"
        | "comment"
        | "CURRENT_DEFAULT"
        | "EXISTS_DEFAULT"
        | "delta.invariants"
        | "delta.generationExpression" => d.inapplicable_here(),
        key if key.starts_with("delta.identity.") => {}
        key if key.to_ascii_lowercase().starts_with("delta.") => {
            d.gap_here("reserved annotation semantics are not implemented");
        }
        _ => d.inapplicable_here(),
    }
}
fn identity_target(dtype: &DataType, key: &str, d: &mut Diagnostics<'_, '_>) {
    if key.starts_with("delta.identity.") && dtype != &DataType::Primitive(PrimitiveType::Long) {
        d.violation_here("long identity column", "identity column has another type");
    }
}
fn identity_step(key: &str, step: i64, d: &mut Diagnostics<'_, '_>) {
    if key == "delta.identity.step" && step == 0 {
        d.violation_here("nonzero identity step", "zero");
    }
}
fn check_defaults(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().variant_defaults(default_nullness, d);
}
fn default_nullness(key: &str, nullness: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    if key == "EXISTS_DEFAULT" {
        d.gap_here("EXISTS_DEFAULT extension semantics need a pinned producer contract");
    } else {
        match nullness {
            Some(true) => d.evaluated_here(),
            Some(false) => d.violation_here(
                "Variant default evaluates to NULL",
                "provably nonnull literal default",
            ),
            None => {
                d.gap_here("Variant default nullness cannot be established for this expression")
            }
        }
    }
}
