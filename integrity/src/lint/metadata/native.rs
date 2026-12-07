//! Point predicates over shared source-qualified canonical schema inputs.
use super::fields::{self, FieldProvider};
use crate::lint::Location;
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use delta_kernel::schema::{DataType, PrimitiveType};
use std::sync::LazyLock;
/// Checks the native schema point contract.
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

/// Checks the native features point contract.
pub(in crate::lint) fn features() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_features)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn check_schema(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    if !active(state.fields(), d) {
        return;
    }
    state
        .fields()
        .property("delta.columnMapping.mode", mapping_mode, d);
    state.fields().schemas(
        |schema, d| {
            schema.each_type(
                &mut (),
                |_, dtype, _, d| {
                    super::iceberg::compatible_type(dtype, 3, d);
                    if matches!(
                        dtype,
                        DataType::Primitive(PrimitiveType::Byte | PrimitiveType::Short)
                    ) {
                        d.violation_here(
                            "native writer-compatible types exclude byte and short",
                            dtype.to_string(),
                        );
                    }
                },
                d,
            );
            schema.physical_names(physical_name, d);
        },
        d,
    );
}

fn check_features(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    let fields = state.fields();
    if !active(fields, d) {
        return;
    }
    fields.writer_features(allowed_feature, d);
    for (name, key) in [
        ("appendOnly", "delta.appendOnly"),
        ("changeDataFeed", "delta.enableChangeDataFeed"),
    ] {
        if fields.supports(name, d) == Some(true) && fields.enabled(key, d) == Some(true) {
            fields.property(
                key,
                |_, d| {
                    d.violation_here(
                        "inactive legacy writer use in native V4",
                        format!("{key} is true"),
                    )
                },
                d,
            );
        }
    }
    if fields.supports("checkConstraints", d) == Some(true) {
        fields.configuration_keys(
            |key, d| {
                if key.starts_with("delta.constraints.") {
                    d.violation_here("no active CHECK constraints in native V4", key);
                }
            },
            d,
        );
    }
    let invariants = fields.supports("invariants", d) == Some(true);
    let generated = fields.supports("generatedColumns", d) == Some(true);
    let identity = fields.supports("identityColumns", d) == Some(true);
    fields.annotation_keys(
        |key, d| {
            if invariants && key == "delta.invariants"
                || generated && key == "delta.generationExpression"
            {
                d.violation_here("no active invariant/generated column in native V4", key);
            }
        },
        |names, d| {
            if identity
                && [
                    "delta.identity.start",
                    "delta.identity.step",
                    "delta.identity.allowExplicitInsert",
                ]
                .iter()
                .all(|key| names.iter().any(|name| name == key))
            {
                d.violation_here(
                    "no active identity columns in native V4",
                    "identity declaration present",
                );
            }
        },
        d,
    );
}

fn active(fields: &fields::Fields, d: &mut Diagnostics<'_, '_>) -> bool {
    match fields.supports("icebergNativeV4-preview", d) {
        Some(true) => match fields.enabled("delta.enableIcebergNativeV4", d) {
            Some(true) => true,
            Some(false) => {
                fields.metadata_context(|d| d.inapplicable_here(), d);
                false
            }
            None => false,
        },
        Some(false) => {
            d.inapplicable_here();
            false
        }
        None => false,
    }
}

fn mapping_mode(mode: Option<&str>, d: &mut Diagnostics<'_, '_>) {
    match mode {
        Some("id") => d.evaluated_here(),
        Some("none" | "name") => {
            d.violation_here("native V4 uses ID mapping", "mapping mode is not id")
        }
        _ => d.gap_here("native V4 mapping mode is unavailable"),
    }
}

fn physical_name(id: i64, name: &str, origins: &[Location], d: &mut Diagnostics<'_, '_>) {
    if name != format!("col-{id}") {
        d.violation_related(
            origins,
            "native physical name equals col-<field-id>",
            &format!("{name} != col-{id}"),
        );
    } else {
        d.evaluated_here();
    }
}

fn allowed_feature(name: &str, known: bool, d: &mut Diagnostics<'_, '_>) {
    const ALLOWED: &[&str] = &[
        "appendOnly",
        "columnMapping",
        "domainMetadata",
        "vacuumProtocolCheck",
        "v2Checkpoint",
        "inCommitTimestamp",
        "clustering",
        "timestampNtz",
        "typeWidening-preview",
        "typeWidening",
        "catalogManaged",
        "checkpointProtection",
        "invariants",
        "changeDataFeed",
        "rowTracking",
        "checkConstraints",
        "identityColumns",
        "generatedColumns",
        "materializePartitionColumns",
        "deletionVectors",
        "variantType",
        "variantType-preview",
        "variantShredding-preview",
        "variantShredding",
        "allowColumnDefaults",
        "geospatial-dev",
        "geospatial",
        "timestampNanos",
        "adaptiveMetadata-preview",
        "icebergNativeV4-preview",
    ];
    if ALLOWED.contains(&name) {
        d.evaluated_here();
    } else if known {
        d.violation_here(
            "native V4 supported feature surface",
            format!("{name} is not in the source-pinned native allowlist"),
        );
    } else {
        d.gap_here(&format!(
            "native compatibility of unknown feature {name} is unverified"
        ));
    }
}
