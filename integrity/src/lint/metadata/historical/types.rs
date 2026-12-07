//! Typed primitive history and schema-evolution policies.
use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn type_history(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    state.type_relations(
        |old, new, d| {
            if old != new {
                d.violation_here(
                    "restored primitive type matches the declared target",
                    format!("target type {old}, observed {new}"),
                );
            } else {
                d.evaluated_here();
            }
        },
        |associated, from, to, path, d| {
            if !associated {
                d.violation_here(
                    "type-change record associated with this column's observed history",
                    format!("unassociated {from} -> {to} at collection path {path:?}"),
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
}

pub(super) fn schema_evolution(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_metadata() {
        d.inapplicable_here();
        return;
    }
    let operation = state.own_operation();
    let op = operation.as_deref();
    let metadata_edit = matches!(
        op,
        Some("CHANGE COLUMN" | "REPLACE COLUMNS" | "ADD COLUMNS" | "DROP COLUMNS")
    );
    if matches!(op, Some("DROP COLUMNS" | "DROP COLUMN" | "RENAME COLUMN")) {
        state.mapping_modes(
            |before, after, d| match (before, after) {
                ("none", "none") => d.violation_here(
                    "column mapping enabled for metadata-only DROP/RENAME",
                    "mapping is inactive",
                ),
                ("name" | "id", "name" | "id") => {}
                _ => d.gap_here("DROP/RENAME lineage requires qualified mapping before and after"),
            },
            d,
        );
    }
    if matches!(op, Some("DROP COLUMNS" | "DROP COLUMN")) {
        state.partition_dependencies(
            |name, present, d| {
                if !present {
                    d.violation_here(
                        "DROP preserves preceding partition columns",
                        format!("partition {name} removed"),
                    );
                }
            },
            d,
        );
        state.clustering_dependencies(
            |path, present, d| {
                if !present {
                    d.violation_here(
                        "DROP preserves preceding clustering columns",
                        format!("clustering path {path:?} removed"),
                    );
                } else {
                    d.evaluated_here();
                }
            },
            d,
        );
    }
    state.evolution_columns(
        (
            |before, after, d| match (before, after) {
                (Some(true), Some(false)) => match op {
                    Some("REPLACE COLUMNS") => d.violation_here(
                        "REPLACE COLUMNS does not tighten nullability",
                        "nullable -> nonnullable",
                    ),
                    Some("CHANGE COLUMN") => {
                        d.gap_here("nullability tightening requires existing-row validation")
                    }
                    None => d.gap_here("nullability transition requires its own operation"),
                    _ => {}
                },
                (Some(_), Some(_)) => {}
                _ => {
                    d.gap_here("nullability transition requires both original Boolean declarations")
                }
            },
            |nullable, d| {
                if matches!(op, Some("ADD COLUMNS" | "ADD COLUMN")) {
                    match nullable {
                        Some(false) => d.violation_here(
                            "ADD column declared nullable",
                            "new column is NOT NULL",
                        ),
                        Some(true) => d.evaluated_here(),
                        None => d.gap_here("ADD requires the original nullable declaration"),
                    }
                } else if op.is_none() {
                    d.gap_here("new-column transition requires its own operation");
                }
            },
            |from, to, record, d| {
                if op.is_none() {
                    d.gap_here("type evolution requires its own operation");
                    return;
                }
                if !metadata_edit || *from == delta_kernel::schema::PrimitiveType::Void {
                    return;
                }
                if !crate::lint::metadata::advanced::schema::widening(from, to) {
                    d.violation_here(
                        "supported metadata-only widening",
                        format!("{from} -> {to}"),
                    );
                    return;
                }
                let mut activated = None;
                state.activation(
                    "delta.enableTypeWidening",
                    |value, _| {
                        activated = Some(value);
                    },
                    d,
                );
                if activated == Some(false) {
                    d.violation_here(
                        "type widening activated for a metadata-only type change",
                        "widening activation is false",
                    );
                }
                state.support_any(
                    &["typeWidening", "typeWidening-preview"],
                    |supported, d| {
                        if !supported {
                            d.violation_here(
                                "protocol support for one of [\"typeWidening\", \
                    \"typeWidening-preview\"]",
                                "required feature is not supported",
                            );
                        }
                    },
                    d,
                );
                match record {
                    Some(true) => {}
                    Some(false) => d.violation_here(
                        "matching nearest-field widening record",
                        format!("no {from} -> {to} record"),
                    ),
                    None => d.gap_here("matching widening record endpoints or path are unresolved"),
                }
            },
            |_, _, d| {
                if op.is_none() {
                    d.gap_here("type evolution requires its own operation");
                } else if metadata_edit {
                    d.gap_here(
                        "this metadata-only complex or future type transition is not implemented",
                    );
                }
            },
            |flag, before, after, d| match (before, after) {
                (Some(old), Some(new)) if old != new => {
                    if op == Some("CHANGE COLUMN") || (op == Some("REPLACE COLUMNS") && old && !new)
                    {
                        d.violation_here(
                            "collection nullability permitted by the original \
                    metadata command",
                            format!("{flag}: {old} -> {new}"),
                        );
                    } else if op.is_none() {
                        d.gap_here("collection nullability transition requires its own operation");
                    }
                }
                (Some(_), Some(_)) => {}
                _ => d.gap_here("collection nullability transition requires qualified flags"),
            },
        ),
        d,
    );
}
