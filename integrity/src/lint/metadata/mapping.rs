//! Column mapping predicates over canonical fields and shared source-qualified allocation evidence.
use super::fields::{self, FieldProvider};
use crate::lint::Location;
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// Checks global uniqueness within each qualified original mapping population.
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
/// Validates mapping annotations without requiring a supported full table configuration.
pub(in crate::lint) fn annotations() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_annotations)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}
/// Checks that the declared maximum covers every qualified allocated column ID.
pub(in crate::lint) fn max_id() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_maximum)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}
fn check_ids(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().allocated_ids(valid_id, unique_id, d);
}
fn unique_id(id: i64, seen: &mut BTreeMap<i64, Vec<Location>>, d: &mut Diagnostics<'_, '_>) {
    if let Some(first) = seen.insert(id, d.origins_here()) {
        d.violation_related(
            &first,
            "globally unique column mapping ids",
            &id.to_string(),
        );
    }
}

fn check_annotations(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().mapping_shapes(d);
    state
        .fields()
        .scalar_annotations(mapping_id, physical_name_value, d);
    state
        .fields()
        .mapping_declarations(required_id, physical_name, d);
}
fn required_id(id: Option<i64>, d: &mut Diagnostics<'_, '_>) {
    if id.is_none() {
        d.violation_here(
            "required mapping annotation when mapping is active",
            "absent",
        );
    } else {
        d.evaluated_here();
    }
}
fn physical_name(
    name: Option<&str>,
    siblings: &mut BTreeMap<String, Vec<Location>>,
    d: &mut Diagnostics<'_, '_>,
) {
    match name {
        None => d.violation_here(
            "required mapping annotation when mapping is active",
            "absent",
        ),
        Some(name) if !name.is_empty() => {
            if let Some(first) = siblings.insert(name.to_owned(), d.origins_here()) {
                d.violation_related(&first, "distinct sibling physical names", name);
            }
        }
        _ => {}
    }
}

fn check_maximum(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.fields().maxima(valid_id, covering_maximum, d);
}
fn covering_maximum(maximum: i64, declared: Option<&str>, d: &mut Diagnostics<'_, '_>) {
    if !declared
        .and_then(|s| s.parse::<i64>().ok())
        .is_some_and(|id| id >= maximum)
    {
        d.violation_here(
            "maximum column id covering every mapped column",
            format!("mapping requires a maximum column id at least {maximum}"),
        );
    } else {
        d.evaluated_here();
    }
}

fn mapping_id(key: &str, id: i64, d: &mut Diagnostics<'_, '_>) {
    if key == "delta.columnMapping.id" && !valid_id(id) {
        d.violation_here("positive 32-bit column mapping id", id.to_string());
    }
}
fn physical_name_value(key: &str, name: &str, d: &mut Diagnostics<'_, '_>) {
    if key == "delta.columnMapping.physicalName" && name.is_empty() {
        d.violation_here("nonempty physical name", "empty string");
    }
}

fn valid_id(id: i64) -> bool {
    (1..=i64::from(i32::MAX)).contains(&id)
}
