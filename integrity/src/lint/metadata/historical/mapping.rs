//! Mapping lineage policies retain allocation history independently of table UUIDs.
use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn mapping_history(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() {
        d.inapplicable_here();
        return;
    }
    let mut active = false;
    state.mapping_enabled(
        |enabled, d| {
            active = enabled;
            if !active {
                d.inapplicable_here();
            }
        },
        d,
    );
    if !active {
        return;
    }
    state.mapping_watermark(
        |old, new, d| {
            if new < old {
                d.violation_here(
                    "nondecreasing historical allocation watermark",
                    format!("{old} -> {new}"),
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
    state.mapping_allocations(
        |id, maximum, d| {
            if id > maximum {
                d.violation_here(
                    "current watermark covering every allocated identity",
                    format!("{id} exceeds current maximum"),
                );
            }
        },
        |id, maximum, d| {
            if id <= maximum {
                d.violation_here(
                    "fresh allocations above the historical watermark",
                    format!("new id {id} <= {maximum}"),
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
    state.mapping_paths(
        |old_id, old, new_id, new, d| {
            if old_id == new_id && old != new {
                d.violation_here(
                    "stable physical path for a historical column identity",
                    format!("id {new_id}: {old:?} -> {new:?}"),
                );
            } else if old == new && old_id != new_id {
                d.violation_here(
                    "physical paths unique across historical allocations",
                    format!("{new:?} was assigned to {old_id}, now {new_id}"),
                );
            }
        },
        d,
    );
}

pub(super) fn mapping_transition(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_metadata() {
        d.inapplicable_here();
        return;
    }
    state.adjacent_mapping_paths(
        |id, old, new, d| {
            if old != new {
                d.violation_here(
                    "unchanged physical path for a retained column id",
                    format!("column id {id} changed physical path from {old:?} to {new:?}"),
                );
            }
        },
        d,
    );
}
