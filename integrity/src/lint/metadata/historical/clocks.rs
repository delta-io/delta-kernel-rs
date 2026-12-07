//! Timestamp predicates over actual-source clocks and original enablement markers.

use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn order(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.timestamp_order(
        |old, new, d| {
            if new <= old {
                d.violation_here(
                    "in-commit timestamp greater than required predecessor clock",
                    format!("{new} <= {old}"),
                );
            }
        },
        d,
    );
}

pub(super) fn markers(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.timestamp_markers(
        |key, observed, expected, d| match observed {
            None => d.violation_here(
                "persistent original ICT enablement marker",
                format!("{key} is absent"),
            ),
            Some(value) => {
                if let Some(expected) = expected
                    && value != expected
                {
                    d.violation_here(
                        "marker matching original ICT enablement witness",
                        format!("{value} != {expected}"),
                    );
                }
            }
        },
        d,
    );
}
