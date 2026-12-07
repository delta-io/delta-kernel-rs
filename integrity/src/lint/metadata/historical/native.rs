//! Native Iceberg transition predicates over independently qualified endpoint operands.

use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn activation(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    state.support_pair(
        "icebergNativeV4-preview",
        |before_supported, supported, d| {
            if !supported && !before_supported {
                d.inapplicable_here();
                return;
            }
            state.activation(
                "delta.enableIcebergNativeV4",
                |active, d| {
                    if supported && !before_supported && !active {
                        d.violation_here(
                            "native V4 activated when support is introduced",
                            "support introduced while inactive",
                        );
                    }
                    if state.is_bootstrap() {
                        d.evaluated_here();
                        return;
                    }
                    let Some(before) = state.previous_activation("delta.enableIcebergNativeV4", d)
                    else {
                        return;
                    };
                    if !before && active && supported {
                        d.violation_here(
                            "native V4 enabled only at table creation",
                            "enabled on an existing table",
                        );
                    } else if before && !active && before_supported {
                        d.violation_here(
                            "native V4 remains enabled after creation",
                            "native V4 disabled",
                        );
                    }
                    d.evaluated_here();
                },
                d,
            );
        },
        d,
    );
}

pub(super) fn partitions(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() {
        d.inapplicable_here();
        return;
    }
    if !active(state, d) {
        return;
    }
    state.partition_lists(
        |before, after, d| {
            if !before.is_empty() && before != after {
                d.gap_here(
                    "changed native partitions need DLT reset or liquid conversion \
                exception context",
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
}

pub(super) fn map_keys(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() {
        d.inapplicable_here();
        return;
    }
    if !active(state, d) {
        return;
    }
    state.native_map_keys(
        |old, new, d| {
            if old != new {
                d.violation_here(
                    "unchanged native map struct key (including nullability and metadata)",
                    "retained map's canonical struct key changed",
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
}

fn active(state: &State<'_, HistoricalMetadata>, d: &mut Diagnostics<'_, '_>) -> bool {
    let mut active = false;
    state.support(
        "icebergNativeV4-preview",
        |supported, d| {
            if !supported {
                d.inapplicable_here();
                return;
            }
            state.activation(
                "delta.enableIcebergNativeV4",
                |value, d| {
                    if value {
                        active = true;
                    } else {
                        d.inapplicable_here();
                    }
                },
                d,
            );
        },
        d,
    );
    active
}
