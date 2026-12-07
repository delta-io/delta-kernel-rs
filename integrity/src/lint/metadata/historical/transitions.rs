//! Named mapping and compatibility transition predicates over typed scalar operands.

use super::HistoricalMetadata;
use crate::lint::metadata::advanced::is_replace;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn mapping_mode(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_metadata() {
        d.inapplicable_here();
        return;
    }
    state.mapping_modes(
        |before, after, d| {
            if before == after {
                d.inapplicable_here();
                return;
            }
            if before == "none" && after == "name" {
                d.evaluated_here();
                return;
            }
            if after == "none" {
                d.gap_here(
                    "mapping removal requires the unrecorded removal setting and rewrite proof",
                );
                return;
            }
            match state.own_operation().as_deref() {
                Some(operation) if is_replace(operation) => d.inapplicable_here(),
                Some(
                    "SET TBLPROPERTIES" | "CHANGE COLUMN" | "ADD COLUMNS" | "DROP COLUMNS"
                    | "RENAME COLUMN" | "REPLACE COLUMNS",
                ) => {
                    d.violation_here(
                        "ordinary mapping updates preserve mode or enable none -> name",
                        format!("{before} -> {after}"),
                    );
                    d.evaluated_here();
                }
                _ => d.gap_here("mapping transition requires its own source-qualified operation"),
            }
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
    if state.is_bootstrap() || !state.has_metadata() {
        d.inapplicable_here();
        return;
    }
    let mut active = false;
    for version in 1..=3 {
        state.activation(
            &format!("delta.enableIcebergCompatV{version}"),
            |enabled, d| {
                if !enabled {
                    d.inapplicable_here();
                    return;
                }
                state.support(
                    &format!("icebergCompatV{version}"),
                    |supported, d| {
                        if supported {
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
    }
    if !active {
        return;
    }
    let Some(operation) = state.own_operation() else {
        d.gap_here("partition replacement requires the commit's own operation");
        return;
    };
    if !is_replace(&operation) {
        d.inapplicable_here();
        return;
    }
    state.partition_lists(
        |before, after, d| {
            if !before.is_empty() && before != after {
                d.violation_here(
                    "unchanged partition names when replacing an \
                Iceberg-compatible partitioned table",
                    format!("{before:?} -> {after:?}"),
                );
            }
            d.evaluated_here();
        },
        d,
    );
}

pub(super) fn compatibility(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() {
        d.inapplicable_here();
        return;
    }
    state.v3_activation_pair(
        |previous, current, d| {
            if previous {
                if current {
                    d.evaluated_here();
                } else {
                    d.violation_here(
                        "V3 compatibility remains enabled",
                        "V3 compatibility disabled, including by replacement",
                    );
                    d.evaluated_here();
                }
                return;
            }
            if !current {
                d.inapplicable_here();
                return;
            }
            let operation = state.own_operation();
            if operation
                .as_deref()
                .is_some_and(|op| op != "SET TBLPROPERTIES")
            {
                d.inapplicable_here();
                return;
            }
            let Some(tracking) = state.previous_activation("delta.enableRowTracking", d) else {
                return;
            };
            if !tracking {
                d.evaluated_here();
                return;
            }
            let Some(supported) = state.previous_support("rowTracking", d) else {
                return;
            };
            if !supported {
                d.gap_here(
                    "V3 ALTER upgrade requires qualified preceding row-tracking \
                support and activation",
                );
            } else if operation.as_deref() == Some("SET TBLPROPERTIES") {
                d.violation_here(
                    "row tracking disabled before ALTER upgrade to V3 compatibility",
                    "SET TBLPROPERTIES enables V3 with preceding row tracking enabled",
                );
                d.evaluated_here();
            } else {
                d.gap_here(
                    "V3 upgrade with preceding row tracking requires this commit's own \
                operation",
                );
            }
        },
        d,
    );
}
