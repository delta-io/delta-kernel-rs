//! Current summary requirements and catalog uniqueness over original-only history.
use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn requirements(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    let mut ict = None;
    let mut catalog = None;
    state.activation(
        "delta.enableInCommitTimestamps",
        |value, _| {
            ict = Some(value);
        },
        d,
    );
    state.support_any(
        &["catalogManaged", "catalogOwned-preview"],
        |value, _| {
            catalog = Some(value);
        },
        d,
    );
    if ict == Some(false) && catalog == Some(false) {
        d.inapplicable_here();
        return;
    }
    if ict != Some(true) && catalog != Some(true) {
        return;
    }
    let mut present = false;
    state.commit_summary(
        ict == Some(true),
        catalog == Some(true),
        |exists, d| {
            present = exists;
            if !exists {
                d.violation_here(
                    "commitInfo for active timestamp/catalog feature",
                    "commitInfo absent",
                );
            }
        },
        d,
    );
    if !present {
        return;
    }
    if ict == Some(true) {
        state.commit_summary_order(
            |first, d| {
                if !first {
                    d.violation_here(
                        "in-commit timestamp commitInfo as first action",
                        "commitInfo follows another action",
                    );
                }
            },
            d,
        );
        if !state.is_bootstrap()
            && state.previous_activation("delta.enableInCommitTimestamps", d) == Some(false)
        {
            state.current_enablement_markers(
                |observed, expected, d| match (observed, expected) {
                    (None, _) => d.violation_here(
                        "matching enablement property",
                        "required enablement property absent",
                    ),
                    (Some(value), Some(expected)) if value != expected => d.violation_here(
                        "matching this commit's enablement version/timestamp",
                        format!("{value} != {expected}"),
                    ),
                    (_, None) => d.gap_here("required commit version/timestamp unavailable"),
                    _ => {}
                },
                d,
            );
        }
    }
    if catalog == Some(true) {
        state.catalog_transactions(
            |old, current, d| {
                if old == current {
                    d.violation_here(
                        "catalog transaction id unique across commits",
                        "catalog transaction identifier repeats a preceding commit identifier",
                    );
                }
            },
            d,
        );
    }
}
