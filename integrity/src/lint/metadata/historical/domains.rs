//! Domain predicates keep historical record existence separate from current live state.

use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn predecessor(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.domain_removals(
        |exists, d| {
            if !exists {
                d.violation_here(
                    "an earlier domainMetadata record with the same domain key",
                    "no matching domain record exists in the complete preceding history",
                );
            }
        },
        d,
    );
}

pub(super) fn preimage(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.domain_preimages(
        |old, new, d| {
            if old != new {
                d.advice_here(
                    "tombstone preserves the accurate opaque configuration preimage",
                    "tombstone configuration differs from the preceding live domain".into(),
                );
            }
        },
        d,
    );
}

pub(super) fn transition(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.domain_watermarks(
        |old, new, d| {
            if new < old {
                d.violation_here(
                    "nondecreasing row id high water mark",
                    format!("Some({old}) -> Some({new})"),
                );
            }
        },
        d,
    );
}
