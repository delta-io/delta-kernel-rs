//! Append-only removal permission uses the adjacent BEFORE snapshot, as DBR assertRemovable does.

use std::sync::LazyLock;

use crate::lint::visit::before::{BeforeStateProvider, before_state};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use crate::lint::visit::visit_commits;

/// Checks original Remove operands without requiring complete Remove or table configuration.
pub(in crate::lint) fn append_only() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit_commits()
                .with_state(before_state())
                .on_commit(removals)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn removals(state: &State<'_, BeforeStateProvider>, _: &mut (), d: &mut Diagnostics<'_, '_>) {
    state.removal_permissions(permission, d);
}

fn permission(
    data_change: Option<bool>,
    active: Option<bool>,
    supported: Option<bool>,
    d: &mut Diagnostics<'_, '_>,
) {
    // Permission follows BEFORE metadata; disabling in this commit does not authorize its removal.
    if data_change == Some(false) || active == Some(false) || supported == Some(false) {
        d.inapplicable_here();
    } else if data_change == Some(true) && active == Some(true) && supported == Some(true) {
        d.violation_here("append-only tables do not remove data", "dataChange=true");
        d.evaluated_here();
    } else {
        d.gap_here("append-only removal needs qualified BEFORE activation, support and dataChange");
    }
}
