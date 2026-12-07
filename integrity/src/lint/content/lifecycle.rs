//! Original file identities and their adjacent predecessor relationships.

use std::sync::LazyLock;

use crate::lint::visit::before::BeforeStateProvider;
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Checks same-source action-kind/path uniqueness without requiring complete file actions.
pub(in crate::lint) fn unique() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<BeforeStateProvider, _, CommitRoot>::new(
            check_unique,
        ))
    });
    CHECK.as_ref()
}

/// Checks original predecessors and live identity replacement at the adjacent BEFORE boundary.
pub(in crate::lint) fn identity() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<BeforeStateProvider, _, CommitRoot>::new(
            check_identity,
        ))
    });
    CHECK.as_ref()
}

fn check_identity(state: &State<'_, BeforeStateProvider>, diagnostics: &mut Diagnostics<'_, '_>) {
    state.remove_predecessors(remove_predecessor, diagnostics);
    state.active_replacements(active_replacement, diagnostics);
    state.historical_attributes(preserved_size, preserved_partition, diagnostics);
    state.close_file_cohort(diagnostics);
}

fn remove_predecessor(
    path: &str,
    known: bool,
    has_dv: bool,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    if known {
        diagnostics.evaluated_here();
    } else if has_dv {
        diagnostics.gap_here(
            "no historical ADD witness; auxiliary DV tombstone command, feature and \
             action-shape proof is unavailable",
        );
    } else {
        diagnostics.violation_here(
            "remove has an original ADD witness for its logical identity",
            format!("no preceding add for {path}"),
        );
        diagnostics.evaluated_here();
    }
}

fn check_unique(state: &State<'_, BeforeStateProvider>, diagnostics: &mut Diagnostics<'_, '_>) {
    state.unique_paths(unique_path, diagnostics);
    state.close_file_cohort(diagnostics);
}

fn unique_path(path: &str, duplicate: bool, diagnostics: &mut Diagnostics<'_, '_>) {
    if duplicate {
        diagnostics.violation_here("at most one action of each file-action type per path", path);
    }
    diagnostics.evaluated_here();
}

fn active_replacement(path: &str, matching_remove: bool, diagnostics: &mut Diagnostics<'_, '_>) {
    if !matching_remove {
        diagnostics.violation_here(
            "replacing an active path with another DV requires a remove of its active identity",
            format!("no matching remove for {path}"),
        );
    }
    diagnostics.evaluated_here();
}

fn preserved_size(old: i64, new: i64, d: &mut Diagnostics<'_, '_>) {
    if old != new {
        d.violation_here(
            "same physical path preserves its established size",
            format!("previous {old}, current {new}"),
        );
    }
    d.evaluated_here();
}

fn preserved_partition(
    old_present: bool,
    old: Option<&str>,
    new_present: bool,
    new: Option<&str>,
    d: &mut Diagnostics<'_, '_>,
) {
    if (old_present, old) != (new_present, new) {
        d.violation_here(
            "same physical path preserves its established partition values",
            format!(
                "previous {old:?} (present {old_present}), current {new:?} (present {new_present})"
            ),
        );
    }
    d.evaluated_here();
}
