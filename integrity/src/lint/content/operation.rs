use std::sync::LazyLock;

use crate::lint::visit::before::BeforeStateProvider;
use crate::lint::visit::content::Content;
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Requires false ADD/Remove dataChange flags and no CDC for current OPTIMIZE intent.
pub(in crate::lint) fn optimize() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_optimize)));
    CHECK.as_ref()
}

/// For current WRITE intent, checks that Append removes are non-data-changing.
///
/// An established Overwrite mode completes without this restriction; other or unavailable modes
/// leave a gap.
pub(in crate::lint) fn write() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_write)));
    CHECK.as_ref()
}

/// Requires current direct table replacements to remove every preceding active file identity.
///
/// Uses adjacent BEFORE membership; AS SELECT replacements leave a gap for writer and
/// archive-selection semantics.
pub(in crate::lint) fn replace() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<BeforeStateProvider, _, CommitRoot>::new(
            check_replace,
        ))
    });
    CHECK.as_ref()
}

/// Rejects new data-changing UPDATE/DELETE paths when the current commit has no remove.
///
/// Uses current original intent and adjacent BEFORE membership. Membership is needed only when
/// no usable current remove establishes removal context; proving absence requires closed
/// populations.
pub(in crate::lint) fn delete_update() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<BeforeStateProvider, _, CommitRoot>::new(
            check_delete_update,
        ))
    });
    CHECK.as_ref()
}

fn check_optimize(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            if !name.trim().eq_ignore_ascii_case("OPTIMIZE") {
                d.inapplicable_here();
                return;
            }
            state.rearrangement_actions(rearrangement_action, d);
            d.evaluated_here();
            state.close(d);
        },
        d,
    );
}

fn rearrangement_action(cdc: bool, flag: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    if cdc || flag == Some(true) {
        d.violation_here(
            "OPTIMIZE uses false file flags and no CDC",
            "inconsistent rearrangement action",
        );
    } else if flag == Some(false) {
        d.evaluated_here();
    } else {
        d.gap_here("OPTIMIZE file flag cannot be established");
    }
}

fn check_write(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            if !name.trim().eq_ignore_ascii_case("WRITE") {
                d.inapplicable_here();
                return;
            }
            state.parameter(
                "mode",
                |mode, d| {
                    if mode.is_some_and(|m| m.eq_ignore_ascii_case("Append")) {
                        state.remove_flags(append_remove, d);
                        d.evaluated_here();
                        state.close(d);
                    } else if mode.is_some_and(|m| m.eq_ignore_ascii_case("Overwrite")) {
                        d.evaluated_here();
                        state.close(d);
                    } else {
                        d.gap_here("WRITE needs an established original Append or Overwrite mode");
                    }
                },
                d,
            );
        },
        d,
    );
}

fn append_remove(flag: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    match flag {
        Some(true) => {
            d.violation_here(
                "Append WRITE has no data-changing removes",
                "dataChange=true remove",
            );
            d.evaluated_here();
        }
        Some(false) => d.evaluated_here(),
        None => d.gap_here("Append WRITE remove flag cannot be established"),
    }
}

fn check_replace(state: &State<'_, BeforeStateProvider>, d: &mut Diagnostics<'_, '_>) {
    state.content_intent(
        |name, d| {
            let name = name.trim().to_ascii_uppercase();
            if matches!(
                name.as_str(),
                "REPLACE TABLE AS SELECT" | "CREATE OR REPLACE TABLE AS SELECT"
            ) {
                d.gap_here(
                "AS SELECT replacement needs its delegated writer and archive-selection contract",
            );
            } else if matches!(name.as_str(), "REPLACE TABLE" | "CREATE OR REPLACE TABLE") {
                state.replacement_membership(replacement_member, d);
            } else {
                d.inapplicable_here();
            }
        },
        d,
    );
}

fn replacement_member(path: &str, removed: bool, d: &mut Diagnostics<'_, '_>) {
    if !removed {
        d.violation_here(
            "direct replacement removes every preceding active file identity",
            format!("no remove for {path}"),
        );
    }
    d.evaluated_here();
}

fn check_delete_update(state: &State<'_, BeforeStateProvider>, d: &mut Diagnostics<'_, '_>) {
    state.content_intent(
        |name, d| {
            if matches!(
                name.trim().to_ascii_uppercase().as_str(),
                "UPDATE" | "DELETE"
            ) {
                state.update_membership(new_update_path, d);
            } else {
                d.inapplicable_here();
            }
        },
        d,
    );
}

fn new_update_path(
    changing: bool,
    removed: Option<bool>,
    member: Option<bool>,
    d: &mut Diagnostics<'_, '_>,
) {
    if !changing {
        d.inapplicable_here();
        return;
    }
    match removed {
        Some(true) => d.evaluated_here(),
        None => d.gap_here("an unusable remove cannot establish UPDATE/DELETE removal context"),
        Some(false) => match member {
            Some(true) => d.evaluated_here(),
            Some(false) => {
                d.violation_here(
                    "UPDATE/DELETE does not insert a new physical path without a remove",
                    "new data-changing path with no remove",
                );
                d.evaluated_here();
            }
            None => {
                d.gap_here("preceding path absence or selected remove absence is not established")
            }
        },
    }
}
