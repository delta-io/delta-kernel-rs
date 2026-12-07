//! Default introduction and identity-preservation policies over shared lifecycle queries.
use super::HistoricalMetadata;
use crate::lint::metadata::advanced::is_replace;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn default_transition(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_metadata() {
        d.inapplicable_here();
        return;
    }
    let operation = state.own_operation();
    state.current_defaults(
        |retained, d| {
            if retained {
                d.inapplicable_here();
                return;
            }
            match operation.as_deref() {
                Some("ADD COLUMNS" | "ADD COLUMN") => d.violation_here(
                    "new column introduced by ADD without a simultaneous CURRENT_DEFAULT",
                    "the ADD command introduces both the column and its default",
                ),
                Some(op)
                    if is_replace(op)
                        || matches!(op, "CREATE TABLE" | "CREATE TABLE AS SELECT") =>
                {
                    d.inapplicable_here()
                }
                Some(_) => {
                    d.gap_here("new-column default timing is not established for this operation")
                }
                None => {
                    d.gap_here("new-column default timing requires this commit's own operation")
                }
            }
        },
        d,
    );
}

pub(super) fn identity_history(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    let operation = state.own_operation();
    if state.is_bootstrap() || (!state.has_metadata() && operation.as_deref() != Some("RESTORE")) {
        d.inapplicable_here();
        return;
    }
    if operation
        .as_deref()
        .is_some_and(|op| is_replace(op) || matches!(op, "CREATE TABLE" | "CREATE TABLE AS SELECT"))
    {
        d.inapplicable_here();
        return;
    }
    state.identity_values(
        |key, old, new, d| {
            if old != new {
                d.advice_here(
                    "preserve retained/restored identity parameters",
                    format!("{key} differs from its qualified identity witness"),
                );
            } else {
                d.evaluated_here();
            }
        },
        |old, new, d| {
            if old != new {
                d.advice_here("preserve retained/restored identity parameters",
            "delta.identity.allowExplicitInsert differs from its qualified identity witness"
                .into());
            } else {
                d.evaluated_here();
            }
        },
        |step, old, new, d| {
            let regresses = (step > 0 && new < old) || (step < 0 && new > old);
            if !regresses {
                d.evaluated_here();
            } else if operation.as_deref() == Some("RESTORE") || operation.is_none() {
                d.gap_here("identity reset/restoration needs additional lifecycle/row evidence");
            } else {
                d.advice_here(
                    "identity high-water follows the unchanged step's direction",
                    format!("step {step}: {old} -> {new}"),
                );
            }
        },
        d,
    );
}
