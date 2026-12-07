//! Historical metadata policies over one branch-shared qualified analysis.

mod clocks;
mod commit_info;
mod domains;
mod identity;
mod mapping;
mod native;
mod protocol;
mod transitions;
mod types;

use std::sync::LazyLock;

use crate::lint::metadata::advanced::History;
use crate::lint::visit::history::{Bounds, Recipe, Sources, visit_log_history};
use crate::lint::visit::typed::{Diagnostics, Prepared, Provider, State};

/// Requests branch history without asserting equivalence from the ending table payload.
pub(in crate::lint) struct HistoricalMetadata;
impl Provider for HistoricalMetadata {
    const METADATA_HISTORY: bool = true;
    type Value<'a> = (&'a History, &'a Prepared<'a>);
    fn get<'a>(frame: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        let history = frame
            .metadata_history
            .ok_or("historical metadata join is unavailable")?;
        Ok((history, frame))
    }
}

pub(in crate::lint) fn transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(transition_check));
    CHECK.as_ref()
}

pub(in crate::lint) fn timestamp_history() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> = LazyLock::new(|| branch_rule(clocks::order));
    CHECK.as_ref()
}

pub(in crate::lint) fn timestamp_markers() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> = LazyLock::new(|| branch_rule(clocks::markers));
    CHECK.as_ref()
}

pub(in crate::lint) fn domain_predecessor() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(domains::predecessor));
    CHECK.as_ref()
}

pub(in crate::lint) fn domain_preimage() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(domains::preimage));
    CHECK.as_ref()
}

pub(in crate::lint) fn domain_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(domains::transition));
    CHECK.as_ref()
}

pub(in crate::lint) fn native_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(native::activation));
    CHECK.as_ref()
}

pub(in crate::lint) fn native_partitions() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(native::partitions));
    CHECK.as_ref()
}

pub(in crate::lint) fn compat_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(transitions::compatibility));
    CHECK.as_ref()
}

pub(in crate::lint) fn iceberg_partitions() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(transitions::partitions));
    CHECK.as_ref()
}

pub(in crate::lint) fn mapping_mode_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(transitions::mapping_mode));
    CHECK.as_ref()
}

/// Checks retained native map key structure through the shared endpoint inventory.
pub(in crate::lint) fn native_map_keys() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(native::map_keys));
    CHECK.as_ref()
}

/// Checks qualified column mapping relationships on the selected original.
pub(in crate::lint) fn mapping_history() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(mapping::mapping_history));
    CHECK.as_ref()
}

/// Checks qualified column mapping relationships on the selected original.
pub(in crate::lint) fn mapping_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(mapping::mapping_transition));
    CHECK.as_ref()
}

/// Checks protocol transitions with branch-qualified support and historical use.
pub(in crate::lint) fn protocol_upgrade() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(protocol::protocol_upgrade));
    CHECK.as_ref()
}

/// Checks protocol transitions with branch-qualified support and historical use.
pub(in crate::lint) fn protocol_drop() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(protocol::protocol_drop));
    CHECK.as_ref()
}

/// Checks original column defaults and qualified identity lifecycle evidence.
pub(in crate::lint) fn default_transition() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(identity::default_transition));
    CHECK.as_ref()
}

/// Checks original column defaults and qualified identity lifecycle evidence.
pub(in crate::lint) fn identity_history() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(identity::identity_history));
    CHECK.as_ref()
}

/// Checks primitive type history against qualified original events and RESTORE targets.
pub(in crate::lint) fn type_history() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(types::type_history));
    CHECK.as_ref()
}

/// Checks schema evolution against actual command intent and adjacent qualified types.
pub(in crate::lint) fn schema_evolution() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(types::schema_evolution));
    CHECK.as_ref()
}

/// Checks original commit summary obligations with shared catalog and timestamp history.
pub(in crate::lint) fn commit_info() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> =
        LazyLock::new(|| branch_rule(commit_info::requirements));
    CHECK.as_ref()
}

fn branch_rule<F>(check: F) -> Box<dyn Recipe + Send>
where
    F: Fn(&State<'_, HistoricalMetadata>, &mut (), &mut Diagnostics<'_, '_>)
        + Send
        + Sync
        + 'static,
{
    Box::new(
        visit_log_history(Bounds::Selected, Sources::ALL)
            .with_state(HistoricalMetadata)
            .with_local_state(|| ())
            .bootstrap_from(0)
            .starting_from_checkpoint()
            .starting_from_crc()
            .on_commit(check)
            .finish_history(),
    )
}

fn transition_check(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.mapping_maxima(
        |old, new, d| {
            if new < old {
                d.violation_here(
                    "nondecreasing column-mapping maximum id",
                    format!("{old} -> {new}"),
                );
            }
        },
        d,
    );
}
