//! Named scalar policies for selected metadata and current action contracts.

use std::sync::LazyLock;

use super::analyses::action_contracts::{ActionContractsProvider, action_contracts};
use super::source;
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};

/// Checks the two independently required governing table actions.
pub(in crate::lint) fn state() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(action_contracts())
                .on_commit(required)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks independently qualified table identifier spellings.
pub(in crate::lint) fn id() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(action_contracts())
                .on_commit(identifiers)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks provider support independently of complete metadata construction.
pub(in crate::lint) fn format() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(action_contracts())
                .on_commit(providers)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks metadata reconciliation multiplicities within each original source cohort.
pub(in crate::lint) fn unique() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(action_contracts())
                .on_commit(multiplicities)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Rejects checkpoint-only action kinds observed in the selected original commit.
pub(in crate::lint) fn context() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(action_contracts())
                .on_commit(action_names)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn action_names(
    state: &State<'_, ActionContractsProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.action_contracts().action_names(commit_action, d);
}

fn commit_action(name: &str, d: &mut Diagnostics<'_, '_>) {
    if matches!(name, "sidecar" | "checkpointMetadata") {
        d.violation_here(
            "checkpoint-only actions outside JSON commits",
            "checkpoint-only action in a JSON commit",
        );
        d.evaluated_here();
    }
}

fn multiplicities(
    state: &State<'_, ActionContractsProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state
        .action_contracts()
        .reconciliation_counts(one_action, d);
}

fn one_action(count: usize, d: &mut Diagnostics<'_, '_>) {
    if count > 1 {
        d.violation_here(
            "one action per metadata reconciliation key",
            "multiple actions reconcile to the same metadata key",
        );
    }
    d.evaluated_here();
}

fn providers(
    state: &State<'_, ActionContractsProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.action_contracts().providers(provider, d);
}

fn provider(text: &str, d: &mut Diagnostics<'_, '_>) {
    if text != "parquet" {
        d.gap_here("non-Parquet provider semantics are not implemented");
    }
}

fn identifiers(
    state: &State<'_, ActionContractsProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.action_contracts().ids(guid, d);
}

fn guid(text: &str, d: &mut Diagnostics<'_, '_>) {
    if !source::valid_guid(text) {
        if source::alternative_guid(text) {
            d.gap_here("GUID spelling outside canonical or compact subset");
        } else {
            d.violation_here("GUID with a valid hyphen layout", text);
            d.evaluated_here();
        }
    }
}

fn required(state: &State<'_, ActionContractsProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.action_contracts().table_actions(required_action, d);
}

fn required_action(present: bool, d: &mut Diagnostics<'_, '_>) {
    if !present {
        d.violation_here("required table action", "table action is absent");
        d.evaluated_here();
    }
}
