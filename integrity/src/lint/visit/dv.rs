//! Deletion-vector support and creation requirements over canonical actions and providers.

use std::sync::LazyLock;

use delta_kernel::actions::{Add, Remove};
use delta_kernel::table_features::TableFeature;

use super::before::{
    BeforeStateProvider, EffectiveMetadataProvider, before_state, effective_metadata,
};
use super::typed::{
    CommitRoot, Diagnostics, EndAssertion, Finished, Prepared, State, TableConfigurationProvider,
    table_configuration,
};
use super::visit_commits;
use crate::lint::rules::RuleRun;

/// Requires activation for new DVs while preserving exact historical reuse.
pub(in crate::lint) fn creation() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit_commits()
                .with_state((before_state(), effective_metadata()))
                .assert_add(check_creation),
        )
    });
    CHECK.as_ref()
}

/// Checks current ADD/Remove DV field types, nonnegative integers and signed 32-bit size/offset
/// limits.
///
/// Inline deletion vectors must omit offset; independently qualified fields remain checkable.
pub(in crate::lint) fn fields() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<super::content::Content, _, CommitRoot>::new(
            check_fields,
        ))
    });
    CHECK.as_ref()
}

/// Canonical action checks share configuration; partial source checks retain independent evidence.
pub(in crate::lint) fn deletion_vectors(prepared: &Prepared<'_>, run: &mut RuleRun<'_>) {
    let selected = |action: &crate::lint::actions::Action| {
        let dv = action.node.field("deletionVector");
        !dv.absent() && !dv.null()
    };
    super::visit_commits()
        .with_state(table_configuration())
        .assert_add(add_dv)
        .check_matching(prepared, run, selected);
    super::visit_commits()
        .with_state(table_configuration())
        .assert_remove(remove_dv)
        .check_matching(prepared, run, selected);
    crate::lint::physical::dv::feature_partial(prepared, run);
}

fn check_creation(
    add: &Add,
    state: &State<'_, (BeforeStateProvider, EffectiveMetadataProvider)>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    if add.deletion_vector.is_none() {
        return;
    }
    let metadata = state.second();
    if metadata.known_enabled("delta.enableDeletionVectors", diagnostics) {
        return;
    }
    if state.first().has_prior_add(add, diagnostics) != Some(false) {
        return;
    }
    if metadata.enabled("delta.enableDeletionVectors", diagnostics) == Some(false) {
        diagnostics.violation_field_related(
            "deletionVector",
            &metadata.property_origins("delta.enableDeletionVectors"),
            "writing a new DV requires delta.enableDeletionVectors=true",
            "effective creation property is false or absent".into(),
        );
    }
}

fn add_dv(
    add: &Add,
    state: &State<'_, TableConfigurationProvider>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    if add.deletion_vector.is_some() {
        dv_support(state, diagnostics);
    }
}

fn remove_dv(
    remove: &Remove,
    state: &State<'_, TableConfigurationProvider>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    if remove.deletion_vector().is_some() {
        dv_support(state, diagnostics);
    }
}

fn dv_support(
    state: &State<'_, TableConfigurationProvider>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    let protocol = state.table_configuration().protocol();
    for (version, minimum, features, name) in [
        (
            protocol.min_reader_version(),
            3,
            protocol.reader_features(),
            "readerFeatures",
        ),
        (
            protocol.min_writer_version(),
            7,
            protocol.writer_features(),
            "writerFeatures",
        ),
    ] {
        if version < minimum {
            diagnostics.violation(
                "deletionVector",
                "protocol supports deletion vectors",
                version.to_string(),
            );
        }
        match features {
            Some(features) if !features.contains(&TableFeature::DeletionVectors) => {
                diagnostics.violation(
                    "deletionVector",
                    "reader and writer advertise deletionVectors",
                    name,
                );
            }
            None => diagnostics.protocol_gap(name, "DV feature list is unavailable"),
            _ => {}
        }
    }
    diagnostics.evaluated("deletionVector");
}

fn check_fields(state: &State<'_, super::content::Content>, d: &mut Diagnostics<'_, '_>) {
    state.dv_fields(dv_integer, inline_offset, d);
}

fn dv_integer(value: i64, signed32: bool, d: &mut Diagnostics<'_, '_>) {
    if value < 0 {
        d.violation_here("nonnegative DV field", "negative value");
        d.evaluated_here();
    }
    if signed32 && value > i32::MAX as i64 {
        d.violation_here("DV integer fits signed 32 bits", "out-of-range integer");
        d.evaluated_here();
    }
}

fn inline_offset(d: &mut Diagnostics<'_, '_>) {
    d.violation_here("inline DV has no offset", "present offset");
    d.evaluated_here();
}
