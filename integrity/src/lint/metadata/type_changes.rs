//! Widening point predicates over source-qualified canonical record operands.
use super::fields::{self, FieldProvider};
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
use std::sync::LazyLock;
/// Checks Delta widening records.
pub(in crate::lint) fn delta() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_delta)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the distinct Iceberg widening contract.
pub(in crate::lint) fn iceberg() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_iceberg)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks table-supplied collection paths independently of supported endpoint types.
pub(in crate::lint) fn paths() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(fields::fields())
                .on_commit(check_paths)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn check_delta(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state
        .fields()
        .schemas(|schema, d| schema.type_changes(delta_pair, d), d);
}

fn delta_pair(
    from: &delta_kernel::schema::PrimitiveType,
    to: &delta_kernel::schema::PrimitiveType,
    d: &mut Diagnostics<'_, '_>,
) {
    if super::advanced::schema::widening(from, to) {
        d.evaluated_here();
    } else {
        d.violation_here(
            "Delta protocol supported widening type change",
            format!("{from} -> {to}"),
        );
    }
}

fn check_iceberg(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    let fields = state.fields();
    let v1 = fields.supports("icebergCompatV1", d);
    let v2 = fields.supports("icebergCompatV2", d);
    let v3 = if v1 == Some(true) || v2 == Some(true) {
        Some(false)
    } else {
        fields.supports("icebergCompatV3", d).and_then(|support| {
            if support {
                fields.enabled("delta.enableIcebergCompatV3", d)
            } else {
                Some(false)
            }
        })
    };
    if [v1, v2, v3].contains(&Some(true)) {
        fields.schemas(|schema, d| schema.type_changes(iceberg_pair, d), d);
    } else if [v1, v2, v3].iter().all(|value| *value == Some(false)) {
        d.inapplicable_here();
    }
}

fn iceberg_pair(
    from: &delta_kernel::schema::PrimitiveType,
    to: &delta_kernel::schema::PrimitiveType,
    d: &mut Diagnostics<'_, '_>,
) {
    if super::advanced::schema::iceberg_compatible_widening(from, to) {
        d.evaluated_here();
    } else {
        d.violation_here(
            "Iceberg V2 supported type change",
            format!("{from} -> {to}"),
        );
    }
}

fn check_paths(state: &State<'_, FieldProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state
        .fields()
        .schemas(|schema, d| schema.type_change_paths(valid_path, d), d);
}

fn valid_path(valid: bool, d: &mut Diagnostics<'_, '_>) {
    if valid {
        d.evaluated_here();
    } else {
        d.violation_here(
            "collection fieldPath relative to its nearest named field",
            "path does not resolve to a primitive array/map child",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lint::metadata::{self, MetadataFacts};
    use crate::lint::report::Builder;
    use crate::lint::visit::typed;
    use crate::lint::{Config, RawCommit, actions, facts};

    #[test]
    fn misspelled_rule_owned_property_is_operational_not_table_corruption() {
        // GIVEN: an author requests a property absent from the established rule catalog.
        let raw = [RawCommit::new(
            0,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        )];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = metadata::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let check = visit_metadata()
            .with_state(fields::fields())
            .on_commit(|state, d| {
                state.fields().property(
                    "delta.enableIcebergCompatTypo",
                    |_, d| {
                        d.violation_here("must not execute", "wrongly bound definition");
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the actual finished-root dispatcher evaluates that definition.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.typeChanges", &check)],
            &facts,
            &mut builder,
        );
        let report = builder.finish();
        // THEN: the existing operational channel reports exit 2 without table violations.
        assert_eq!(report.exit_code(), 2);
        assert!(
            !report
                .findings()
                .iter()
                .any(|finding| finding.kind == crate::lint::DiagnosticKind::Violation)
        );
    }
}
