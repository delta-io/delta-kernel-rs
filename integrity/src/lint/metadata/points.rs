//! Named point-in-time rules over canonical values and declared scoped analyses.

use std::sync::LazyLock;

use delta_kernel::actions::{DomainMetadata, Protocol};
use delta_kernel::schema::{DataType, PrimitiveType};
use std::collections::BTreeSet;

use super::analyses::{self, DomainProvider, PropertyProvider, ProtocolProvider};
use super::property_values;
use crate::lint::visit::metadata::{MetadataRoot, visit_metadata};
use crate::lint::visit::typed::{Diagnostics, Finished, State};
macro_rules! source_points {
    ($($name:ident),+ $(,)?) => {$ (
        /// Retains the rule's source-only contract on the selected metadata root.
        pub(in crate::lint) fn $name() -> &'static dyn Finished<MetadataRoot> {
            static CHECK: fn(&super::MetadataFacts<'_>,
                &mut crate::lint::rules::RuleRun<'_>) = analyses::source::$name;
            &CHECK
        }
    )+};
}

/// Protocol compatibility uses independently established version operands.
pub(in crate::lint) fn protocol_compatibility() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::protocols())
                .on_commit(check_compatibility)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the declared protocol feature classification contract over shared qualified observations.
pub(in crate::lint) fn feature_classification() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::protocols())
                .on_commit(classification)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the declared protocol feature dependencies contract over shared qualified observations.
pub(in crate::lint) fn feature_dependencies() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::protocols())
                .on_commit(dependencies)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the declared protocol feature unknown contract over shared qualified observations.
pub(in crate::lint) fn feature_unknown() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::protocols())
                .on_commit(unknown)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Checks the declared protocol feature coverage contract over shared qualified observations.
pub(in crate::lint) fn feature_coverage() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::protocols())
                .on_commit(check_coverage)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named property contract with only its declared scoped analyses.
pub(in crate::lint) fn property_unknown() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::properties())
                .on_commit(unknown_property)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named property contract with only its declared scoped analyses.
pub(in crate::lint) fn property_feature() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state((analyses::properties(), analyses::protocols()))
                .on_commit(property_contracts)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named property contract with only its declared scoped analyses.
pub(in crate::lint) fn typed_feature_use() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state((analyses::properties(), analyses::protocols()))
                .on_commit(activated_features)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named canonical domain point predicate.
pub(in crate::lint) fn typed_domain_dependency() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::domains())
                .on_commit(domain_dependencies)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named canonical domain point predicate.
pub(in crate::lint) fn typed_domain_unknown() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::domains())
                .on_commit(unknown_domains)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

/// Finishes the named canonical domain point predicate.
pub(in crate::lint) fn typed_domain_row_tracking() -> &'static dyn Finished<MetadataRoot> {
    static CHECK: LazyLock<Box<dyn Finished<MetadataRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_metadata()
                .with_state(analyses::domains())
                .on_commit(row_tracking)
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

source_points!(
    protocol_fields,
    protocol_version,
    protocol_features,
    property_syntax,
    feature_use
);

source_points!(
    domain_fields,
    domain_json,
    domain_dependency,
    domain_unknown,
    domain_row_tracking,
    domain_clustering
);

/// Feature activation triggers are shared by preparation and their ordinary point predicate.
pub(super) const ACTIVATIONS: &[(&str, &[&str])] = &[
    ("delta.appendOnly", &["appendOnly"]),
    ("delta.enableChangeDataFeed", &["changeDataFeed"]),
    ("delta.enableDeletionVectors", &["deletionVectors"]),
    (
        "delta.enableTypeWidening",
        &["typeWidening", "typeWidening-preview"],
    ),
    ("delta.enableIcebergCompatV1", &["icebergCompatV1"]),
    ("delta.enableIcebergCompatV2", &["icebergCompatV2"]),
    ("delta.enableIcebergCompatV3", &["icebergCompatV3"]),
    ("delta.enableIcebergNativeV4", &["icebergNativeV4-preview"]),
    ("delta.enableRowTracking", &["rowTracking"]),
    ("delta.enableInCommitTimestamps", &["inCommitTimestamp"]),
    (
        "delta.enableVariantShredding",
        &["variantShredding", "variantShredding-preview"],
    ),
];

pub(super) fn property_value(key: &str, text: &str, d: &mut Diagnostics<'_, '_>) {
    match property_values::validate(key, text) {
        property_values::Validation::Valid => d.evaluated_here(),
        property_values::Validation::Invalid { expected, observed } => {
            d.violation_here(&expected, observed)
        }
        property_values::Validation::Blocked(reason) => d.gap_here(reason),
    }
}

pub(super) fn system_feature(name: &str) -> Option<&'static str> {
    match name {
        "delta.rowTracking" => Some("rowTracking"),
        "delta.clustering" => Some("clustering"),
        _ => None,
    }
}

pub(super) fn distinct_hidden_name(name: &str, seen: &mut BTreeSet<String>) -> bool {
    !name.is_empty() && seen.insert(name.to_lowercase())
}

pub(super) fn hidden_names_collide(name: &str, column: &str) -> bool {
    name.to_lowercase() == column.to_lowercase()
}

pub(super) fn clustering_partitions(count: usize, d: &mut Diagnostics<'_, '_>) {
    if count != 0 {
        d.violation_here(
            "unpartitioned clustered table",
            "partitionColumns is not empty",
        );
    }
}

pub(super) fn clustering_live(domain: &DomainMetadata, d: &mut Diagnostics<'_, '_>) {
    clustering_removal(domain.is_removed(), d);
}

pub(super) fn clustering_removal(removed: bool, d: &mut Diagnostics<'_, '_>) {
    if removed {
        d.violation_here(
            "live clustering domain for clustered table",
            "clustering domain removed",
        );
    }
}

pub(super) fn missing_clustering_domain(d: &mut Diagnostics<'_, '_>) {
    d.violation_here(
        "clustering domain for clustered table",
        "delta.clustering is absent",
    );
}

pub(super) fn clustering_path(
    path: &[String],
    seen: &mut BTreeSet<Vec<String>>,
    d: &mut Diagnostics<'_, '_>,
) -> bool {
    if path.is_empty() {
        d.violation_here("nonempty column-name path", "empty path");
        return false;
    }
    if !seen.insert(path.to_vec()) {
        d.violation_here(
            "distinct clustering paths",
            format!("duplicate path {path:?}"),
        );
    }
    true
}

pub(super) fn clustering_type(data_type: &DataType, d: &mut Diagnostics<'_, '_>) {
    match data_type {
        DataType::Struct(_) | DataType::Array(_) | DataType::Map(_) => d.violation_here(
            "comparable primitive clustering column",
            "complex clustering type",
        ),
        DataType::Variant(_) | DataType::File(_) | DataType::Primitive(PrimitiveType::Void) => d
            .violation_here(
                "comparable primitive clustering column",
                data_type.to_string(),
            ),
        DataType::Primitive(
            PrimitiveType::Byte
            | PrimitiveType::Short
            | PrimitiveType::Integer
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::Boolean
            | PrimitiveType::String
            | PrimitiveType::Binary
            | PrimitiveType::Date
            | PrimitiveType::Timestamp
            | PrimitiveType::TimestampNtz
            | PrimitiveType::Decimal(_),
        ) => d.evaluated_here(),
        _ => d.gap_here("clustering column comparability unavailable"),
    }
}

fn check_compatibility(
    state: &State<'_, ProtocolProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state
        .protocols()
        .versions(compatible_protocol, compatible_versions, d);
}

fn compatible_protocol(protocol: &Protocol, d: &mut Diagnostics<'_, '_>) {
    compatible_versions(
        i64::from(protocol.min_reader_version()),
        i64::from(protocol.min_writer_version()),
        d,
    );
}

fn compatible_versions(reader: i64, writer: i64, d: &mut Diagnostics<'_, '_>) {
    if reader == 3 && writer < 7 || reader == 2 && writer < 5 {
        d.violation(
            "minWriterVersion",
            "writer version at least 7 for reader 3, or 5 for reader 2",
            format!("{:?}", Some(writer)),
        );
    } else if reader > 3 || writer > 7 {
        d.gap_here("future protocol compatibility is not implemented");
    }
}

fn classification(state: &State<'_, ProtocolProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.protocols().entries(
        |key, name, info, support, d| {
            if key == "readerFeatures" && !info.reader {
                d.violation_here("writer-only feature absent from readerFeatures", name);
            }
            if key == "readerFeatures" {
                support.matching(
                    name,
                    true,
                    "reader feature also declared in writerFeatures",
                    d,
                );
            } else if info.reader {
                support.matching(
                    name,
                    false,
                    "reader-writer feature has matching reader support",
                    d,
                );
            }
        },
        d,
    );
}

fn dependencies(state: &State<'_, ProtocolProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.protocols().entries(
        |key, _, info, support, d| {
            if key == "writerFeatures" {
                for dependency in info.dependencies {
                    support.require(&[dependency], d);
                }
            }
        },
        d,
    );
}

fn unknown(state: &State<'_, ProtocolProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.protocols().entries(
        |_, name, _, _, d| {
            if name == "timestampWithoutTimezone" {
                d.gap_here("noncanonical timestamp feature alias requires compatibility evidence");
            }
        },
        d,
    );
}

fn check_coverage(state: &State<'_, ProtocolProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.protocols().writer_features(
        |version, d| {
            if version.is_some_and(|v| v > 0 && v < 7) {
                d.inapplicable_here();
            } else {
                d.gap_here("required feature declarations are unavailable");
            }
        },
        |feature, d| match feature {
            Some(info) => {
                if let Some(gap) = info.gap {
                    d.gap_here(gap);
                }
            }
            None => d.gap_here("required feature coverage contract is unavailable"),
        },
        d,
    );
    if !state.protocols().governing_available() {
        d.gap_here("feature coverage needs a governing protocol");
    }
}

fn unknown_property(
    state: &State<'_, PropertyProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.properties().keys(
        |key, d| {
            if !property_values::known(key) && key.to_ascii_lowercase().starts_with("delta.") {
                d.gap_here("reserved property semantics are not implemented");
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
}

fn property_contracts(
    state: &State<'_, (PropertyProvider, ProtocolProvider), MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let properties = state.first();
    let p = properties.properties();
    let protocols = state.second();
    let support = protocols.protocols().governing_support();
    support.observed(d);
    if !p.available(d) {
        return;
    }
    p.at_metadata(d, |d| {
        if support.supported(&["catalogManaged", "catalogOwned-preview"], d) == Some(true) {
            p.require_active("delta.enableInCommitTimestamps", d);
        }
        for version in ["V1", "V2", "V3"] {
            let key = format!("delta.enableIcebergCompat{version}");
            if p.active(&key, d) != Some(true) {
                continue;
            }
            p.require_value(
                "delta.columnMapping.mode",
                &["id", "name"],
                "active Iceberg compatibility requires active column mapping",
                d,
            );
            let mut conflict = Some(false);
            if version == "V1" {
                p.at(&key, d, |d| {
                    conflict = support.supported(&["deletionVectors"], d);
                });
            } else if version == "V2" {
                conflict = p.active("delta.enableDeletionVectors", d);
            }
            if conflict == Some(true) {
                p.at(&key, d, |d| {
                    d.violation_here(
                        "Iceberg compatibility consistent with deletion vector state",
                        "Iceberg V1 forbids DV support; Iceberg V2 forbids DV activation",
                    )
                });
            }
            for other in ["V1", "V2", "V3"] {
                if other != version
                    && p.active(&format!("delta.enableIcebergCompat{other}"), d) == Some(true)
                {
                    p.conflict(
                        &key,
                        &format!("delta.enableIcebergCompat{other}"),
                        format!("{version} and {other} are active"),
                        d,
                    );
                }
            }
            if version == "V3" {
                p.require_active("delta.enableRowTracking", d);
            }
        }
        if support.supported(&["adaptiveMetadata-preview"], d) == Some(true) {
            p.require_value(
                "delta.columnMapping.mode",
                &["id"],
                "adaptive metadata requires id mapping mode",
                d,
            );
            for key in [
                "delta.enableRowTracking",
                "delta.enableDeletionVectors",
                "delta.enableInCommitTimestamps",
            ] {
                p.require_active(key, d);
            }
            if support.supported(&["v2Checkpoint"], d) == Some(true) {
                d.violation_here(
                    "adaptive metadata and V2 checkpoints mutually exclusive",
                    "both features are supported",
                );
            }
        }
        if p.active("delta.enableIcebergNativeV4", d) == Some(true) {
            for key in [
                "delta.enableIcebergCompatV1",
                "delta.enableIcebergCompatV2",
                "delta.enableIcebergCompatV3",
                "delta.appendOnly",
                "delta.enableChangeDataFeed",
            ] {
                if p.active(key, d) == Some(true) {
                    p.at(key, d, |d| {
                        d.violation_here(
                            "property inactive with native Iceberg V4 metadata",
                            "conflicting property is active",
                        )
                    });
                }
            }
        }
    });
}

fn activated_features(
    state: &State<'_, (PropertyProvider, ProtocolProvider), MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    let properties = state.first();
    let p = properties.properties();
    let protocols = state.second();
    let support = protocols.protocols().governing_support();
    if !p.available(d) {
        return;
    }
    for (key, names) in ACTIVATIONS {
        if p.active(key, d) == Some(true) {
            p.at(key, d, |d| support.require(names, d));
        }
    }
    if p.active("delta.enableIcebergNativeV4", d) == Some(true) {
        p.at("delta.enableIcebergNativeV4", d, |d| {
            support.require(&["adaptiveMetadata-preview"], d)
        });
    }
    if let Some(checkpoint) = p.value("delta.checkpointPolicy", d) {
        p.at("delta.checkpointPolicy", d, |d| {
            if checkpoint == "v2" {
                support.require(&["v2Checkpoint"], d);
            } else if checkpoint != "classic" {
                d.gap_here("checkpoint policy semantics cannot be established");
            }
        });
    }
    p.presence("delta.requireCheckpointProtectionBeforeVersion", d, |d| {
        support.require(&["checkpointProtection"], d);
    });
    p.governing_keys(d, |key, d| {
        if key.starts_with("delta.constraints.") {
            support.require(&["checkConstraints"], d);
        } else if key == "delta.fileType.writeLocation" {
            support.require(&["fileType", "fileType-preview"], d);
        }
    });
}

fn domain_dependencies(
    state: &State<'_, DomainProvider, MetadataRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.domains().each(
        |domain, d| {
            state.domains().require_domain(domain.is_removed(), d);
            d.evaluated("domain");
            if let Some(feature) = system_feature(domain.domain()) {
                d.evaluated("removed");
                if !domain.is_removed() {
                    state.domains().require_current(feature, d);
                }
            }
        },
        d,
    );
}

fn unknown_domains(state: &State<'_, DomainProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.domains().keys(
        |domain, d| unknown_domain_name(domain.domain(), d),
        unknown_domain_name,
        d,
    );
}

fn unknown_domain_name(name: &str, d: &mut Diagnostics<'_, '_>) {
    if name.starts_with("delta.") && !matches!(name, "delta.rowTracking" | "delta.clustering") {
        d.gap_here("unimplemented reserved system-domain semantics");
    }
}

fn row_tracking(state: &State<'_, DomainProvider, MetadataRoot>, d: &mut Diagnostics<'_, '_>) {
    state.domains().markers(
        |mark, d| {
            if mark < -1 {
                d.violation_here(
                    "row id high water mark at least -1",
                    format!("{:?}", Some(mark)),
                );
            }
        },
        d,
    );
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::lint::metadata::{self, MetadataFacts};
    use crate::lint::report::Builder;
    use crate::lint::visit::typed;
    use crate::lint::{Config, RawCommit, actions, facts};

    #[rstest::rstest]
    #[case::absent(r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#, 1, 0)]
    #[case::entries(concat!(r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"#,
        r#""writerFeatures":["catalogManaged","aFutureFeature"]}}"#), 0, 2)]
    fn metadata_writer_observations_leave_applicability_and_policy_to_the_author(
        #[case] raw: &str,
        #[case] expected_absent: usize,
        #[case] expected_entries: usize,
    ) {
        // GIVEN: a declared coverage gap and an unknown feature can both be observed independently.
        let input = [RawCommit::new(0, raw)];
        let prepared = facts::prepare(&input, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = metadata::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let absent = AtomicUsize::new(0);
        let entries = AtomicUsize::new(0);
        let assertion = visit_metadata()
            .with_state(analyses::protocols())
            .on_commit(|state, d| {
                state.protocols().writer_features(
                    |version, d| {
                        assert_eq!(version, Some(2));
                        absent.fetch_add(1, Ordering::Relaxed);
                        d.evaluated_here();
                    },
                    |feature, d| {
                        let index = entries.fetch_add(1, Ordering::Relaxed);
                        assert_eq!(feature.and_then(|info| info.gap).is_some(), index == 0);
                        assert_eq!(feature.is_none(), index == 1);
                        d.evaluated_here();
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: an author installs its own applicability and catalog-observation callbacks.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.feature.coverage", &assertion)],
            &facts,
            &mut builder,
        );
        // THEN: the shared analysis emits no feature-coverage policy on the author's behalf.
        let report = builder.finish();
        assert_eq!(absent.load(Ordering::Relaxed), expected_absent);
        assert_eq!(entries.load(Ordering::Relaxed), expected_entries);
        assert!(
            !report
                .findings()
                .iter()
                .any(|f| f.rule == "metadata.feature.coverage")
        );
        assert!(
            report
                .coverage()
                .iter()
                .filter(|c| c.rule == "metadata.feature.coverage")
                .all(|c| c.disposition == crate::lint::Disposition::Evaluated)
        );
    }
}
