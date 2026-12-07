//! Source-only admission and explicit unmigrated schema contribution.

use super::super::{
    Kind, MetadataFacts, Node, analyses, domains, points, schema, source, state_nodes,
};
use crate::lint::Fact;
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{Disposition, Subject};

pub(in crate::lint) fn protocol_fields(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::protocol_fields(&facts.source, run);
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

pub(in crate::lint) fn protocol_version(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::protocol_version(&facts.source, run);
    } else {
        analyses::versions(facts, run);
    }
}

pub(in crate::lint) fn protocol_features(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::protocol_features(&facts.source, run);
    }
    analyses::features(facts, run);
}

pub(in crate::lint) fn property_syntax(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::property_syntax(&facts.source, run);
    } else {
        let mut d = Diagnostics::from_prepared(&facts.protocol, &facts.protocol, run);
        facts
            .point_properties()
            .strings(points::property_value, &mut d);
    }
}

pub(in crate::lint) fn feature_use(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    points::typed_feature_use().start(facts).finish(facts, run);
    schema::feature_use(facts, run);
    domain_dependency(facts, run);
}

pub(in crate::lint) fn domain_fields(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::domain_fields(&facts.source, run);
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

pub(in crate::lint) fn domain_json(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::domain_json(&facts.source, run);
    } else {
        native_domain_json(facts, run);
    }
}

pub(in crate::lint) fn domain_dependency(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    points::typed_domain_dependency()
        .start(facts)
        .finish(facts, run);
    facts
        .point_domains()
        .recover_dependencies(&mut Diagnostics::from_prepared(
            &facts.protocol,
            &facts.protocol,
            run,
        ));
    domains::enumeration(facts, run);
}
pub(in crate::lint) fn domain_unknown(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    points::typed_domain_unknown()
        .start(facts)
        .finish(facts, run);
    domains::enumeration(facts, run);
}
pub(in crate::lint) fn domain_row_tracking(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::domain_row_tracking(&facts.source, run);
    }
    points::typed_domain_row_tracking()
        .start(facts)
        .finish(facts, run);
    analyses::domains::row_columns(facts, run);
    domains::enumeration(facts, run);
}
pub(in crate::lint) fn domain_clustering(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::domain_clustering(&facts.source, run);
    }
    for node in state_nodes(facts, "domainMetadata", &facts.domains) {
        if node.field("domain").string() == Some("delta.clustering") {
            analyses::domains::clustering_domain(&node, facts, run);
        }
    }
    analyses::domains::clustering_table(facts, run);
    domains::enumeration(facts, run);
}

fn native_domain_json(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    for node in state_nodes(facts, "domainMetadata", &facts.domains) {
        let name = node.field("domain");
        if !name.usable(Kind::String, run) {
            continue;
        }
        if matches!(
            name.string(),
            Some("delta.rowTracking" | "delta.clustering")
        ) {
            super::super::raw_fields(&node, "configuration", |config| {
                if config.usable(Kind::String, run) {
                    embedded(&config.embedded(), run);
                }
            });
        } else {
            node.inapplicable(run);
        }
    }
    domains::enumeration(facts, run);
}
fn embedded(node: &Node, run: &mut RuleRun<'_>) {
    if matches!(node.fact, Fact::Malformed { .. }) {
        node.violation(
            run,
            "valid embedded JSON object",
            "malformed system-domain JSON",
        );
        return;
    }
    if !node.require(Kind::Object, true, run) {
        return;
    }
    duplicates(node, run);
}
fn duplicates(node: &Node, run: &mut RuleRun<'_>) {
    let members = node.members();
    for (key, child) in &members {
        if members.iter().filter(|(other, _)| other == key).count() > 1 {
            let mut child = child.clone();
            let origins = members
                .iter()
                .filter(|(other, _)| other == key)
                .flat_map(|(_, n)| n.origins().to_vec())
                .collect();
            *super::super::fact_origins_mut(&mut child.fact) = origins;
            child.block(
                run,
                format!("duplicate embedded domain key {key}; expected an unambiguous member"),
            );
        }
        duplicates(child, run);
    }
    for child in node.elements() {
        duplicates(&child, run);
    }
    node.evaluated(run);
}
