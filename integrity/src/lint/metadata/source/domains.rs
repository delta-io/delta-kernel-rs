use super::{Kind, Node, SourceFacts, raw_fields};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, RawValue, Subject};

pub(in crate::lint::metadata) fn json(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for node in &facts.domains {
        let name = node.field("domain");
        if !name.usable(Kind::String, run) {
            continue;
        }
        if matches!(
            name.string(),
            Some("delta.rowTracking" | "delta.clustering")
        ) {
            raw_fields(node, "configuration", |config| {
                if config.usable(Kind::String, run) {
                    embedded(&facts.embedded(config), run);
                }
            });
        } else {
            node.inapplicable(run);
        }
    }
    enumeration(facts, run);
}

pub(in crate::lint::metadata) fn row_tracking(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for node in &facts.domains {
        let domain = node.field("domain");
        if !domain.usable(Kind::String, run) {
            continue;
        }
        if domain.string() != Some("delta.rowTracking") {
            node.inapplicable(run);
            continue;
        }
        raw_fields(node, "configuration", |text| {
            let config = facts.embedded(text);
            if config.usable(Kind::Object, run) {
                raw_fields(&config, "rowIdHighWaterMark", |value| {
                    value.require(Kind::Integer, true, run);
                });
            }
        });
    }
    enumeration(facts, run);
}

pub(in crate::lint::metadata) fn clustering(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for node in &facts.domains {
        let domain = node.field("domain");
        if !domain.usable(Kind::String, run) {
            continue;
        }
        if domain.string() != Some("delta.clustering") {
            node.inapplicable(run);
            continue;
        }
        raw_fields(node, "configuration", |text| {
            let config = facts.embedded(text);
            if config.usable(Kind::Object, run) {
                raw_fields(&config, "clusteringColumns", |value| {
                    clustering_columns(value, run)
                });
            }
        });
    }
    enumeration(facts, run);
}

fn enumeration(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    if !facts.domain_closed {
        run.block(
            Subject::Commit,
            &facts.env.origins,
            "domain state enumeration is unavailable after missing or unclassified history",
        );
    }
}

fn clustering_columns(columns: &Node, run: &mut RuleRun<'_>) {
    if !columns.require(Kind::Array, true, run) {
        return;
    }
    for path in columns.elements() {
        if path.require(Kind::Array, true, run) {
            for segment in path.elements() {
                segment.require(Kind::String, true, run);
            }
        }
    }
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
            child.fact = Fact::Usable {
                value: RawValue::Null,
                origins,
            };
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
