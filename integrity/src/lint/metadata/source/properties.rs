use super::super::property_values;

use super::{Kind, Node, SourceFacts};
use crate::lint::rules::RuleRun;

pub(in crate::lint::metadata) fn check(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.metadata.uncertain() {
        facts
            .metadata
            .block(run, "governing metadata is ambiguous or unavailable");
    }
    for metadata in facts.metadata_inputs() {
        if !metadata.usable(Kind::Object, run) {
            continue;
        }
        let maps: Vec<_> = metadata
            .members()
            .into_iter()
            .filter(|(key, _)| key == "configuration")
            .map(|(_, value)| value)
            .collect();
        if maps.is_empty() {
            metadata.field("configuration").usable(Kind::Object, run);
        }
        for map in maps {
            if map.usable(Kind::Object, run) {
                for (key, value) in map.members() {
                    syntax(&key, &value, run);
                }
            }
        }
    }
}

fn syntax(key: &str, node: &Node, run: &mut RuleRun<'_>) {
    if !node.usable(Kind::String, run) {
        return;
    }
    if let Some(text) = node.string() {
        match property_values::validate(key, text) {
            property_values::Validation::Valid => node.evaluated(run),
            property_values::Validation::Invalid { expected, observed } => {
                node.violation(run, &expected, observed)
            }
            property_values::Validation::Blocked(reason) => node.block(run, reason),
        }
    }
}
