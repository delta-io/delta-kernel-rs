use super::MetadataFacts;
use crate::lint::Subject;
use crate::lint::rules::RuleRun;

pub(super) fn enumeration(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if !facts.domain_closed {
        run.block(
            Subject::Commit,
            &facts.env.origins,
            "domain state enumeration is unavailable after missing or unclassified history",
        );
    }
}
