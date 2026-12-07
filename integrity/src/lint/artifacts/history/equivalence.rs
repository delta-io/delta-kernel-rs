//! Qualified current-state equality never substitutes for an undeclared history-provider proof.

use std::collections::BTreeMap;

use super::cohorts::source_at;
use crate::lint::artifacts::replay::State;
use crate::lint::facts::CommitEvidence;
use crate::lint::metadata::{Kind, Node, View};
use crate::lint::visit::canonical::Cache;
use crate::lint::{Fact, Location};

pub(super) fn same_successor(
    left: &State,
    right: &State,
    cache: &Cache,
    evidence: &[CommitEvidence<'_>],
) -> bool {
    left.version == right.version
        && left.unresolved_add_paths() == right.unresolved_add_paths()
        && same_contents(left, right, cache, evidence)
}

/// Distinguishes qualified inequality from an unavailable execution-join proof.
pub(super) fn compare_successor(
    left: &State,
    right: &State,
    cache: &Cache,
    evidence: &[CommitEvidence<'_>],
) -> Option<bool> {
    if same_contents(left, right, cache, evidence) {
        return (left.unresolved_add_paths() == right.unresolved_add_paths()).then_some(true);
    }
    (same_contents(left, left, cache, evidence) && same_contents(right, right, cache, evidence))
        .then_some(false)
}

fn same_contents(
    left: &State,
    right: &State,
    cache: &Cache,
    evidence: &[CommitEvidence<'_>],
) -> bool {
    left.version == right.version
        && left.files_closed
        && right.files_closed
        && left.removes_closed
        && right.removes_closed
        && left.live_domains_closed
        && right.live_domains_closed
        && left.txns_closed
        && right.txns_closed
        && same_files(&left.files, &right.files, &cache.adds, evidence)
        && same_files(&left.removes, &right.removes, &cache.removes, evidence)
        && same_live_domains(&left.domains, &right.domains, evidence)
        && same_keyed(&left.txns, &right.txns, false, evidence)
        && same_payload(&left.protocol, &right.protocol, false, evidence)
        && same_payload(&left.metadata, &right.metadata, false, evidence)
}

fn same_files<K: Ord, T>(
    left: &BTreeMap<K, Node>,
    right: &BTreeMap<K, Node>,
    canonical: &BTreeMap<crate::lint::Subject, Result<T, String>>,
    evidence: &[CommitEvidence<'_>],
) -> bool {
    left.values()
        .chain(right.values())
        .all(|node| canonical.get(&node.subject).is_some_and(Result::is_ok))
        && same_keyed(left, right, true, evidence)
}

fn same_keyed<K: Ord>(
    left: &BTreeMap<K, Node>,
    right: &BTreeMap<K, Node>,
    file: bool,
    evidence: &[CommitEvidence<'_>],
) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|((key, left), (other, right))| {
            key == other && same_payload(left, right, file, evidence)
        })
}

// Unknown qualifications are never equality. Source event flags remain in original callbacks.
fn same_payload(left: &Node, right: &Node, file: bool, evidence: &[CommitEvidence<'_>]) -> bool {
    if left
        .origins()
        .iter()
        .chain(right.origins())
        .any(|origin| !qualified_origin(origin, evidence))
    {
        return false;
    }
    match (&left.fact, &right.fact) {
        (Fact::Absent { .. }, Fact::Absent { .. }) => return true,
        (Fact::Usable { .. }, Fact::Usable { .. }) => {}
        _ => return false,
    }
    if left.null() || right.null() {
        return left.null() && right.null();
    }
    if left.kind(Kind::Object) && right.kind(Kind::Object) {
        let members = |node: &Node| {
            let values: Vec<_> = node
                .members()
                .into_iter()
                .filter(|(key, _)| !file || key != "dataChange")
                .collect();
            let count = values.len();
            let keyed: BTreeMap<_, _> = values.into_iter().collect();
            (count == keyed.len()).then_some(keyed)
        };
        return members(left)
            .zip(members(right))
            .is_some_and(|(left, right)| same_keyed(&left, &right, false, evidence));
    }
    if left.kind(Kind::Array) && right.kind(Kind::Array) {
        let left = left.elements();
        let right = right.elements();
        return left.len() == right.len()
            && left
                .iter()
                .zip(&right)
                .all(|(left, right)| same_payload(left, right, false, evidence));
    }
    let Some((left, right)) = left.value().zip(right.value()) else {
        return false;
    };
    match (&left.view, &right.view) {
        (
            View::Arrow {
                array: left,
                row: a,
            },
            View::Arrow {
                array: right,
                row: b,
            },
        ) => {
            left.data_type() == right.data_type()
                && left.slice(*a, 1).to_data() == right.slice(*b, 1).to_data()
        }
        _ => left
            .view
            .scalar()
            .zip(right.view.scalar())
            .is_some_and(|(a, b)| a == b),
    }
}

fn qualified_origin(origin: &Location, evidence: &[CommitEvidence<'_>]) -> bool {
    if origin.unique {
        return true;
    }
    source_at(evidence, origin.source.version)
        .and_then(|input| input.sources.get(origin.source.occurrence))
        .is_some_and(|source| {
            source.enumeration_closed
                && source.raw.version == origin.source.version
                && source.raw.source == origin.source.source
        })
}

fn same_live_domains(
    left: &BTreeMap<String, Node>,
    right: &BTreeMap<String, Node>,
    evidence: &[CommitEvidence<'_>],
) -> bool {
    let live = |node: &&Node| node.field("removed").boolean() == Some(false);
    if left.values().filter(live).count() != right.values().filter(live).count() {
        return false;
    }
    left.iter()
        .filter(|(_, node)| node.field("removed").boolean() == Some(false))
        .all(|(key, node)| {
            right
                .get(key)
                .filter(|node| node.field("removed").boolean() == Some(false))
                .is_some_and(|other| same_payload(node, other, false, evidence))
        })
}
