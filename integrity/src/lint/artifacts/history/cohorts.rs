//! Source cohorts borrow actual qualified occurrences without selecting or rewriting parents.

use crate::lint::Fact;
use crate::lint::actions::{Commit, CommitView};
use crate::lint::artifacts::replay::State;
use crate::lint::facts::{CommitEvidence, CommitSource};
use crate::lint::metadata::Node;

pub(super) fn cohort_commit(
    commit: &Commit,
    source: &CommitSource<'_>,
    occurrence: usize,
    before: &State,
) -> Commit {
    let actions = commit
        .actions
        .iter()
        .filter(|action| {
            !action.node.origins().is_empty()
                && action.node.origins().iter().all(|origin| {
                    origin.source.source == source.raw.source
                        && origin.source.version == source.raw.version
                        && origin.source.occurrence == occurrence
                })
        })
        .cloned()
        .collect();
    let mut scoped = Commit {
        version: commit.version,
        actions,
        closed: source.enumeration_closed,
        protocol: before.protocol.clone(),
        metadata: before.metadata.clone(),
        statistics: Default::default(),
    };
    scoped.statistics = scoped
        .actions
        .iter()
        .filter_map(|action| {
            commit
                .statistics
                .get(&action.node.subject)
                .map(|source| (action.node.subject.clone(), source.clone()))
        })
        .collect();
    contextual_commit(&scoped, before)
}

pub(super) fn contextual_commit(commit: &Commit, before: &State) -> Commit {
    let adjacent = before.version.map_or(commit.version == 0, |version| {
        version.checked_add(1) == Some(commit.version)
    });
    let inherited = |name: &str, prior: &Node| {
        let nodes: Vec<_> = commit
            .actions
            .iter()
            .filter(|action| action.name == name)
            .collect();
        if nodes.len() == 1 {
            return nodes[0].node.clone();
        }
        if nodes.is_empty() && adjacent {
            return prior.clone();
        }
        let origins = nodes
            .iter()
            .flat_map(|action| action.node.origins().to_vec())
            .collect();
        Node {
            subject: crate::lint::Subject::Commit,
            fact: if nodes.is_empty() {
                Fact::Unavailable {
                    reason: "candidate predecessor is unavailable".into(),
                    origins,
                }
            } else {
                Fact::Ambiguous { origins }
            },
        }
    };
    Commit {
        version: commit.version,
        actions: commit.actions.clone(),
        closed: commit.closed,
        protocol: inherited("protocol", &before.protocol),
        metadata: inherited("metaData", &before.metadata),
        statistics: commit.statistics.clone(),
    }
}

pub(super) fn next_view<'a>(commit: &'a Commit, before: &'a State) -> CommitView<'a> {
    let mut view = commit.view();
    if !commit.actions.iter().any(|a| a.name == "protocol") {
        view.protocol = &before.protocol;
    }
    if !commit.actions.iter().any(|a| a.name == "metaData") {
        view.metadata = &before.metadata;
    }
    view
}

pub(super) fn source_at<'a>(
    evidence: &'a [CommitEvidence<'_>],
    version: u64,
) -> Option<&'a CommitEvidence<'a>> {
    evidence
        .binary_search_by_key(&version, |commit| commit.version)
        .ok()
        .map(|index| &evidence[index])
}
