use crate::lint::facts::CommitEvidence;
use crate::lint::metadata::{self, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Subject};

#[derive(Clone)]
pub(super) struct Action {
    pub name: String,
    pub node: Node,
}

pub(super) struct Commit {
    pub version: u64,
    pub actions: Vec<Action>,
    pub closed: bool,
    pub protocol: Node,
    pub metadata: Node,
    pub statistics: super::stats::Sources,
}

/// Borrows one commit's actions and governing P&M, independent of action line order.
pub(super) struct CommitView<'a> {
    pub version: u64,
    pub actions: &'a [Action],
    pub protocol: &'a Node,
    pub metadata: &'a Node,
    pub closed: bool,
}

impl Commit {
    pub fn view(&self) -> CommitView<'_> {
        CommitView {
            version: self.version,
            actions: &self.actions,
            protocol: &self.protocol,
            metadata: &self.metadata,
            closed: self.closed,
        }
    }
}

pub(super) fn originals(
    commits: &[CommitEvidence<'_>],
    typed: &metadata::prepare::Actions,
) -> Vec<Commit> {
    commits
        .iter()
        .map(|commit| {
            let metadata =
                metadata::prepare::governing(typed, &commit.effective.metadata, "metaData");
            let mut actions = commit
                .actions
                .iter()
                .map(|action| Action {
                    name: action.name.clone(),
                    node: metadata::prepare::action(typed, action),
                })
                .collect::<Vec<_>>();
            let statistics = super::stats::prepare_actions(&mut actions, &metadata);
            Commit {
                version: commit.version,
                actions,
                closed: commit.enumeration_closed && commit.sources.len() == 1,
                protocol: metadata::prepare::governing(
                    typed,
                    &commit.effective.protocol,
                    "protocol",
                ),
                metadata,
                statistics,
            }
        })
        .collect()
}

/// Completes commit coverage when original action enumeration is closed; otherwise records a gap.
pub(in crate::lint) fn close_cohort(commit: &CommitView<'_>, run: &mut RuleRun<'_>) {
    if !commit.closed {
        run.block(
            Subject::Commit,
            &[],
            "original action enumeration is incomplete or ambiguous",
        );
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

/// Allows independently unique witnesses or a shared source occurrence to support one check.
pub(in crate::lint) fn same_cohort(left: &Node, right: &Node) -> bool {
    left.origins().iter().all(|a| {
        right.origins().iter().all(|b| {
            (a.unique && b.unique)
                || (a.source.source == b.source.source
                    && a.source.occurrence == b.source.occurrence)
        })
    })
}

/// Uses the existing source-cohort proof, including unique native batches and real alternatives.
pub(in crate::lint) fn action_cohorts(actions: &[Action]) -> Vec<usize> {
    let mut representatives: Vec<&Node> = Vec::new();
    actions
        .iter()
        .map(|action| {
            if let Some(index) = representatives
                .iter()
                .position(|other| same_cohort(other, &action.node))
            {
                index
            } else {
                representatives.push(&action.node);
                representatives.len() - 1
            }
        })
        .collect()
}
