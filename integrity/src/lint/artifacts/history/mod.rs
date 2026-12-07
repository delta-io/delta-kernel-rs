//! Borrowed reconstruction topology keeps original provenance separate from materialized roots.

mod cohorts;
mod equivalence;
mod scheduler;
pub(in crate::lint) use scheduler::Scheduler;

use crate::lint::facts::CommitEvidence;
use crate::lint::metadata::Node;
use crate::lint::{Fact, Subject, VersionEnvironment};
use std::ops::RangeInclusive;

/// An internal visitor input bound does not alter the caller's selected audit target.
#[derive(Clone, PartialEq, Eq)]
pub(in crate::lint) enum Bounds {
    Selected,
    SelectedFrom(u64),
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Explicit history ranges are exercised by authoring contract tests"
        )
    )]
    Versions(RangeInclusive<u64>),
}

impl Bounds {
    pub fn resolve(&self, selected: u64) -> RangeInclusive<u64> {
        match self {
            Self::Selected => selected..=selected,
            Self::SelectedFrom(first) => *first..=selected,
            Self::Versions(range) => range.clone(),
        }
    }
}

/// Artifact observations never install these reconstruction policies implicitly.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::lint) struct Roots {
    pub checkpoint: bool,
    pub crc: bool,
}

/// Source selection is independent from observing artifacts or allowing reconstruction roots.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::lint) struct Sources {
    pub originals: bool,
    pub checkpoints: bool,
    pub crcs: bool,
    pub compactions: bool,
}

impl Sources {
    pub const ORIGINALS: Self = Self {
        originals: true,
        checkpoints: false,
        crcs: false,
        compactions: false,
    };
    pub const ALL: Self = Self {
        originals: true,
        checkpoints: true,
        crcs: true,
        compactions: true,
    };
}

/// The history driver borrows already prepared original evidence for the selected endpoint.
pub(in crate::lint) struct Graph<'a> {
    pub environment: &'a VersionEnvironment,
    pub commits: &'a [CommitEvidence<'a>],
    pub anchor: Node,
    pub bounds: RangeInclusive<u64>,
    pub sources: Sources,
}

impl<'a> Graph<'a> {
    pub fn new(environment: &'a VersionEnvironment, commits: &'a [CommitEvidence<'a>]) -> Self {
        Self {
            environment,
            commits,
            bounds: 0..=environment.version,
            sources: Sources::ORIGINALS,
            anchor: Node {
                subject: Subject::Commit,
                fact: Fact::Absent {
                    origins: environment.origins.clone(),
                },
            },
        }
    }

    pub fn within(&self, bounds: &Bounds, sources: Sources) -> Graph<'a> {
        let bounds = bounds.resolve(self.environment.version);
        let start = self
            .commits
            .partition_point(|commit| commit.version < *bounds.start());
        let end = self
            .commits
            .partition_point(|commit| commit.version <= *bounds.end());
        Self {
            environment: self.environment,
            commits: self.commits.get(start..end).unwrap_or(&[]),
            anchor: self.anchor.clone(),
            bounds,
            sources,
        }
    }
}

#[cfg(test)]
mod tests;

/// Compatible declarations share one traversal; differing bounds are distinct requested inputs.
pub(in crate::lint) fn groups<'a>(
    checks: &[(&'static str, &'a dyn crate::lint::visit::history::Recipe)],
) -> Vec<Vec<(&'static str, &'a dyn crate::lint::visit::history::Recipe)>> {
    let mut groups: Vec<Vec<(&'static str, &'a dyn crate::lint::visit::history::Recipe)>> =
        Vec::new();
    for &(id, check) in checks {
        if let Some(group) = groups
            .iter_mut()
            .find(|group| group[0].1.settings() == check.settings())
        {
            group.push((id, check));
        } else {
            groups.push(vec![(id, check)]);
        }
    }
    groups
}

pub(in crate::lint) fn failed(
    checks: &[(&'static str, &dyn crate::lint::visit::history::Recipe)],
    reason: &str,
    builder: &mut crate::lint::report::Builder,
) {
    let rules = checks
        .iter()
        .map(|(id, _)| *id)
        .collect::<Vec<_>>()
        .join(", ");
    builder.fail(vec![crate::lint::ExecutionError {
        operation: "history visitor dispatch".into(),
        source: None,
        message: format!("{rules}: {reason}"),
    }]);
}
