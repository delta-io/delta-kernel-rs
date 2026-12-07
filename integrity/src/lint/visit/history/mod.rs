//! History recipes declare their bounds and sources independently of reconstruction roots.

mod aggregates;
mod branches;
mod observations;
pub(in crate::lint) use branches::Recipe;
use branches::Settings;

use std::marker::PhantomData;

use super::typed::{Diagnostics, EndAssertion, Finished, Provider, Root, Running, State};
use crate::lint::actions::Action;
use crate::lint::artifacts::history::Graph;
pub(in crate::lint) use crate::lint::artifacts::history::{Bounds, Sources};
use crate::lint::metadata::Node;
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Subject};

/// A history scope is distinct from a single original-commit invocation.
pub(in crate::lint) struct HistoryRoot;

impl Root for HistoryRoot {
    type Frame<'a> = Graph<'a>;
    fn actions<'a>(_: &'a Graph<'_>) -> &'a [Action] {
        &[]
    }
    fn anchor<'a>(frame: &'a Graph<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(frame: &Graph<'_>) -> bool {
        frame.environment.enumeration_closed
    }
}

/// Requests the independently observed original commit population.
pub(in crate::lint) struct OriginalHistory;

impl Provider<HistoryRoot> for OriginalHistory {
    type Value<'a> = &'a Graph<'a>;
    fn get<'a>(frame: &'a Graph<'_>) -> Result<Self::Value<'a>, String> {
        Ok(frame)
    }
}

/// Builds one bounded requirement over the selected original history.
#[must_use = "install a checking hook and finish_history before registration"]
pub(in crate::lint) struct HistoryVisitor<P = (), C = ()> {
    marker: PhantomData<fn() -> P>,
    check: C,
    settings: Settings,
}

/// Starts an original-history recipe; reconstruction observations do not change its provenance.
pub(in crate::lint) fn visit_log_history(bounds: Bounds, sources: Sources) -> HistoryVisitor {
    HistoryVisitor {
        marker: PhantomData,
        check: (),
        settings: Settings {
            bounds,
            bootstrap_from: None,
            sources,
            roots: Default::default(),
        },
    }
}

impl HistoryVisitor {
    pub fn with_state<P>(self, _: P) -> HistoryVisitor<P> {
        HistoryVisitor {
            marker: PhantomData,
            check: (),
            settings: self.settings,
        }
    }
}

impl<P: Provider<HistoryRoot>> HistoryVisitor<P> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Whole-graph callback recipes are exercised by compiler authoring tests"
        )
    )]
    pub fn on_history<F>(self, check: F) -> HistoryVisitor<P, (F,)>
    where
        F: Fn(&State<'_, P, HistoryRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        HistoryVisitor {
            marker: PhantomData,
            check: (check,),
            settings: self.settings,
        }
    }
}

impl<P: Provider<HistoryRoot>, F> HistoryVisitor<P, (F,)>
where
    F: Fn(&State<'_, P, HistoryRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Whole-graph callback finalization is exercised by compiler authoring tests"
        )
    )]
    pub fn finish_history(self) -> HistoryPass<P, EndAssertion<P, F, HistoryRoot>> {
        HistoryPass {
            check: EndAssertion::new(self.check.0),
            settings: self.settings,
            marker: PhantomData,
        }
    }
}

/// A completed history check cannot acquire more providers or hooks.
pub(in crate::lint) struct HistoryPass<P, C> {
    pub(in crate::lint) check: C,
    settings: Settings,
    marker: PhantomData<fn() -> P>,
}

impl<P: Provider<HistoryRoot>, C: Finished<HistoryRoot>> Finished<HistoryRoot>
    for HistoryPass<P, C>
{
    fn aggregate_query(&self) -> Option<&super::aggregate::Query<HistoryRoot>> {
        self.check.aggregate_query()
    }

    fn start<'a>(&'a self, frame: &'a Graph<'_>) -> Box<dyn Running<HistoryRoot> + 'a> {
        self.check.start(frame)
    }

    fn start_aggregated<'a>(
        &'a self,
        frame: &'a Graph<'_>,
        output: &'a super::aggregate::Output,
    ) -> Box<dyn Running<HistoryRoot> + 'a> {
        self.check.start_aggregated(frame, output)
    }

    fn check(&self, frame: &Graph<'_>, run: &mut RuleRun<'_>) {
        let scoped = frame.within(&self.settings.bounds, self.settings.sources);
        self.check.check(&scoped, run);
    }
}

impl State<'_, OriginalHistory, HistoryRoot> {
    /// Borrows the real source witnesses for one decoded version without supplying another count.
    pub(in crate::lint) fn original_origins(&self, version: u64) -> Vec<crate::lint::Location> {
        self.value
            .commits
            .iter()
            .find(|commit| commit.version == version)
            .into_iter()
            .flat_map(|commit| &commit.sources)
            .flat_map(|source| source.origins.iter().cloned())
            .collect()
    }

    pub fn require_originals(&self, d: &mut Diagnostics<'_, '_>) {
        if !self.value.sources.originals {
            d.gap_here("this history recipe did not select original commits");
            return;
        }
        if self.value.bounds.is_empty() {
            d.gap_here("rule definition has reversed history bounds");
            return;
        }
        let mut expected = Some(*self.value.bounds.start());
        for commit in self.value.commits {
            let origins: Vec<_> = commit
                .sources
                .iter()
                .flat_map(|source| source.origins.clone())
                .collect();
            if expected != Some(commit.version) {
                d.run.block(
                    Subject::Commit,
                    &origins,
                    format!(
                        "missing original history before version {} (next expected {expected:?})",
                        commit.version
                    ),
                );
            }
            if commit.sources.len() != 1 {
                d.run.block(
                    Subject::Commit,
                    &origins,
                    format!("multiple original sources for version {}", commit.version),
                );
            }
            expected = commit.version.checked_add(1);
        }
        if self
            .value
            .commits
            .last()
            .is_none_or(|commit| commit.version != *self.value.bounds.end())
        {
            d.run.block(
                Subject::Commit,
                &self.value.environment.origins,
                "selected history endpoint unavailable",
            );
        }
        d.run
            .finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

#[cfg(test)]
mod tests;
