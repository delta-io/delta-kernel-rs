//! Finished typed range observations never manufacture original commit visits.

use std::marker::PhantomData;
use std::sync::LazyLock;

use super::CommitVisitor;
use super::typed::{ActionAssertion, Diagnostics, Finished, Provider, Root, Running, State};
use crate::lint::actions::Action;
use crate::lint::artifacts::compaction::{self, Compaction, Effects};
use crate::lint::metadata::Node;
use crate::lint::rules::RuleRun;

/// Observes one actual inclusive compacted-log range.
pub(in crate::lint) struct CompactionRoot;

/// Borrows original artifact occurrences and one independently resolved range query.
pub(in crate::lint) struct Frame<'a> {
    compaction: &'a Compaction,
    effects: &'a Effects,
    anchor: Node,
}
impl<'a> Frame<'a> {
    pub fn new(compaction: &'a Compaction, effects: &'a Effects) -> Self {
        Self {
            compaction,
            effects,
            anchor: compaction::anchor(compaction),
        }
    }
}
impl Root for CompactionRoot {
    type Frame<'a> = Frame<'a>;
    fn actions<'a>(frame: &'a Frame<'_>) -> &'a [Action] {
        &frame.compaction.actions
    }
    fn anchor<'a>(frame: &'a Frame<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(frame: &Frame<'_>) -> bool {
        frame.compaction.complete && frame.effects.enumeration_closed()
    }
}

/// Starts a root-specific recipe without any commit-local providers or synthetic commits.
pub(in crate::lint) fn visit_compactions() -> CommitVisitor<(), (), (), (), (), (), CompactionRoot>
{
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Requests the one shared original-range effect analysis.
pub(in crate::lint) fn original_range() -> OriginalRange {
    OriginalRange
}
/// A read-only capability for the independently resolved events in this actual range.
pub(in crate::lint) struct OriginalRange;
impl Provider<CompactionRoot> for OriginalRange {
    type Value<'a> = &'a Effects;
    fn get<'a>(frame: &'a Frame<'_>) -> Result<Self::Value<'a>, String> {
        Ok(frame.effects)
    }
}
impl State<'_, OriginalRange, CompactionRoot> {
    /// Checks typed cached payloads with original schemas and provenance retained by preparation.
    fn compare(&self, compaction: &Compaction, diagnostics: &mut Diagnostics<'_, '_>) {
        compaction::compare(compaction, self.value, diagnostics.run);
    }
}
impl<P: Provider<CompactionRoot>> CommitVisitor<P, (), (), (), (), (), CompactionRoot> {
    /// Finishes one assertion over the actual replacement and its explicitly requested analysis.
    pub(in crate::lint) fn assert_range<F>(
        self,
        check: F,
    ) -> ActionAssertion<Compaction, P, F, CompactionRoot>
    where
        F: Fn(&Compaction, &State<'_, P, CompactionRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        ActionAssertion {
            check,
            marker: PhantomData,
            root: PhantomData,
        }
    }
}
impl<P: Provider<CompactionRoot>, F> Finished<CompactionRoot>
    for ActionAssertion<Compaction, P, F, CompactionRoot>
where
    F: Fn(&Compaction, &State<'_, P, CompactionRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn start<'a>(&'a self, _: &'a Frame<'_>) -> Box<dyn Running<CompactionRoot> + 'a> {
        Box::new(self)
    }
}
impl<P: Provider<CompactionRoot>, F> Running<CompactionRoot>
    for &ActionAssertion<Compaction, P, F, CompactionRoot>
where
    F: Fn(&Compaction, &State<'_, P, CompactionRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn finish(&mut self, frame: &Frame<'_>, run: &mut RuleRun<'_>) {
        match P::get(frame) {
            Ok(value) => (self.check)(
                frame.compaction,
                &State {
                    value,
                    closed: frame.compaction.complete,
                    marker: PhantomData,
                },
                &mut Diagnostics {
                    node: &frame.anchor,
                    protocol: &frame.anchor,
                    related: &[],
                    run,
                },
            ),
            Err(reason) => frame.anchor.block(run, reason),
        }
    }
}

/// The named range invariant is an ordinary finished recipe with an explicit shared dependency.
pub(in crate::lint) fn effects() -> &'static dyn Finished<CompactionRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CompactionRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_compactions()
                .with_state(original_range())
                .assert_range(check_effects),
        )
    });
    CHECK.as_ref()
}
fn check_effects(
    compaction: &Compaction,
    state: &State<'_, OriginalRange, CompactionRoot>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    state.compare(compaction, diagnostics);
}
