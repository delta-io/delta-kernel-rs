//! Branch locals use the existing frame hook runner; providers never outlive their frame.

use std::any::Any;
use std::marker::PhantomData;

use delta_kernel::actions::{Add, Remove};

use super::observations::Observations;
use super::{Bounds, Graph, HistoryPass, HistoryRoot, HistoryVisitor, Sources};
use crate::lint::artifacts::history::Roots;
use crate::lint::rules::RuleRun;
use crate::lint::visit::CommitVisitor;
use crate::lint::visit::artifacts::claims::{CrcFrame, CrcRoot};
use crate::lint::visit::artifacts::{CheckpointFrame, CheckpointRoot};
use crate::lint::visit::hooks::{
    AddHooks, Checking, CommitHooks, CommitPass, Initialize, RemoveHooks,
};
use crate::lint::visit::typed::{
    CommitRoot, Diagnostics, Finished, Prepared, Provider, Root, Running, State,
};

/// Fixed recipe input and reconstruction policies, separate from observation hooks.
#[derive(Clone, PartialEq, Eq)]
pub(in crate::lint) struct Settings {
    pub bounds: Bounds,
    pub bootstrap_from: Option<u64>,
    pub sources: Sources,
    pub roots: Roots,
}

impl Settings {
    pub(in crate::lint) fn validate(&self, selected: u64) -> Result<(), String> {
        let bounds = self.bounds.resolve(selected);
        if bounds.is_empty() {
            return Err("rule definition has reversed history bounds".into());
        }
        if self
            .bootstrap_from
            .is_some_and(|first| first > *bounds.start())
        {
            return Err("rule definition bootstrap starts after its assertion bounds".into());
        }
        Ok(())
    }

    pub(in crate::lint) fn traversal_range(&self, selected: u64) -> std::ops::RangeInclusive<u64> {
        let bounds = self.bounds.resolve(selected);
        self.bootstrap_from.unwrap_or(*bounds.start())..=*bounds.end()
    }
}

/// Only finished history recipes can create, fork or compare explicit rule-owned locals.
pub(in crate::lint) trait Recipe: Finished<HistoryRoot> {
    fn metadata_history_requested(&self) -> bool {
        false
    }
    fn settings(&self) -> &Settings;
    fn providers_equal(&self, _: &Prepared<'_>, _: &Prepared<'_>) -> bool {
        false
    }
    fn incremental(&self) -> bool {
        false
    }
    fn initialize(&self) -> Box<dyn Any> {
        Box::new(())
    }
    fn fork(&self, _: &dyn Any) -> Result<Box<dyn Any>, String> {
        Ok(Box::new(()))
    }
    fn equivalent(&self, _: &dyn Any, _: &dyn Any) -> bool {
        true
    }
    fn start_commit<'a>(
        &'a self,
        _: &'a Prepared<'_>,
        _: &'a mut dyn Any,
    ) -> Result<Option<Box<dyn Running + 'a>>, String> {
        Ok(None)
    }
    fn observe_checkpoint(
        &self,
        _: &CheckpointFrame<'_>,
        _: &mut dyn Any,
        _: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
    fn observe_crc(
        &self,
        _: &CrcFrame<'_>,
        _: &mut dyn Any,
        _: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
}

impl<P: Provider<HistoryRoot>, C: Finished<HistoryRoot>> Recipe for HistoryPass<P, C> {
    fn metadata_history_requested(&self) -> bool {
        <P as Provider<HistoryRoot>>::METADATA_HISTORY
    }
    fn settings(&self) -> &Settings {
        &self.settings
    }
}

impl Finished<HistoryRoot> for fn() -> &'static dyn Recipe {
    fn aggregate_query(&self) -> Option<&super::super::aggregate::Query<HistoryRoot>> {
        self().aggregate_query()
    }
    fn start_aggregated<'a>(
        &'a self,
        frame: &'a Graph<'_>,
        output: &'a super::super::aggregate::Output,
    ) -> Box<dyn Running<HistoryRoot> + 'a> {
        self().start_aggregated(frame, output)
    }
    fn start<'a>(&'a self, frame: &'a Graph<'_>) -> Box<dyn Running<HistoryRoot> + 'a> {
        self().start(frame)
    }
    fn check(&self, frame: &Graph<'_>, run: &mut RuleRun<'_>) {
        self().check(frame, run);
    }
}
impl Recipe for fn() -> &'static dyn Recipe {
    fn metadata_history_requested(&self) -> bool {
        self().metadata_history_requested()
    }
    fn settings(&self) -> &Settings {
        self().settings()
    }
    fn providers_equal(&self, left: &Prepared<'_>, right: &Prepared<'_>) -> bool {
        self().providers_equal(left, right)
    }
    fn incremental(&self) -> bool {
        self().incremental()
    }
    fn initialize(&self) -> Box<dyn Any> {
        self().initialize()
    }
    fn fork(&self, local: &dyn Any) -> Result<Box<dyn Any>, String> {
        self().fork(local)
    }
    fn equivalent(&self, left: &dyn Any, right: &dyn Any) -> bool {
        self().equivalent(left, right)
    }
    fn start_commit<'a>(
        &'a self,
        frame: &'a Prepared<'_>,
        local: &'a mut dyn Any,
    ) -> Result<Option<Box<dyn Running + 'a>>, String> {
        self().start_commit(frame, local)
    }
    fn observe_checkpoint(
        &self,
        frame: &CheckpointFrame<'_>,
        local: &mut dyn Any,
        run: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        self().observe_checkpoint(frame, local, run)
    }
    fn observe_crc(
        &self,
        frame: &CrcFrame<'_>,
        local: &mut dyn Any,
        run: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        self().observe_crc(frame, local, run)
    }
}

/// An unfinished history rule owns declarations, never a retained provider execution.
#[must_use = "install checking hooks and finish_history before registration"]
pub(in crate::lint) struct BranchVisitor<P, L, I, A, R, C, H, E = fn(&L, &L) -> bool, O = ()> {
    pub(super) hooks: CommitVisitor<P, (I,), A, R, C, H>,
    pub(super) settings: Settings,
    pub(super) equal: E,
    pub(super) observations: O,
    pub(super) marker: PhantomData<fn() -> L>,
}

impl<P: Provider> HistoryVisitor<P> {
    /// Installs mutation-isolated history scratch, with exact equality for execution joins.
    ///
    /// Clones must isolate subsequent mutations. A shallow-cloned shared mutable handle does not
    /// satisfy this contract; immutable shared storage is permitted.
    pub fn with_local_state<L: Clone + Eq + 'static, I: Fn() -> L + Sync>(
        self,
        init: I,
    ) -> BranchVisitor<P, L, I, (), (), (), ()> {
        self.with_local_state_by(init, L::eq)
    }

    /// Uses an explicit exact equivalence for canonical local values without an Eq implementation.
    pub fn with_local_state_by<L: Clone + 'static, I, E>(
        self,
        init: I,
        equal: E,
    ) -> BranchVisitor<P, L, I, (), (), (), (), E>
    where
        I: Fn() -> L + Sync,
        E: Fn(&L, &L) -> bool + Sync,
    {
        BranchVisitor {
            hooks: CommitVisitor {
                init: (init,),
                adds: (),
                removes: (),
                commits: (),
                marker: PhantomData,
                root: PhantomData,
            },
            settings: self.settings,
            equal,
            observations: (),
            marker: PhantomData,
        }
    }
}

impl<P: Provider, L, I, A, R, C, H, E, O> BranchVisitor<P, L, I, A, R, C, H, E, O>
where
    I: Fn() -> L + Sync,
{
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "History Add hooks are exercised by branch authoring tests"
        )
    )]
    pub fn on_add<F>(self, check: F) -> BranchVisitor<P, L, I, (A, F), R, C, Checking, E, O>
    where
        F: Fn(&Add, &State<'_, P>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        BranchVisitor {
            hooks: self.hooks.on_add(check),
            settings: self.settings,
            equal: self.equal,
            observations: self.observations,
            marker: PhantomData,
        }
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "History Remove hooks are exercised by branch authoring tests"
        )
    )]
    pub fn on_remove<F>(self, check: F) -> BranchVisitor<P, L, I, A, (R, F), C, Checking, E, O>
    where
        F: Fn(&Remove, &State<'_, P>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        BranchVisitor {
            hooks: self.hooks.on_remove(check),
            settings: self.settings,
            equal: self.equal,
            observations: self.observations,
            marker: PhantomData,
        }
    }
    pub fn on_commit<F>(self, check: F) -> BranchVisitor<P, L, I, A, R, (C, F), Checking, E, O>
    where
        F: Fn(&State<'_, P>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        BranchVisitor {
            hooks: self.hooks.on_commit(check),
            settings: self.settings,
            equal: self.equal,
            observations: self.observations,
            marker: PhantomData,
        }
    }
    /// Supplies read-only reconstruction history before the asserted original interval.
    /// No action, end or observation hook runs outside the declared assertion bounds.
    pub fn bootstrap_from(mut self, first: u64) -> Self {
        self.settings.bootstrap_from = Some(first);
        self
    }
    pub fn starting_from_checkpoint(mut self) -> Self {
        self.settings.roots.checkpoint = true;
        self
    }
    pub fn starting_from_crc(mut self) -> Self {
        self.settings.roots.crc = true;
        self
    }
}

/// A finished branch recipe stores callbacks and an initializer, not another table state.
pub(in crate::lint) struct BranchPass<P: Provider, L, I, A, R, C, E, O = ()> {
    pass: CommitPass<P, L, (I,), A, R, C>,
    settings: Settings,
    equal: E,
    observations: O,
}

impl<P: Provider, L: Clone + 'static, I, A, R, C, E, O>
    BranchVisitor<P, L, I, A, R, C, Checking, E, O>
where
    I: Fn() -> L + Sync,
    A: AddHooks<P, L, CommitRoot>,
    R: RemoveHooks<P, L, CommitRoot>,
    C: CommitHooks<P, L, CommitRoot>,
    E: Fn(&L, &L) -> bool + Sync,
    O: Observations<L>,
{
    pub fn finish_history(self) -> BranchPass<P, L, I, A, R, C, E, O> {
        BranchPass {
            pass: self.hooks.finish_commit(),
            settings: self.settings,
            equal: self.equal,
            observations: self.observations,
        }
    }
}

impl<P: Provider, L: Clone + 'static, I, A, R, C, E, O> Finished<HistoryRoot>
    for BranchPass<P, L, I, A, R, C, E, O>
where
    I: Fn() -> L + Sync,
    A: AddHooks<P, L, CommitRoot>,
    R: RemoveHooks<P, L, CommitRoot>,
    C: CommitHooks<P, L, CommitRoot>,
    E: Fn(&L, &L) -> bool + Sync,
    O: Observations<L>,
{
    fn start<'a>(&'a self, _: &'a Graph<'_>) -> Box<dyn Running<HistoryRoot> + 'a> {
        Box::new(super::super::typed::FunctionRun(
            |_: &Graph<'_>, _: &mut RuleRun<'_>| {},
        ))
    }
}

impl<P: Provider, L: Clone + 'static, I, A, R, C, E, O> Recipe
    for BranchPass<P, L, I, A, R, C, E, O>
where
    I: Fn() -> L + Sync,
    A: AddHooks<P, L, CommitRoot>,
    R: RemoveHooks<P, L, CommitRoot>,
    C: CommitHooks<P, L, CommitRoot>,
    E: Fn(&L, &L) -> bool + Sync,
    O: Observations<L>,
{
    fn metadata_history_requested(&self) -> bool {
        P::METADATA_HISTORY
    }
    fn settings(&self) -> &Settings {
        &self.settings
    }
    fn providers_equal(&self, left: &Prepared<'_>, right: &Prepared<'_>) -> bool {
        P::history_equivalent(left, right)
    }
    fn incremental(&self) -> bool {
        true
    }
    fn initialize(&self) -> Box<dyn Any> {
        Box::new(self.pass.hooks.init.initialize())
    }
    fn fork(&self, local: &dyn Any) -> Result<Box<dyn Any>, String> {
        local
            .downcast_ref::<L>()
            .map(|local| Box::new(local.clone()) as Box<dyn Any>)
            .ok_or_else(|| "history local type does not match its finished recipe".into())
    }
    fn equivalent(&self, left: &dyn Any, right: &dyn Any) -> bool {
        left.downcast_ref::<L>()
            .zip(right.downcast_ref::<L>())
            .is_some_and(|(left, right)| (self.equal)(left, right))
    }
    fn start_commit<'a>(
        &'a self,
        frame: &'a Prepared<'_>,
        local: &'a mut dyn Any,
    ) -> Result<Option<Box<dyn Running + 'a>>, String> {
        let local = local
            .downcast_mut::<L>()
            .ok_or_else(|| "history local type does not match its finished recipe".to_owned())?;
        Ok(Some(self.pass.start_with_local(frame, local)))
    }
    fn observe_checkpoint(
        &self,
        frame: &CheckpointFrame<'_>,
        local: &mut dyn Any,
        run: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        let local = local
            .downcast_mut::<L>()
            .ok_or("history local type does not match its finished recipe")?;
        if O::CHECKPOINT && CheckpointRoot::begin(frame, run) {
            self.observations.checkpoint(frame, local, run);
            CheckpointRoot::finish(frame, run);
        }
        Ok(())
    }
    fn observe_crc(
        &self,
        frame: &CrcFrame<'_>,
        local: &mut dyn Any,
        run: &mut RuleRun<'_>,
    ) -> Result<(), String> {
        let local = local
            .downcast_mut::<L>()
            .ok_or("history local type does not match its finished recipe")?;
        if O::CRC && CrcRoot::begin(frame, run) {
            self.observations.crc(frame, local, run);
            CrcRoot::finish(frame, run);
        }
        Ok(())
    }
}
