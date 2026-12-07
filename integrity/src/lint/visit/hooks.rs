//! Related action hooks share explicit frame-local scratch and immutable providers.

use std::borrow::BorrowMut;
use std::marker::PhantomData;

use delta_kernel::actions::{Add, Remove};

use super::CommitVisitor;
use super::typed::{ActionRoot, CommitRoot, Diagnostics, Finished, Provider, Running, State};
use crate::lint::actions::Action;
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Subject};

/// A checking hook has been installed; provider and local declarations are closed.
pub(in crate::lint) struct Checking;

/// Initializes private scratch without imposing Clone, Send or Sync on the produced value.
pub(in crate::lint) trait Initialize: Sync {
    type Local;
    fn initialize(&self) -> Self::Local;
}
impl Initialize for () {
    type Local = ();
    fn initialize(&self) {}
}
impl<I: Fn() -> L + Sync, L> Initialize for (I,) {
    type Local = L;
    fn initialize(&self) -> L {
        (self.0)()
    }
}

type Partial<P, L, K> = fn(&Action, &State<'_, P, K>, &mut L, &mut Diagnostics<'_, '_>);

/// A finished related rule; its initializer runs separately for every root frame.
pub(in crate::lint) struct CommitPass<P: Provider<K>, L, I, A, R, C, K: ActionRoot = CommitRoot> {
    pub(super) hooks: CommitVisitor<P, I, A, R, C, Checking, K>,
    pub(in crate::lint) partial: Option<Partial<P, L, K>>,
}

impl<K: ActionRoot, P: Provider<K>> CommitVisitor<P, (), (), (), (), (), K> {
    /// Declares the single rule-private accumulator before installing checking hooks.
    pub(in crate::lint) fn with_local_state<L, I: Fn() -> L + Sync>(
        self,
        init: I,
    ) -> CommitVisitor<P, (I,), (), (), (), (), K> {
        CommitVisitor {
            init: (init,),
            adds: (),
            removes: (),
            commits: (),
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

impl<K: ActionRoot, P: Provider<K>, I: Initialize, A, R, C, H> CommitVisitor<P, I, A, R, C, H, K> {
    /// Visits every constructible canonical add in original source order.
    pub(in crate::lint) fn on_add<F>(
        self,
        check: F,
    ) -> CommitVisitor<P, I, (A, F), R, C, Checking, K>
    where
        F: Fn(&Add, &State<'_, P, K>, &mut I::Local, &mut Diagnostics<'_, '_>) + Sync,
    {
        CommitVisitor {
            init: self.init,
            adds: (self.adds, check),
            removes: self.removes,
            commits: self.commits,
            marker: PhantomData,
            root: PhantomData,
        }
    }
    /// Visits every constructible canonical remove in original source order.
    pub(in crate::lint) fn on_remove<F>(
        self,
        check: F,
    ) -> CommitVisitor<P, I, A, (R, F), C, Checking, K>
    where
        F: Fn(&Remove, &State<'_, P, K>, &mut I::Local, &mut Diagnostics<'_, '_>) + Sync,
    {
        CommitVisitor {
            init: self.init,
            adds: self.adds,
            removes: (self.removes, check),
            commits: self.commits,
            marker: PhantomData,
            root: PhantomData,
        }
    }
    /// Runs after this original commit's action hooks, including empty commits.
    pub(in crate::lint) fn on_commit<F>(
        self,
        check: F,
    ) -> CommitVisitor<P, I, A, R, (C, F), Checking, K>
    where
        F: Fn(&State<'_, P, K>, &mut I::Local, &mut Diagnostics<'_, '_>) + Sync,
    {
        CommitVisitor {
            init: self.init,
            adds: self.adds,
            removes: self.removes,
            commits: (self.commits, check),
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

impl<K: ActionRoot, P: Provider<K>, I: Initialize, A, R, C>
    CommitVisitor<P, I, A, R, C, Checking, K>
{
    /// Finishes construction; execution still collects every independent failure.
    pub(in crate::lint) fn finish_commit(self) -> CommitPass<P, I::Local, I, A, R, C, K> {
        CommitPass {
            hooks: self,
            partial: None,
        }
    }
}

macro_rules! action_hooks {
    ($trait:ident, $action:ty) => {
        pub(in crate::lint) trait $trait<P: Provider<K>, L, K: ActionRoot>:
            Sync
        {
            const ENABLED: bool;
            fn call(
                &self,
                action: &$action,
                state: &State<'_, P, K>,
                local: &mut L,
                d: &mut Diagnostics<'_, '_>,
            );
        }
        impl<K: ActionRoot, P: Provider<K>, L> $trait<P, L, K> for () {
            const ENABLED: bool = false;
            fn call(
                &self,
                _: &$action,
                _: &State<'_, P, K>,
                _: &mut L,
                _: &mut Diagnostics<'_, '_>,
            ) {
            }
        }
        impl<K: ActionRoot, P: Provider<K>, L, A: $trait<P, L, K>, F> $trait<P, L, K> for (A, F)
        where
            F: Fn(&$action, &State<'_, P, K>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
        {
            const ENABLED: bool = true;
            fn call(
                &self,
                action: &$action,
                state: &State<'_, P, K>,
                local: &mut L,
                d: &mut Diagnostics<'_, '_>,
            ) {
                self.0.call(action, state, local, d);
                (self.1)(action, state, local, d);
            }
        }
    };
}
action_hooks!(AddHooks, Add);
action_hooks!(RemoveHooks, Remove);

pub(in crate::lint) trait CommitHooks<P: Provider<K>, L, K: ActionRoot>:
    Sync
{
    const ENABLED: bool;
    fn call(&self, state: &State<'_, P, K>, local: &mut L, d: &mut Diagnostics<'_, '_>);
}
impl<K: ActionRoot, P: Provider<K>, L> CommitHooks<P, L, K> for () {
    const ENABLED: bool = false;
    fn call(&self, _: &State<'_, P, K>, _: &mut L, _: &mut Diagnostics<'_, '_>) {}
}
impl<K: ActionRoot, P: Provider<K>, L, C: CommitHooks<P, L, K>, F> CommitHooks<P, L, K> for (C, F)
where
    F: Fn(&State<'_, P, K>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
{
    const ENABLED: bool = true;
    fn call(&self, state: &State<'_, P, K>, local: &mut L, d: &mut Diagnostics<'_, '_>) {
        self.0.call(state, local, d);
        (self.1)(state, local, d);
    }
}

impl<K: ActionRoot, P: Provider<K>, L, I, A, R, C> Finished<K> for CommitPass<P, L, I, A, R, C, K>
where
    I: Initialize<Local = L>,
    A: AddHooks<P, L, K>,
    R: RemoveHooks<P, L, K>,
    C: CommitHooks<P, L, K>,
{
    fn start<'a>(&'a self, prepared: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a> {
        Box::new(Execution {
            pass: self,
            local: self.hooks.init.initialize(),
            marker: PhantomData,
            matched: false,
            state: P::get(prepared).map(|value| State {
                value,
                closed: K::closed(prepared),
                marker: PhantomData,
            }),
        })
    }
}

impl<K: ActionRoot, P: Provider<K>, L, I, A, R, C> CommitPass<P, L, I, A, R, C, K>
where
    A: AddHooks<P, L, K>,
    R: RemoveHooks<P, L, K>,
    C: CommitHooks<P, L, K>,
{
    /// Runs the same hooks with branch-owned local state and freshly resolved frame providers.
    pub(in crate::lint) fn start_with_local<'a>(
        &'a self,
        frame: &'a K::Frame<'_>,
        local: &'a mut L,
    ) -> Box<dyn Running<K> + 'a> {
        Box::new(Execution {
            pass: self,
            local,
            marker: PhantomData,
            state: P::get(frame).map(|value| State {
                value,
                closed: K::closed(frame),
                marker: PhantomData,
            }),
            matched: false,
        })
    }
}

struct Execution<'a, P: Provider<K>, L, I, A, R, C, K: ActionRoot, S> {
    pass: &'a CommitPass<P, L, I, A, R, C, K>,
    local: S,
    marker: PhantomData<fn() -> L>,
    state: Result<State<'a, P, K>, String>,
    matched: bool,
}

impl<K: ActionRoot, P: Provider<K>, L, I, A, R, C, S: BorrowMut<L>> Running<K>
    for Execution<'_, P, L, I, A, R, C, K, S>
where
    A: AddHooks<P, L, K>,
    R: RemoveHooks<P, L, K>,
    C: CommitHooks<P, L, K>,
{
    fn action(&mut self, prepared: &K::Frame<'_>, action: &Action, run: &mut RuleRun<'_>) {
        let selected =
            (action.name == "add" && A::ENABLED) || (action.name == "remove" && R::ENABLED);
        if !selected {
            return;
        }
        self.matched = true;
        let Ok(state) = &mut self.state else {
            return;
        };
        let mut d = Diagnostics {
            node: &action.node,
            protocol: K::protocol(prepared),
            related: K::related(prepared),
            run,
        };
        let failure = if action.name == "add" {
            match K::add(prepared, &action.node.subject) {
                Some(Ok(add)) => {
                    self.pass
                        .hooks
                        .adds
                        .call(add, state, self.local.borrow_mut(), &mut d);
                    None
                }
                Some(Err(reason)) => Some(reason.as_str()),
                None => Some("canonical original add is unavailable"),
            }
        } else {
            match K::remove(prepared, &action.node.subject) {
                Some(Ok(remove)) => {
                    self.pass
                        .hooks
                        .removes
                        .call(remove, state, self.local.borrow_mut(), &mut d);
                    None
                }
                Some(Err(reason)) => Some(reason.as_str()),
                None => Some("canonical original remove is unavailable"),
            }
        };
        if let Some(reason) = failure {
            if let Some(partial) = self.pass.partial {
                partial(action, state, self.local.borrow_mut(), &mut d);
            } else {
                state.closed = false;
                action.node.block(d.run, reason);
            }
        }
    }
    fn finish(&mut self, prepared: &K::Frame<'_>, run: &mut RuleRun<'_>) {
        match &self.state {
            Ok(state) => {
                self.pass.hooks.commits.call(
                    state,
                    self.local.borrow_mut(),
                    &mut Diagnostics {
                        node: P::anchor(prepared),
                        protocol: K::protocol(prepared),
                        related: K::related(prepared),
                        run,
                    },
                );
                if self.pass.partial.is_none() && !state.closed && (A::ENABLED || R::ENABLED) {
                    run.block(
                        Subject::Commit,
                        &[],
                        "canonical action enumeration is incomplete",
                    );
                } else if K::closed(prepared) && !self.matched && !C::ENABLED {
                    run.finish_subject(Subject::Commit, Disposition::Inapplicable);
                }
            }
            Err(reason) => P::block(prepared, P::anchor(prepared), run, reason.clone()),
        }
    }
}
