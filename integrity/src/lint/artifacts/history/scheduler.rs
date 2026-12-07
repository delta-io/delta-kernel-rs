//! Real range forks share the sole original cursor and borrow fresh providers per commit.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::lint::Location;
use crate::lint::actions::{Commit, CommitView};
use crate::lint::facts::CommitEvidence;
use crate::lint::report::{Builder, Trace};
use crate::lint::rules::RuleRun;
use crate::lint::visit::artifacts::claims::{CrcFrame, CrcRoot};
use crate::lint::visit::artifacts::{ArtifactVersion, CheckpointFrame, CheckpointRoot};
use crate::lint::visit::history::Recipe;
use crate::lint::visit::typed::{Prepared, Provider, Root};

use super::super::{compaction::Compaction, replay::State};
use super::cohorts::{cohort_commit, contextual_commit, next_view, source_at};
use super::equivalence::{compare_successor, same_successor};

/// A shared prefix is retained only for an actual outgoing range, then consumed once.
pub(in crate::lint) struct Scheduler<'a> {
    checks: &'a [(&'static str, &'a dyn Recipe)],
    branches: Vec<Branch>,
    pending: BTreeMap<u64, Vec<(usize, Branch)>>,
    selected: u64,
    next_original: Option<u64>,
    missing_original: Option<u64>,
    deferred: Vec<Option<Arc<Trace>>>,
    joined: usize,
    peak: usize,
}

struct Branch {
    // None borrows the one authoritative original cursor; it is never replayed here.
    state: Option<State>,
    executions: Vec<Option<RuleExecution>>,
    original_decision: bool,
    cohort: Option<usize>,
}

struct RuleExecution {
    local: Box<dyn Any>,
    trace: Option<Arc<Trace>>,
    unproved: bool,
}

impl<'a> Scheduler<'a> {
    pub fn new(
        checks: &'a [(&'static str, &'a dyn Recipe)],
        selected: u64,
    ) -> Result<Self, String> {
        let Some((_, first)) = checks.first() else {
            return Err("history scheduler requires a finished checking recipe".into());
        };
        first.settings().validate(selected)?;
        if checks
            .iter()
            .any(|(_, check)| check.settings() != first.settings())
        {
            return Err(
                "shared history traversal requires identical bounds and source policies".into(),
            );
        }
        let root_only = !first.settings().sources.originals
            && !first.settings().sources.compactions
            && (first.settings().roots.checkpoint || first.settings().roots.crc);
        Ok(Self {
            checks,
            branches: if root_only {
                Vec::new()
            } else {
                vec![Branch {
                    state: (!first.settings().sources.originals
                        || *first.settings().traversal_range(selected).start() != 0)
                        .then(State::default),
                    executions: checks
                        .iter()
                        .map(|(_, check)| {
                            Some(RuleExecution {
                                local: check.initialize(),
                                trace: None,
                                unproved: false,
                            })
                        })
                        .collect(),
                    original_decision: false,
                    cohort: None,
                }]
            },
            pending: BTreeMap::new(),
            selected,
            next_original: first
                .settings()
                .sources
                .originals
                .then(|| *first.settings().bounds.resolve(selected).start()),
            missing_original: None,
            deferred: checks.iter().map(|_| None).collect(),
            joined: 0,
            peak: 1,
        })
    }

    pub fn metadata_history_requested(&self) -> bool {
        self.checks
            .iter()
            .any(|(_, check)| check.metadata_history_requested())
    }

    pub fn before_version(
        &mut self,
        version: u64,
        original: &State,
        compactions: &[Compaction],
        current: Option<&Commit>,
        evidence: &[CommitEvidence<'_>],
        builder: &Builder,
    ) -> Result<(), String> {
        self.prepare_metadata_histories();
        let settings = self.checks[0].1.settings();
        let bounds = settings.traversal_range(self.selected);
        if !settings.sources.compactions {
            return Ok(());
        }
        let origins: Vec<_> = compactions
            .iter()
            .filter(|range| {
                *range.range.start() == version
                    && bounds.contains(range.range.end())
                    && bounds.contains(range.range.start())
            })
            .map(|range| range.origin.clone())
            .collect();
        if !origins.is_empty() && (settings.sources.originals || origins.len() > 1) {
            if let Some(commit) = current {
                self.merge_before_commit(commit, original, evidence, builder);
            }
            self.prepare_fork(current, original, evidence, builder);
        }
        for trace in self.deferred.iter_mut().filter(|trace| trace.is_some()) {
            append_witnesses(trace, &origins);
        }
        if !settings.sources.originals {
            let outgoing: Vec<_> = compactions
                .iter()
                .enumerate()
                .filter(|(_, range)| {
                    *range.range.start() == version
                        && bounds.contains(range.range.start())
                        && bounds.contains(range.range.end())
                })
                .collect();
            if outgoing.is_empty() {
                return Ok(());
            }
            for branch in std::mem::take(&mut self.branches) {
                let mut branch = Some(branch);
                for (slot, (index, range)) in outgoing.iter().enumerate() {
                    let mut selected = if slot + 1 == outgoing.len() {
                        branch
                            .take()
                            .ok_or("history prefix has already been consumed")?
                    } else {
                        let branch = branch.as_ref().ok_or("history prefix is unavailable")?;
                        Branch {
                            state: branch.state.clone(),
                            executions: fork_executions(self.checks, &branch.executions)?,
                            original_decision: false,
                            cohort: None,
                        }
                    };
                    for execution in selected.executions.iter_mut().flatten() {
                        append_witnesses(&mut execution.trace, std::slice::from_ref(&range.origin));
                    }
                    self.pending
                        .entry(*range.range.end())
                        .or_default()
                        .push((*index, selected));
                }
            }
            self.update_peak();
            return Ok(());
        }
        for (index, range) in compactions.iter().enumerate().filter(|(_, range)| {
            *range.range.start() == version
                && bounds.contains(range.range.start())
                && bounds.contains(range.range.end())
        }) {
            for branch in &mut self.branches {
                let state = branch.state.as_ref().unwrap_or(original);
                let mut executions = fork_executions(self.checks, &branch.executions)?;
                for execution in executions.iter_mut().flatten() {
                    append_witnesses(&mut execution.trace, std::slice::from_ref(&range.origin));
                }
                self.pending.entry(*range.range.end()).or_default().push((
                    index,
                    Branch {
                        state: Some(state.clone()),
                        executions,
                        original_decision: false,
                        cohort: None,
                    },
                ));
                branch.original_decision = true;
            }
        }
        self.update_peak();
        Ok(())
    }

    pub fn before_original(
        &mut self,
        commit: &Commit,
        original: &State,
        evidence: &[CommitEvidence<'_>],
        builder: &mut Builder,
    ) {
        self.prepare_metadata_histories();
        let settings = self.checks[0].1.settings();
        if !settings.sources.originals
            || !settings
                .traversal_range(self.selected)
                .contains(&commit.version)
        {
            return;
        }
        for branch in &mut self.branches {
            if branch.original_decision {
                let origins: Vec<_> = commit
                    .actions
                    .iter()
                    .flat_map(|action| action.node.origins().to_vec())
                    .collect();
                for execution in branch.executions.iter_mut().flatten() {
                    append_witnesses(&mut execution.trace, &origins);
                }
                branch.original_decision = false;
            }
        }
        self.merge_before_commit(commit, original, evidence, builder);
        if let Some(input) =
            source_at(evidence, commit.version).filter(|input| input.sources.len() > 1)
        {
            self.prepare_fork(Some(commit), original, evidence, builder);
            if let Err(reason) = self.fork_sources(input, original) {
                self.fail(&reason, builder);
            }
            self.merge_before_commit(commit, original, evidence, builder);
        }
    }

    pub fn original(
        &mut self,
        commit: &Commit,
        original: &State,
        evidence: &[CommitEvidence<'_>],
        builder: &mut Builder,
    ) -> Result<(), String> {
        let settings = self.checks[0].1.settings();
        if !settings.sources.originals
            || !settings
                .traversal_range(self.selected)
                .contains(&commit.version)
        {
            return Ok(());
        }
        let asserting = settings
            .bounds
            .resolve(self.selected)
            .contains(&commit.version);
        if asserting {
            if let Some(expected) = self.next_original
                && expected < commit.version
            {
                self.missing_original.get_or_insert(expected);
            }
            self.next_original = commit.version.checked_add(1);
        }
        let origins: Vec<_> = source_at(evidence, commit.version)
            .into_iter()
            .flat_map(|input| &input.sources)
            .flat_map(|source| source.origins.iter().cloned())
            .collect();
        for trace in self.deferred.iter_mut().filter(|trace| trace.is_some()) {
            append_witnesses(trace, &origins);
        }
        for branch in &mut self.branches {
            let input = source_at(evidence, commit.version)
                .ok_or("actual original history source is unavailable")?;
            if branch.cohort.is_none() && input.sources.len() != 1 {
                return Err("original history source alternatives were not scoped".into());
            }
            let selected_source = input
                .sources
                .get(branch.cohort.unwrap_or(0))
                .ok_or("actual original source occurrence is unavailable")?;
            if asserting || input.sources.len() > 1 {
                for execution in branch.executions.iter_mut().flatten() {
                    append_witnesses(&mut execution.trace, &selected_source.origins);
                }
            }
            let mut closed = commit.closed;
            if let Some(state) = &mut branch.state {
                if let Some(occurrence) = branch.cohort.take() {
                    let source = source_at(evidence, commit.version)
                        .and_then(|input| input.sources.get(occurrence))
                        .ok_or("actual history source occurrence is unavailable")?;
                    let scoped = cohort_commit(commit, source, occurrence, state);
                    closed = scoped.closed;
                    state.advance_cohort(&scoped, source, occurrence)?;
                } else {
                    let contextual = contextual_commit(commit, state);
                    state.advance_original(&contextual, Some(selected_source));
                }
            }
            if !asserting {
                continue;
            }
            let state = branch.state.as_ref().unwrap_or(original);
            let view = CommitView {
                actions: &state.prepared_actions,
                protocol: &state.protocol,
                metadata: &state.metadata,
                closed,
                ..commit.view()
            };
            let cache = builder.canonical.clone();
            let root = builder.table_root.clone();
            let frame =
                Prepared::with_cache(&view, root.as_ref(), &cache).with_metadata_history(state);
            for (slot, (id, check)) in self.checks.iter().enumerate() {
                let Some(execution) = branch.executions[slot].as_mut() else {
                    continue;
                };
                builder.with_history_trace(execution.trace.clone(), |builder| {
                    let mut run = RuleRun {
                        builder,
                        id,
                        closed: true,
                    };
                    if let Some(mut running) =
                        check.start_commit(&frame, execution.local.as_mut())?
                    {
                        for action in view.actions {
                            running.action(&frame, action, &mut run);
                        }
                        running.finish(&frame, &mut run);
                    }
                    Ok::<_, String>(())
                })?;
            }
        }
        Ok(())
    }

    pub fn after_version(
        &mut self,
        version: u64,
        original: &State,
        compactions: &[Compaction],
    ) -> Result<(), String> {
        if let Some(pending) = self.pending.remove(&version) {
            for (index, mut branch) in pending {
                let range = compactions
                    .get(index)
                    .ok_or("history range reference is unavailable")?;
                let state = branch
                    .state
                    .as_mut()
                    .ok_or("range prefix has no candidate state")?;
                state.apply_compaction(range, Some(original));
                self.branches.push(branch);
            }
        }
        self.update_peak();
        Ok(())
    }

    pub fn start_checkpoint(&mut self, checkpoint: &super::super::Checkpoint, original: &State) {
        let settings = self.checks[0].1.settings();
        if settings.roots.checkpoint
            && settings.sources.checkpoints
            && settings
                .traversal_range(self.selected)
                .contains(&checkpoint.version)
        {
            let origins = std::iter::once(checkpoint.origin.clone())
                .chain(
                    checkpoint
                        .actions
                        .iter()
                        .flat_map(|a| a.node.origins().to_vec()),
                )
                .collect();
            self.start_root(State::from_checkpoint(checkpoint, Some(original)), origins);
        }
    }

    pub fn start_crc(&mut self, crc: &super::super::crc::Crc, original: &State) {
        let settings = self.checks[0].1.settings();
        if settings.roots.crc
            && settings.sources.crcs
            && settings
                .traversal_range(self.selected)
                .contains(&crc.origin.source.version)
        {
            self.start_root(
                State::from_crc(crc, Some(original)),
                vec![crc.origin.clone()],
            );
        }
    }

    pub fn observe_checkpoint(
        &mut self,
        frame: &CheckpointFrame<'_>,
        builder: &mut Builder,
    ) -> Result<(), String> {
        if !self.checks[0].1.settings().sources.checkpoints {
            return Ok(());
        }
        self.observe::<CheckpointRoot, _>(frame, builder, |check, frame, local, run| {
            check.observe_checkpoint(frame, local, run)
        })
    }

    pub fn observe_crc(
        &mut self,
        frame: &CrcFrame<'_>,
        builder: &mut Builder,
    ) -> Result<(), String> {
        if !self.checks[0].1.settings().sources.crcs {
            return Ok(());
        }
        self.observe::<CrcRoot, _>(frame, builder, |check, frame, local, run| {
            check.observe_crc(frame, local, run)
        })
    }

    pub fn fail(&self, reason: &str, builder: &mut Builder) {
        super::failed(self.checks, reason, builder);
    }

    pub fn finish(&self, builder: &mut Builder) {
        let end = *self.checks[0]
            .1
            .settings()
            .bounds
            .resolve(self.selected)
            .end();
        let missing = self
            .missing_original
            .or(self.next_original.filter(|next| *next <= end));
        for (slot, (id, _)) in self.checks.iter().enumerate() {
            builder.with_history_trace(self.deferred[slot].clone(), |builder| {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                if self.deferred[slot].is_some() {
                    run.closed = false;
                    run.block(
                        crate::lint::Subject::Commit,
                        &[],
                        "history execution composition requires unavailable \
                        state or provider equality proof",
                    );
                }
                if let Some(version) = missing {
                    run.closed = false;
                    run.block(
                        crate::lint::Subject::Commit,
                        &[],
                        format!(
                            "missing requested original history at version {version} \
                        within bounds ending {end}"
                        ),
                    );
                }
                if self
                    .branches
                    .iter()
                    .all(|branch| branch.executions[slot].is_none())
                    && self
                        .pending
                        .values()
                        .flatten()
                        .all(|(_, branch)| branch.executions[slot].is_none())
                    && self.deferred[slot].is_none()
                {
                    run.block(
                        crate::lint::Subject::Commit,
                        &[],
                        "no selected reconstruction root is available within the history bounds",
                    );
                }
                run.finish_commit();
            });
        }
    }

    #[cfg(test)]
    pub(super) fn candidate_states(&self) -> impl Iterator<Item = &State> {
        self.branches
            .iter()
            .filter_map(|branch| branch.state.as_ref())
    }

    #[cfg(test)]
    pub fn joins(&self) -> usize {
        self.joined
    }
    #[cfg(test)]
    pub fn peak(&self) -> usize {
        self.peak
    }

    fn merge_before_commit(
        &mut self,
        commit: &Commit,
        original: &State,
        evidence: &[CommitEvidence<'_>],
        builder: &Builder,
    ) {
        let cache = builder.canonical.clone();
        let root = builder.table_root.as_ref();
        let mut index = 0;
        while index < self.branches.len() {
            let mut removed = false;
            for prior in 0..index {
                let (prefix, suffix) = self.branches.split_at_mut(index);
                let left = &mut prefix[prior];
                let right = &mut suffix[0];
                if left.cohort != right.cohort {
                    continue;
                }
                let left_state = left.state.as_ref().unwrap_or(original);
                let right_state = right.state.as_ref().unwrap_or(original);
                if !same_successor(left_state, right_state, &cache, evidence) {
                    continue;
                }
                let scoped = |cohort: Option<usize>, state: &State| {
                    cohort.and_then(|occurrence| {
                        source_at(evidence, commit.version)
                            .and_then(|input| input.sources.get(occurrence))
                            .map(|source| cohort_commit(commit, source, occurrence, state))
                    })
                };
                let left_scoped = scoped(left.cohort, left_state);
                let right_scoped = scoped(right.cohort, right_state);
                if left.cohort.is_some() && (left_scoped.is_none() || right_scoped.is_none()) {
                    continue;
                }
                let left_view = left_scoped
                    .as_ref()
                    .map_or_else(|| next_view(commit, left_state), Commit::view);
                let right_view = right_scoped
                    .as_ref()
                    .map_or_else(|| next_view(commit, right_state), Commit::view);
                let left_frame = Prepared::with_cache(&left_view, root, &cache);
                let right_frame = Prepared::with_cache(&right_view, root, &cache);
                for (slot, (_, check)) in self.checks.iter().enumerate() {
                    if right.executions[slot].is_none() {
                        continue;
                    }
                    if left.executions[slot].is_none() {
                        if check.providers_equal(&left_frame, &right_frame) {
                            left.executions[slot] = right.executions[slot].take();
                        }
                        continue;
                    }
                    let (Some(a), Some(b)) = (
                        left.executions[slot].as_mut(),
                        right.executions[slot].as_mut(),
                    ) else {
                        continue;
                    };
                    if !check.providers_equal(&left_frame, &right_frame) {
                        a.unproved = true;
                        b.unproved = true;
                        continue;
                    }
                    a.unproved = false;
                    b.unproved = false;
                    if check.equivalent(a.local.as_ref(), b.local.as_ref()) {
                        join_traces(&mut a.trace, b.trace.as_ref());
                        right.executions[slot] = None;
                    }
                }
                if right.executions.iter().all(Option::is_none) {
                    self.branches.remove(index);
                    self.joined += 1;
                    removed = true;
                    break;
                }
            }
            if !removed {
                index += 1;
            }
        }
    }

    // Refresh prospective providers before either kind of actual branch fan-out.
    fn prepare_fork(
        &mut self,
        current: Option<&Commit>,
        original: &State,
        evidence: &[CommitEvidence<'_>],
        builder: &Builder,
    ) {
        if let Some(commit) = current {
            let cache = &builder.canonical;
            let root = builder.table_root.as_ref();
            for index in 0..self.branches.len() {
                let (prefix, suffix) = self.branches.split_at_mut(index);
                let right = &mut suffix[0];
                for left in prefix {
                    let left_state = left.state.as_ref().unwrap_or(original);
                    let right_state = right.state.as_ref().unwrap_or(original);
                    if left.cohort != right.cohort {
                        continue;
                    }
                    match compare_successor(left_state, right_state, cache, evidence) {
                        Some(true) => {}
                        Some(false) => continue,
                        None if same_successor(left_state, left_state, cache, evidence)
                            && same_successor(right_state, right_state, cache, evidence) =>
                        {
                            for (a, b) in left.executions.iter_mut().zip(&mut right.executions) {
                                if let (Some(a), Some(b)) = (a, b) {
                                    a.unproved = true;
                                    b.unproved = true;
                                }
                            }
                            continue;
                        }
                        None => continue,
                    }
                    let Some(input) = source_at(evidence, commit.version)
                        .filter(|input| !input.sources.is_empty())
                    else {
                        continue;
                    };
                    let mut ready: Vec<_> = left
                        .executions
                        .iter()
                        .zip(&right.executions)
                        .map(|(a, b)| {
                            a.as_ref()
                                .zip(b.as_ref())
                                .is_some_and(|(a, b)| a.unproved || b.unproved)
                        })
                        .collect();
                    for (occurrence, source) in input.sources.iter().enumerate() {
                        let left = cohort_commit(commit, source, occurrence, left_state);
                        let right = cohort_commit(commit, source, occurrence, right_state);
                        let left_view = left.view();
                        let right_view = right.view();
                        let left = Prepared::with_cache(&left_view, root, cache);
                        let right = Prepared::with_cache(&right_view, root, cache);
                        for (slot, (_, check)) in self.checks.iter().enumerate() {
                            if ready[slot] {
                                ready[slot] = check.providers_equal(&left, &right);
                            }
                        }
                    }
                    for (slot, ready) in ready.into_iter().enumerate() {
                        if ready
                            && let (Some(a), Some(b)) = (
                                left.executions[slot].as_mut(),
                                right.executions[slot].as_mut(),
                            )
                        {
                            a.unproved = false;
                            b.unproved = false;
                        }
                    }
                }
            }
        }
        self.defer_compositions();
        for branch in &mut self.branches {
            let state = branch.state.as_ref().unwrap_or(original);
            if current.is_none() || !same_successor(state, state, &builder.canonical, evidence) {
                for execution in branch.executions.iter_mut().flatten() {
                    execution.unproved = true;
                }
            }
        }
    }

    // A second fan-out cannot compose a refused equality proof into completed path coverage.
    fn defer_compositions(&mut self) {
        for branch in &mut self.branches {
            for (slot, execution) in branch.executions.iter_mut().enumerate() {
                if execution
                    .as_ref()
                    .is_some_and(|execution| execution.unproved)
                    && let Some(execution) = execution.take()
                {
                    join_traces(&mut self.deferred[slot], execution.trace.as_ref());
                }
            }
        }
        self.branches
            .retain(|branch| branch.executions.iter().any(Option::is_some));
    }

    fn fork_sources(&mut self, input: &CommitEvidence<'_>, original: &State) -> Result<(), String> {
        for branch in std::mem::take(&mut self.branches) {
            let mut retained = Some(branch);
            for (occurrence, source) in input.sources.iter().enumerate() {
                let mut branch = if occurrence + 1 == input.sources.len() {
                    retained
                        .take()
                        .ok_or("source prefix has already been consumed")?
                } else {
                    let parent = retained.as_ref().ok_or("source prefix is unavailable")?;
                    Branch {
                        state: Some(parent.state.as_ref().unwrap_or(original).clone()),
                        executions: fork_executions(self.checks, &parent.executions)?,
                        original_decision: false,
                        cohort: None,
                    }
                };
                if branch.state.is_none() {
                    branch.state = Some(original.clone());
                }
                branch.cohort = Some(occurrence);
                for execution in branch.executions.iter_mut().flatten() {
                    append_witnesses(&mut execution.trace, &source.origins);
                }
                self.branches.push(branch);
            }
        }
        self.update_peak();
        Ok(())
    }

    fn prepare_metadata_histories(&mut self) {
        if self.metadata_history_requested() {
            for branch in &mut self.branches {
                if let Some(state) = &mut branch.state {
                    state.request_metadata_history();
                }
            }
        }
    }

    fn start_root(&mut self, mut state: State, origins: Vec<Location>) {
        if self.metadata_history_requested() {
            state.request_metadata_history();
        }
        self.branches.push(Branch {
            state: Some(state),
            executions: self
                .checks
                .iter()
                .map(|(_, check)| {
                    Some(RuleExecution {
                        local: check.initialize(),
                        trace: Some(Arc::new(Trace {
                            parents: Vec::new(),
                            origins: origins.clone(),
                        })),
                        unproved: false,
                    })
                })
                .collect(),
            original_decision: false,
            cohort: None,
        });
        self.update_peak();
    }

    fn observe<K: Root, F>(
        &mut self,
        frame: &K::Frame<'_>,
        builder: &mut Builder,
        check: F,
    ) -> Result<(), String>
    where
        for<'f> ArtifactVersion: Provider<K, Value<'f> = u64>,
        F: Fn(&dyn Recipe, &K::Frame<'_>, &mut dyn Any, &mut RuleRun<'_>) -> Result<(), String>,
    {
        let version = <ArtifactVersion as Provider<K>>::get(frame)?;
        if !self.checks[0]
            .1
            .settings()
            .bounds
            .resolve(self.selected)
            .contains(&version)
        {
            return Ok(());
        }
        for trace in self.deferred.iter_mut().filter(|trace| trace.is_some()) {
            append_witnesses(trace, K::anchor(frame).origins());
        }
        for branch in &mut self.branches {
            for (slot, (id, recipe)) in self.checks.iter().enumerate() {
                let Some(execution) = branch.executions[slot].as_mut() else {
                    continue;
                };
                append_witnesses(&mut execution.trace, K::anchor(frame).origins());
                builder.with_history_trace(execution.trace.clone(), |builder| {
                    let mut run = RuleRun {
                        builder,
                        id,
                        closed: K::closed(frame),
                    };
                    check(*recipe, frame, execution.local.as_mut(), &mut run)
                })?;
            }
        }
        Ok(())
    }

    fn update_peak(&mut self) {
        self.peak = self
            .peak
            .max(self.branches.len() + self.pending.values().map(Vec::len).sum::<usize>());
    }
}

fn fork_executions(
    checks: &[(&str, &dyn Recipe)],
    executions: &[Option<RuleExecution>],
) -> Result<Vec<Option<RuleExecution>>, String> {
    checks
        .iter()
        .zip(executions)
        .map(|((_, check), execution)| {
            execution
                .as_ref()
                .map(|execution| {
                    Ok(RuleExecution {
                        local: check.fork(execution.local.as_ref())?,
                        trace: execution.trace.clone(),
                        unproved: execution.unproved,
                    })
                })
                .transpose()
        })
        .collect()
}

fn join_traces(trace: &mut Option<Arc<Trace>>, other: Option<&Arc<Trace>>) {
    if let Some(other) = other {
        *trace = Some(Arc::new(Trace {
            parents: trace
                .iter()
                .cloned()
                .chain(std::iter::once(other.clone()))
                .collect(),
            origins: Vec::new(),
        }));
    }
}

// Linear transitions extend their exclusive segment; shared prefixes stay immutable at forks.
fn append_witnesses(trace: &mut Option<Arc<Trace>>, origins: &[Location]) {
    if let Some(segment) = trace.as_mut().and_then(Arc::get_mut) {
        segment.origins.extend_from_slice(origins);
    } else {
        *trace = Some(Arc::new(Trace {
            parents: trace.iter().cloned().collect(),
            origins: origins.to_vec(),
        }));
    }
}
