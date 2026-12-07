//! Finished Rust assertions borrow canonical actions and explicitly installed providers.
//!
//! An author declares dependencies before the terminal:
//!
//! ```text
//! fn check(add: &Add, state: &State<TableConfigurationProvider>, report: &mut Diagnostics) {
//!     let configuration = state.table_configuration();
//!     // Inspect canonical fields and configuration, then report each failed requirement.
//! }
//! visit_commits().with_state(table_configuration()).assert_add(check)
//! ```
//!
//! The author execution and compiler contract tests run these recipes against production
//! preparation. `State<()>` supports action-only checks; it has no configuration getter.
//! Construction failures block only dependent callbacks. Expressions retain their independent
//! field-level inputs. Commit hooks share these providers and canonical inputs.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use delta_kernel::actions::{Add, Remove};
use delta_kernel::table_configuration::TableConfiguration;

pub(in crate::lint) use super::canonical::Prepared;
use crate::lint::actions::Action;
use crate::lint::metadata::{Kind, Node, source};
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Location, Subject};

/// Requests the effective whole-commit table configuration, at the actual table URL and version.
pub(in crate::lint) fn table_configuration() -> TableConfigurationProvider {
    TableConfigurationProvider
}

/// A compile-time capability; canonical storage is shared by the driver.
pub(in crate::lint) struct TableConfigurationProvider;

/// Requests only this original commit's independently qualified summary claim.
pub(in crate::lint) fn commit_info() -> CommitInfoProvider {
    CommitInfoProvider
}

/// Current-only commitInfo capability; it carries no inherited operation context.
pub(in crate::lint) struct CommitInfoProvider;

/// A traversal scope borrows its existing evidence rather than manufacturing another root.
pub(in crate::lint) trait Root {
    type Frame<'a>;
    fn actions<'a>(frame: &'a Self::Frame<'_>) -> &'a [Action];
    fn anchor<'a>(frame: &'a Self::Frame<'_>) -> &'a Node;
    fn closed(frame: &Self::Frame<'_>) -> bool;
    /// Supplies additional original witnesses for diagnostics from a joined frame.
    fn related<'a>(_: &'a Self::Frame<'_>) -> &'a [Location] {
        &[]
    }
    fn begin(_: &Self::Frame<'_>, _: &mut RuleRun<'_>) -> bool {
        true
    }
    fn finish(_: &Self::Frame<'_>, _: &mut RuleRun<'_>) {}
}

/// Roots with canonical file actions reuse the same terminal and invocation machinery.
pub(in crate::lint) trait ActionRoot: Root {
    /// Borrows the inspection's one canonical decode for an original add occurrence.
    fn add<'a>(frame: &'a Self::Frame<'_>, subject: &Subject) -> Option<&'a Result<Add, String>>;
    /// Borrows the inspection's one canonical decode for an original remove occurrence.
    fn remove<'a>(
        frame: &'a Self::Frame<'_>,
        subject: &Subject,
    ) -> Option<&'a Result<Remove, String>>;
    /// Returns the governing protocol anchor, or the source anchor for roots without that provider.
    fn protocol<'a>(frame: &'a Self::Frame<'_>) -> &'a Node;
}

/// Original commits retain their existing default provider and execution contracts.
pub(in crate::lint) struct CommitRoot;
impl Root for CommitRoot {
    type Frame<'a> = Prepared<'a>;
    fn actions<'a>(frame: &'a Prepared<'_>) -> &'a [Action] {
        frame.commit.actions
    }
    fn anchor<'a>(frame: &'a Prepared<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(frame: &Prepared<'_>) -> bool {
        frame.commit.closed
    }
}

impl ActionRoot for CommitRoot {
    fn add<'a>(frame: &'a Prepared<'_>, subject: &Subject) -> Option<&'a Result<Add, String>> {
        frame.adds.get(subject)
    }
    fn remove<'a>(
        frame: &'a Prepared<'_>,
        subject: &Subject,
    ) -> Option<&'a Result<Remove, String>> {
        frame.removes.get(subject)
    }
    fn protocol<'a>(frame: &'a Prepared<'_>) -> &'a Node {
        frame.commit.protocol
    }
}

/// Infrastructure providers share borrowed outputs, including statically composed capabilities.
pub(in crate::lint) trait Provider<K: Root = CommitRoot> {
    /// Requests the shared original-metadata analysis for an installed capability.
    const METADATA_HISTORY: bool = false;
    type Value<'a>: Clone;
    fn get<'a>(prepared: &'a K::Frame<'_>) -> Result<Self::Value<'a>, String>;
    /// Unknown capabilities cannot establish history-execution equivalence.
    fn history_equivalent(_: &K::Frame<'_>, _: &K::Frame<'_>) -> bool {
        false
    }
    fn anchor<'a>(prepared: &'a K::Frame<'_>) -> &'a Node {
        K::anchor(prepared)
    }
    fn block(prepared: &K::Frame<'_>, node: &Node, run: &mut RuleRun<'_>, reason: String) {
        let _ = prepared;
        node.block(run, reason);
    }
}

impl Provider for TableConfigurationProvider {
    fn history_equivalent(left: &Prepared<'_>, right: &Prepared<'_>) -> bool {
        [
            left.commit.protocol,
            left.commit.metadata,
            right.commit.protocol,
            right.commit.metadata,
        ]
        .iter()
        .all(|node| crate::lint::artifacts::actions::complete_object(node))
            && left.commit.protocol.subject == right.commit.protocol.subject
            && left.commit.protocol.origins() == right.commit.protocol.origins()
            && left.commit.metadata.subject == right.commit.metadata.subject
            && left.commit.metadata.origins() == right.commit.metadata.origins()
            && left
                .configuration
                .as_ref()
                .ok()
                .zip(right.configuration.as_ref().ok())
                .is_some_and(|(left, right)| left == right)
    }
    type Value<'a> = &'a TableConfiguration;
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        prepared.configuration.as_ref().map_err(Clone::clone)
    }
}
impl Provider for CommitInfoProvider {
    fn history_equivalent(left: &Prepared<'_>, right: &Prepared<'_>) -> bool {
        left.claim.subject == right.claim.subject
            && left.claim.origins() == right.claim.origins()
            && left
                .info
                .as_ref()
                .ok()
                .zip(right.info.as_ref().ok())
                .is_some_and(|(left, right)| left == right)
    }
    fn anchor<'a>(prepared: &'a Prepared<'_>) -> &'a Node {
        &prepared.claim
    }
    type Value<'a> = Option<bool>;
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        prepared.info.clone()
    }
    fn block(prepared: &Prepared<'_>, _: &Node, run: &mut RuleRun<'_>, reason: String) {
        prepared.claim.block(run, reason);
    }
}
impl<K: Root> Provider<K> for () {
    fn history_equivalent(_: &K::Frame<'_>, _: &K::Frame<'_>) -> bool {
        true
    }
    type Value<'a> = ();
    fn get(_: &K::Frame<'_>) -> Result<(), String> {
        Ok(())
    }
}
impl<K: Root, P: Provider<K>, Q: Provider<K>> Provider<K> for (P, Q) {
    const METADATA_HISTORY: bool =
        <P as Provider<K>>::METADATA_HISTORY || <Q as Provider<K>>::METADATA_HISTORY;
    fn history_equivalent(left: &K::Frame<'_>, right: &K::Frame<'_>) -> bool {
        P::history_equivalent(left, right) && Q::history_equivalent(left, right)
    }
    type Value<'a> = (P::Value<'a>, Q::Value<'a>);
    fn get<'a>(prepared: &'a K::Frame<'_>) -> Result<Self::Value<'a>, String> {
        Ok((P::get(prepared)?, Q::get(prepared)?))
    }
    fn block(prepared: &K::Frame<'_>, node: &Node, run: &mut RuleRun<'_>, _: String) {
        if let Err(reason) = P::get(prepared) {
            P::block(prepared, node, run, reason);
        }
        if let Err(reason) = Q::get(prepared) {
            Q::block(prepared, node, run, reason);
        }
    }
}

/// Requested immutable capabilities and the original frame's enumeration boundary.
pub(in crate::lint) struct State<'a, P: Provider<K>, K: Root = CommitRoot> {
    pub(super) value: <P as Provider<K>>::Value<'a>,
    pub(super) closed: bool,
    pub(super) marker: PhantomData<fn() -> K>,
}
impl State<'_, TableConfigurationProvider> {
    /// Returns this commit's shared validated configuration.
    pub(in crate::lint) fn table_configuration(&self) -> &TableConfiguration {
        self.value
    }
}
impl State<'_, CommitInfoProvider> {
    /// Returns the qualified optional claim, independent of other commitInfo fields.
    pub(in crate::lint) fn commit_info_data_change(&self) -> Option<bool> {
        self.value
    }
}
impl<'a, K: Root, P: Provider<K>, Q: Provider<K>> State<'a, (P, Q), K> {
    /// Borrows the first declared provider without a runtime capability lookup.
    pub(in crate::lint) fn first(&self) -> State<'a, P, K> {
        State {
            value: self.value.0.clone(),
            closed: self.closed,
            marker: PhantomData,
        }
    }
    /// Borrows the second declared provider without a runtime capability lookup.
    pub(in crate::lint) fn second(&self) -> State<'a, Q, K> {
        State {
            value: self.value.1.clone(),
            closed: self.closed,
            marker: PhantomData,
        }
    }
}
impl<K: Root, P: Provider<K>> State<'_, P, K> {
    /// Whether this original commit's complete action population is established.
    pub(in crate::lint) fn enumeration_closed(&self) -> bool {
        self.closed
    }
}

impl<K: ActionRoot, P: Provider<K>> super::CommitVisitor<P, (), (), (), (), (), K> {
    /// Finishes a requirement invoked for each constructible canonical add.
    pub(in crate::lint) fn assert_add<F>(self, check: F) -> ActionAssertion<Add, P, F, K>
    where
        F: Fn(&Add, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
    {
        ActionAssertion {
            check,
            marker: PhantomData,
            root: PhantomData,
        }
    }
    /// Finishes a requirement invoked for each constructible canonical remove.
    pub(in crate::lint) fn assert_remove<F>(self, check: F) -> ActionAssertion<Remove, P, F, K>
    where
        F: Fn(&Remove, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
    {
        ActionAssertion {
            check,
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

/// A single finished assertion; it exposes neither provider installation nor assertion chaining.
pub(in crate::lint) struct ActionAssertion<A, P, F, K = CommitRoot> {
    pub(super) check: F,
    pub(super) marker: PhantomData<fn() -> (A, P)>,
    pub(super) root: PhantomData<fn() -> K>,
}

/// The registry accepts finished recipes; each execution owns its mutable scratch.
pub(in crate::lint) trait Finished<K: Root = CommitRoot>: Sync {
    /// Declares shared preparation without changing this requirement's dispatch position.
    fn aggregate_query(&self) -> Option<&super::aggregate::Query<K>> {
        None
    }
    /// Uses shared query results at this requirement's original execution position.
    fn start_aggregated<'a>(
        &'a self,
        frame: &'a K::Frame<'_>,
        _: &'a super::aggregate::Output,
    ) -> Box<dyn Running<K> + 'a> {
        self.start(frame)
    }
    fn start<'a>(&'a self, prepared: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a>;
    fn check(&self, prepared: &K::Frame<'_>, run: &mut RuleRun<'_>) {
        if !K::begin(prepared, run) {
            return;
        }
        let mut execution = self.start(prepared);
        for action in K::actions(prepared) {
            execution.action(prepared, action, run);
        }
        execution.finish(prepared, run);
        K::finish(prepared, run);
    }
}

/// One rule's execution, driven by its root's shared action fanout.
pub(in crate::lint) trait Running<K: Root = CommitRoot> {
    fn action(&mut self, _: &K::Frame<'_>, _: &Action, _: &mut RuleRun<'_>) {}
    fn finish(&mut self, prepared: &K::Frame<'_>, run: &mut RuleRun<'_>);
}

/// Executes a finished callback at the end of its established root frame.
pub(super) struct FunctionRun<F>(pub(super) F);
impl<K: Root, F> Running<K> for FunctionRun<F>
where
    F: FnMut(&K::Frame<'_>, &mut RuleRun<'_>),
{
    fn finish(&mut self, prepared: &K::Frame<'_>, run: &mut RuleRun<'_>) {
        (self.0)(prepared, run);
    }
}
impl Finished for fn(&Prepared<'_>, &mut RuleRun<'_>) {
    fn check(&self, prepared: &Prepared<'_>, run: &mut RuleRun<'_>) {
        self(prepared, run);
    }
    fn start<'a>(&'a self, _: &'a Prepared<'_>) -> Box<dyn Running + 'a> {
        Box::new(FunctionRun(
            move |prepared: &Prepared<'_>, run: &mut RuleRun<'_>| {
                self.check(prepared, run);
            },
        ))
    }
}
impl<K: Root + 'static> Finished<K> for fn() -> &'static dyn Finished<K> {
    fn aggregate_query(&self) -> Option<&super::aggregate::Query<K>> {
        (self)().aggregate_query()
    }
    fn start_aggregated<'a>(
        &'a self,
        frame: &'a K::Frame<'_>,
        output: &'a super::aggregate::Output,
    ) -> Box<dyn Running<K> + 'a> {
        (self)().start_aggregated(frame, output)
    }
    fn start<'a>(&'a self, prepared: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a> {
        (self)().start(prepared)
    }
}

/// One end-only assertion over declared providers, reusable without canonical action hooks.
pub(in crate::lint) struct EndAssertion<P, F, K> {
    check: F,
    marker: PhantomData<fn() -> (P, K)>,
}
impl<P, F, K> EndAssertion<P, F, K> {
    /// Finishes the root-specific end recipe without adding an action decoding dependency.
    pub(in crate::lint) fn new(check: F) -> Self {
        Self {
            check,
            marker: PhantomData,
        }
    }
}
impl<K: Root, P: Provider<K>, F> EndAssertion<P, F, K> {
    /// Borrows history scratch for this root only; providers end with the frame.
    pub(in crate::lint) fn start_with_local<'a, L>(
        &'a self,
        frame: &'a K::Frame<'_>,
        local: &'a mut L,
    ) -> Box<dyn Running<K> + 'a>
    where
        F: Fn(&State<'_, P, K>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        end_execution::<P, K, _>(frame, move |state, d| (self.check)(state, local, d))
    }
}

impl<K: Root, P: Provider<K>, F> Finished<K> for EndAssertion<P, F, K>
where
    F: Fn(&State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn start<'a>(&'a self, frame: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a> {
        end_execution::<P, K, _>(frame, move |state, d| (self.check)(state, d))
    }
}

/// Runs compatible rules through one source-order traversal and isolated end hooks.
pub(in crate::lint) fn dispatch(
    checks: &[(&'static str, &dyn Finished)],
    prepared: &Prepared<'_>,
    builder: &mut crate::lint::report::Builder,
) {
    dispatch_root::<CommitRoot>(checks, prepared, builder);
}

/// Runs finished checks over an established borrowed scope with one action traversal.
pub(in crate::lint) fn dispatch_root<K: Root>(
    checks: &[(&'static str, &dyn Finished<K>)],
    prepared: &K::Frame<'_>,
    builder: &mut crate::lint::report::Builder,
) {
    let queries = match super::aggregate::PreparedQueries::new(checks, prepared) {
        Ok(queries) => queries,
        Err(error) => {
            if let Some((id, _)) = checks.first() {
                super::aggregate::fail(
                    &mut RuleRun {
                        builder,
                        id,
                        closed: false,
                    },
                    error,
                );
            }
            return;
        }
    };
    dispatch_root_prepared(checks, prepared, builder, &queries);
}

/// Dispatches already prepared queries without reordering any action or end diagnostics.
pub(in crate::lint) fn dispatch_root_prepared<K: Root>(
    checks: &[(&'static str, &dyn Finished<K>)],
    prepared: &K::Frame<'_>,
    builder: &mut crate::lint::report::Builder,
    queries: &super::aggregate::PreparedQueries<'_, K>,
) {
    let mut executions = Vec::new();
    for (id, check) in checks {
        let mut run = RuleRun {
            builder,
            id,
            closed: K::closed(prepared),
        };
        if K::begin(prepared, &mut run) {
            let execution = if let Some(query) = check.aggregate_query() {
                let Some(output) = queries.get(query) else {
                    super::aggregate::fail(
                        &mut run,
                        delta_kernel::KernelError::internal_error(
                            "registered aggregate was not prepared by the shared planner",
                        ),
                    );
                    return;
                };
                check.start_aggregated(prepared, output)
            } else {
                check.start(prepared)
            };
            executions.push((*id, execution));
        } else {
            run.finish_commit();
        }
    }
    for action in K::actions(prepared) {
        for (id, execution) in &mut executions {
            let mut run = RuleRun {
                builder,
                id,
                closed: K::closed(prepared),
            };
            execution.action(prepared, action, &mut run);
        }
    }
    for (id, mut execution) in executions {
        let mut run = RuleRun {
            builder,
            id,
            closed: K::closed(prepared),
        };
        execution.finish(prepared, &mut run);
        K::finish(prepared, &mut run);
        run.finish_commit();
    }
}

/// Reporting preserves original evidence without exposing semantic lookup through the context.
pub(in crate::lint) struct Diagnostics<'a, 'b> {
    pub(super) node: &'a Node,
    pub(super) protocol: &'a Node,
    pub(super) run: &'a mut RuleRun<'b>,
    pub(super) related: &'a [Location],
}

impl<'a, 'b> Diagnostics<'a, 'b> {
    /// Anchors a qualified infrastructure operand at its original source evidence.
    ///
    /// Preparation supplies both anchors; assertions receive diagnostics without source navigation
    /// or report lookups. A root without a governing protocol uses its own original scope anchor.
    pub(in crate::lint) fn from_prepared(
        node: &'a Node,
        protocol: &'a Node,
        run: &'a mut RuleRun<'b>,
    ) -> Self {
        Self {
            node,
            protocol,
            related: &[],
            run,
        }
    }
}

impl Diagnostics<'_, '_> {
    /// Reports a rule-definition failure through the existing operational error channel.
    pub(in crate::lint) fn definition_error(&mut self, message: String) {
        self.run.builder.fail(vec![crate::lint::ExecutionError {
            operation: "rule definition".into(),
            source: None,
            message,
        }]);
    }
    /// Reports a relationship between two real occurrence anchors supplied by an analysis.
    pub(in crate::lint) fn source_relation(
        &mut self,
        left: &Node,
        right: &Node,
        expected: &str,
        observed: impl Into<String>,
    ) {
        let (Subject::Occurrence(left_ref), Subject::Occurrence(right_ref)) =
            (&left.subject, &right.subject)
        else {
            self.source_block(
                left,
                "active Iceberg version relationship lacks original evidence",
            );
            return;
        };
        let subject = Subject::Relation {
            left: left_ref.clone(),
            right: right_ref.clone(),
        };
        let origins: Vec<_> = left
            .origins()
            .iter()
            .chain(right.origins())
            .cloned()
            .collect();
        self.run
            .violation(subject.clone(), &origins, expected, observed.into());
        self.run.finish_subject(subject, Disposition::Evaluated);
    }
    /// Runs reporting at an input-owned source anchor without exposing semantic context.
    pub(in crate::lint) fn with_source(
        &mut self,
        node: &Node,
        check: impl FnOnce(&mut Diagnostics<'_, '_>),
    ) {
        check(&mut Diagnostics {
            node,
            protocol: self.protocol,
            related: self.related,
            run: self.run,
        });
    }
    /// Reports source qualification failures for an independently supplied input.
    pub(in crate::lint) fn source_usable(
        &mut self,
        node: &Node,
        kind: crate::lint::metadata::Kind,
    ) -> bool {
        node.usable(kind, self.run)
    }
    /// Preserves required typed-field semantics when original source syntax is unavailable.
    pub(in crate::lint) fn source_require(
        &mut self,
        node: &Node,
        kind: Kind,
        required: bool,
    ) -> bool {
        node.require(kind, required, self.run)
    }
    /// Completes an independently supplied source obligation.
    pub(in crate::lint) fn source_evaluated(&mut self, node: &Node) {
        node.evaluated(self.run);
    }
    /// Marks an independently supplied source obligation inapplicable.
    pub(in crate::lint) fn source_inapplicable(&mut self, node: &Node) {
        node.inapplicable(self.run);
    }
    /// Reports an input-owned gap without obtaining semantic values through reporting.
    pub(in crate::lint) fn source_block(&mut self, node: &Node, reason: impl Into<String>) {
        node.block(self.run, reason);
    }
    /// Returns only the current diagnostic witness, without a semantic lookup.
    pub(in crate::lint) fn origins_here(&self) -> Vec<Location> {
        self.node.origins().to_vec()
    }
    /// Reports with the source analysis's complete original witness set.
    pub(in crate::lint) fn with_origins(
        &mut self,
        origins: &[Location],
        check: impl FnOnce(&mut Diagnostics<'_, '_>),
    ) {
        let mut node = self.node.clone();
        match &mut node.fact {
            crate::lint::Fact::Usable {
                origins: current, ..
            }
            | crate::lint::Fact::Absent { origins: current }
            | crate::lint::Fact::Malformed { origins: current }
            | crate::lint::Fact::Ambiguous { origins: current }
            | crate::lint::Fact::Unavailable {
                origins: current, ..
            } => *current = origins.to_vec(),
        }
        self.with_source(&node, check);
    }
    /// Records evidence for a later relationship diagnostic, without semantic lookup.
    pub(in crate::lint) fn origins(&self, field: &str) -> Vec<Location> {
        self.node.field(field).origins().to_vec()
    }
    /// Reports a relationship at this callback's established evidence anchor.
    pub(in crate::lint) fn violation_here(&mut self, expected: &str, observed: impl Into<String>) {
        self.violation_related(self.related, expected, &observed.into());
    }
    /// Includes an earlier original witness in a relationship diagnostic.
    pub(in crate::lint) fn violation_related(
        &mut self,
        related: &[Location],
        expected: &str,
        observed: &str,
    ) {
        let mut origins = self.node.origins().to_vec();
        origins.extend_from_slice(related);
        self.run.violation(
            self.node.subject.clone(),
            &origins,
            expected,
            observed.into(),
        );
    }
    /// Emits recommendation text at the established original reference.
    pub(in crate::lint) fn advice_here(&mut self, expected: &str, observed: String) {
        self.run.builder.diagnostic(
            self.run.id,
            self.node.subject.clone(),
            crate::lint::DiagnosticKind::Advice,
            self.node.origins(),
            (expected, observed),
            Vec::new(),
        );
    }
    /// Records an incomplete obligation at the end-hook anchor.
    pub(in crate::lint) fn gap_here(&mut self, reason: &str) {
        let mut origins = self.node.origins().to_vec();
        origins.extend_from_slice(self.related);
        self.run.block(self.node.subject.clone(), &origins, reason);
    }
    /// Closes the end-hook anchor after checking the relationship.
    pub(in crate::lint) fn evaluated_here(&mut self) {
        self.node.evaluated(self.run);
    }
    /// Closes a scope whose complete obligation is proved inapplicable.
    pub(in crate::lint) fn inapplicable_scope(&mut self) {
        self.run.close_enumeration();
        self.run
            .finish_subject(Subject::Commit, Disposition::Inapplicable);
    }
    /// Marks a known absent optional end-hook obligation inapplicable.
    pub(in crate::lint) fn inapplicable_here(&mut self) {
        self.node.inapplicable(self.run);
    }
    /// Records an observed contradiction at an original action field.
    pub(in crate::lint) fn violation(
        &mut self,
        field: &str,
        expected: &str,
        observed: impl Into<String>,
    ) {
        self.violation_field_related(field, self.related, expected, observed.into());
    }
    /// Reports an action-field contradiction together with independently observed file evidence.
    pub(in crate::lint) fn violation_field_related(
        &mut self,
        field: &str,
        related: &[Location],
        expected: &str,
        observed: String,
    ) {
        let node = self.node.field(field);
        let mut origins = node.origins().to_vec();
        origins.extend_from_slice(related);
        self.run
            .violation(node.subject, &origins, expected, observed);
    }
    /// Reports a physical comparison with its original object URL and retained byte witnesses.
    pub(in crate::lint) fn physical_violation(
        &mut self,
        field: &str,
        expected: &str,
        observed: String,
    ) {
        let observed = self.related.first().map_or(observed.clone(), |origin| {
            format!("{}: {observed}", origin.source.source)
        });
        self.violation(field, expected, observed);
    }
    /// Records an unavailable prerequisite at an original action field.
    pub(in crate::lint) fn gap(&mut self, field: &str, reason: &str) {
        self.node.field(field).block(self.run, reason);
    }
    /// Reports an unavailable protocol declaration at its original governing source.
    pub(in crate::lint) fn protocol_gap(&mut self, field: &str, reason: &str) {
        self.protocol.field(field).block(self.run, reason);
    }
    /// Marks this field's obligation complete without changing other fields' coverage.
    pub(in crate::lint) fn evaluated(&mut self, field: &str) {
        self.node.field(field).evaluated(self.run);
    }

    /// Runs a fixed frontend kind/duplicate check over its prepared original nodes.
    pub(in crate::lint) fn check_source_nodes(
        &mut self,
        nodes: &[source::Node],
        check: fn(&[source::Node], &mut RuleRun<'_>),
    ) {
        check(nodes, self.run);
    }
    /// Runs a fixed frontend annotation-shape check with its prepared embedded sources.
    pub(in crate::lint) fn check_source_fields(
        &mut self,
        nodes: &[source::Node],
        schemas: &[source::Node],
        contexts: &BTreeMap<Subject, source::Node>,
        check: SourceFieldsCheck,
    ) {
        check(nodes, schemas, contexts, self.run);
    }
    /// Preserves required frontend shape checks at original source occurrences.
    pub(in crate::lint) fn raw_source_require(
        &mut self,
        node: &source::Node,
        kind: Kind,
        required: bool,
    ) -> bool {
        node.require(kind, required, self.run)
    }
    /// Qualifies frontend source kinds; typed callbacks retain their named scalar policies.
    pub(in crate::lint) fn raw_source_usable(&mut self, node: &source::Node, kind: Kind) -> bool {
        node.usable(kind, self.run)
    }
}

type SourceFieldsCheck =
    fn(&[source::Node], &[source::Node], &BTreeMap<Subject, source::Node>, &mut RuleRun<'_>);

pub(super) struct ActionRun<'a, A, P: Provider<K>, F, K: Root = CommitRoot> {
    pub(super) check: &'a ActionAssertion<A, P, F, K>,
    pub(super) state: Result<State<'a, P, K>, String>,
    pub(super) matched: bool,
}

macro_rules! finished {
    ($action:ty, $name:literal, $map:ident, $lookup:ident) => {
        impl<P: Provider, F> ActionAssertion<$action, P, F>
        where
            F: Fn(&$action, &State<'_, P>, &mut Diagnostics<'_, '_>) + Sync,
        {
            pub(super) fn check_matching(
                &self,
                prepared: &Prepared<'_>,
                run: &mut RuleRun<'_>,
                selected: impl Fn(&crate::lint::actions::Action) -> bool,
            ) {
                let mut matched = false;
                let state = P::get(prepared).map(|value| State {
                    value,
                    closed: prepared.commit.closed,
                    marker: PhantomData,
                });
                for action in prepared
                    .commit
                    .actions
                    .iter()
                    .filter(|a| a.name == $name && selected(a))
                {
                    matched = true;
                    // The partial-input companion handles uncached selected occurrences.
                    if let Some(value) = prepared.$map.get(&action.node.subject) {
                        self.invoke(prepared, action, Some(value), &state, run);
                    }
                }
                finish_actions(prepared, matched, run);
            }
        }
        impl<K: ActionRoot, P: Provider<K>, F> ActionAssertion<$action, P, F, K>
        where
            F: Fn(&$action, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
        {
            fn invoke(
                &self,
                prepared: &K::Frame<'_>,
                action: &Action,
                value: Option<&Result<$action, String>>,
                state: &Result<State<'_, P, K>, String>,
                run: &mut RuleRun<'_>,
            ) {
                match (value, state) {
                    (Some(Ok(value)), Ok(state)) => {
                        (self.check)(
                            value,
                            state,
                            &mut Diagnostics {
                                node: &action.node,
                                protocol: K::protocol(prepared),
                                related: K::related(prepared),
                                run,
                            },
                        );
                        action.node.evaluated(run);
                    }
                    (Some(Err(reason)), _) => action.node.block(run, reason.clone()),
                    (_, Err(reason)) => P::block(prepared, &action.node, run, reason.clone()),
                    _ => action
                        .node
                        .block(run, "canonical original occurrence is unavailable"),
                }
            }
        }
        impl<K: ActionRoot, P: Provider<K>, F> Finished<K> for ActionAssertion<$action, P, F, K>
        where
            F: Fn(&$action, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
        {
            fn start<'a>(&'a self, prepared: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a> {
                Box::new(ActionRun {
                    check: self,
                    state: P::get(prepared).map(|value| State {
                        value,
                        closed: K::closed(prepared),
                        marker: PhantomData,
                    }),
                    matched: false,
                })
            }
        }
        impl<K: ActionRoot, P: Provider<K>, F> Running<K> for ActionRun<'_, $action, P, F, K>
        where
            F: Fn(&$action, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
        {
            fn action(&mut self, prepared: &K::Frame<'_>, action: &Action, run: &mut RuleRun<'_>) {
                if action.name != $name {
                    return;
                }
                self.matched = true;
                self.check.invoke(
                    prepared,
                    action,
                    K::$lookup(prepared, &action.node.subject),
                    &self.state,
                    run,
                );
            }
            fn finish(&mut self, prepared: &K::Frame<'_>, run: &mut RuleRun<'_>) {
                finish_root::<K>(prepared, self.matched, run);
            }
        }
    };
}
finished!(Add, "add", adds, add);
finished!(Remove, "remove", removes, remove);

fn finish_actions(prepared: &Prepared<'_>, matched: bool, run: &mut RuleRun<'_>) {
    finish_root::<CommitRoot>(prepared, matched, run);
}

fn finish_root<K: Root>(prepared: &K::Frame<'_>, matched: bool, run: &mut RuleRun<'_>) {
    if !K::closed(prepared) {
        run.block(
            Subject::Commit,
            &[],
            "canonical action enumeration is incomplete",
        );
    } else if !matched {
        run.finish_subject(Subject::Commit, Disposition::Inapplicable);
    }
}

fn end_execution<'a, P: Provider<K> + 'a, K: Root + 'a, F>(
    frame: &'a K::Frame<'_>,
    mut check: F,
) -> Box<dyn Running<K> + 'a>
where
    F: FnMut(&State<'_, P, K>, &mut Diagnostics<'_, '_>) + 'a,
{
    let state = P::get(frame).map(|value| State {
        value,
        closed: K::closed(frame),
        marker: PhantomData,
    });
    Box::new(FunctionRun(
        move |_: &K::Frame<'_>, run: &mut RuleRun<'_>| match &state {
            Ok(state) => check(
                state,
                &mut Diagnostics {
                    node: P::anchor(frame),
                    protocol: K::anchor(frame),
                    related: K::related(frame),
                    run,
                },
            ),
            Err(reason) => P::block(frame, P::anchor(frame), run, reason.clone()),
        },
    ))
}
