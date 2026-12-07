//! Whole-checkpoint observations borrow shared canonical occurrences without initializing history.

use std::marker::PhantomData;
use std::sync::LazyLock;

pub(in crate::lint) mod checkpoint;
pub(in crate::lint) mod claims;

use super::CommitVisitor;
use super::canonical::Cache;
use super::typed::{
    ActionAssertion, ActionRun, Diagnostics, EndAssertion, Finished, Provider, Root, Running, State,
};
use crate::lint::actions::Action;
use crate::lint::artifacts::{Checkpoint, Decoded, checkpoint as source_checkpoint};
use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, Subject};

/// The checkpoint observation scope never substitutes for an original commit.
pub(in crate::lint) struct CheckpointRoot;

/// One borrowed multipart/sidecar instance, its decoded source issues and inspection cache.
pub(in crate::lint) struct CheckpointFrame<'a> {
    pub(super) checkpoint: &'a Checkpoint,
    pub(super) decoded: &'a [Decoded],
    cache: &'a Cache,
    pub(super) artifacts: &'a [crate::lint::artifacts::Artifact],
    pub(super) expected: Option<&'a crate::lint::artifacts::replay::State>,
    pub(super) anchor: Node,
    pub(super) layout_parts: Vec<(crate::lint::Location, bool, Option<u64>, String)>,
}

impl<'a> CheckpointFrame<'a> {
    /// Borrows the complete instance and optional independent state without initializing replay.
    pub fn new(
        checkpoint: &'a Checkpoint,
        decoded: &'a [Decoded],
        cache: &'a Cache,
        artifacts: &'a [crate::lint::artifacts::Artifact],
        expected: Option<&'a crate::lint::artifacts::replay::State>,
    ) -> Self {
        Self {
            layout_parts: source_checkpoint::layout_parts(artifacts, checkpoint),
            checkpoint,
            decoded,
            artifacts,
            expected,
            cache,
            anchor: Node {
                subject: Subject::Artifact(checkpoint.origin.source.source.clone()),
                fact: Fact::Absent {
                    origins: vec![checkpoint.origin.clone()],
                },
            },
        }
    }
}

impl Root for CheckpointRoot {
    type Frame<'a> = CheckpointFrame<'a>;
    fn actions<'a>(frame: &'a CheckpointFrame<'_>) -> &'a [Action] {
        &frame.checkpoint.actions
    }
    fn anchor<'a>(frame: &'a CheckpointFrame<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(frame: &CheckpointFrame<'_>) -> bool {
        frame.checkpoint.complete
    }
    fn begin(frame: &CheckpointFrame<'_>, run: &mut RuleRun<'_>) -> bool {
        source_checkpoint::begin(frame.decoded, frame.checkpoint, run)
    }
}

/// A checkpoint-only provider; it requires neither table configuration nor replay.
pub(in crate::lint) struct ArtifactVersion;
impl Provider<CheckpointRoot> for ArtifactVersion {
    type Value<'a> = u64;
    fn get(frame: &CheckpointFrame<'_>) -> Result<u64, String> {
        Ok(frame.checkpoint.version)
    }
}
impl State<'_, ArtifactVersion, CheckpointRoot> {
    pub fn artifact_version(&self) -> u64 {
        self.value
    }
}

impl<P: Provider<CheckpointRoot>> CommitVisitor<P, (), (), (), (), (), CheckpointRoot> {
    /// Finishes a check of the canonical Long field independently of unrelated header fields.
    pub(in crate::lint) fn assert_checkpoint_version<F>(
        self,
        check: F,
    ) -> ActionAssertion<i64, P, F, CheckpointRoot>
    where
        F: Fn(i64, &State<'_, P, CheckpointRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        ActionAssertion {
            check,
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

impl<P: Provider<CheckpointRoot>, F> Finished<CheckpointRoot>
    for ActionAssertion<i64, P, F, CheckpointRoot>
where
    F: Fn(i64, &State<'_, P, CheckpointRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn start<'a>(
        &'a self,
        frame: &'a CheckpointFrame<'_>,
    ) -> Box<dyn Running<CheckpointRoot> + 'a> {
        Box::new(ActionRun {
            check: self,
            state: P::get(frame).map(|value| State {
                value,
                closed: frame.checkpoint.roots_complete,
                marker: PhantomData,
            }),
            matched: false,
        })
    }
}

impl<P: Provider<CheckpointRoot>, F> Running<CheckpointRoot>
    for ActionRun<'_, i64, P, F, CheckpointRoot>
where
    F: Fn(i64, &State<'_, P, CheckpointRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn action(&mut self, frame: &CheckpointFrame<'_>, action: &Action, run: &mut RuleRun<'_>) {
        if action.name != "checkpointMetadata" {
            return;
        }
        self.matched = true;
        let version = action.node.field("version");
        let cached = frame.cache.checkpoint_versions.get(&action.node.subject);
        if !matches!(cached, Some(Fact::Ambiguous { .. }))
            && !version.require(Kind::Integer, true, run)
        {
            return;
        }
        match (cached, &self.state) {
            (Some(Fact::Usable { value, .. }), Ok(state)) => (self.check.check)(
                *value,
                state,
                &mut Diagnostics {
                    node: &action.node,
                    // No governing protocol is required; this is the original container anchor.
                    protocol: &frame.anchor,
                    related: &[],
                    run,
                },
            ),
            (Some(fact), _) if !matches!(fact, Fact::Usable { .. }) => {
                let reason = match fact {
                    Fact::Unavailable { reason, .. } => reason.as_str(),
                    _ => "checkpoint version occurrence identity is ambiguous",
                };
                run.block(version.subject.clone(), fact.origins(), reason);
            }
            (_, Err(reason)) => P::block(frame, &version, run, reason.clone()),
            _ => version.block(run, "canonical checkpoint version was not prepared"),
        }
    }
    fn finish(&mut self, frame: &CheckpointFrame<'_>, run: &mut RuleRun<'_>) {
        source_checkpoint::finish(frame.checkpoint, run);
    }
}

/// Requests counts over the original checkpoint roots, independently of file-sidecar closure.
pub(in crate::lint) struct RootCounts;
impl Provider<CheckpointRoot> for RootCounts {
    type Value<'a> = ([usize; 3], bool, bool, bool);
    fn get<'a>(frame: &'a CheckpointFrame<'_>) -> Result<Self::Value<'a>, String> {
        let actions = frame.checkpoint.root_actions();
        Ok((
            [
                actions.iter().filter(|a| a.name == "protocol").count(),
                actions.iter().filter(|a| a.name == "metaData").count(),
                actions
                    .iter()
                    .filter(|a| a.name == "checkpointMetadata")
                    .count(),
            ],
            frame.checkpoint.v2,
            frame.checkpoint.roots_complete,
            frame.checkpoint.complete,
        ))
    }
}
impl State<'_, RootCounts, CheckpointRoot> {
    /// Counts original protocol, metadata and header occurrences, including ambiguous payloads.
    pub fn root_counts(&self) -> &[usize; 3] {
        &self.value.0
    }
    /// Whether the instance has a V2 filename or V2 action markers.
    pub fn is_v2(&self) -> bool {
        self.value.1
    }
    /// Whether root parts are closed independently of referenced sidecar availability.
    pub fn roots_complete(&self) -> bool {
        self.value.2
    }
    /// Whether all original root and referenced file components decoded completely.
    pub fn instance_complete(&self) -> bool {
        self.value.3
    }
}
impl<P: Provider<CheckpointRoot>> CommitVisitor<P, (), (), (), (), (), CheckpointRoot> {
    /// Finishes an end assertion over the declared checkpoint analysis.
    pub(in crate::lint) fn assert_checkpoint<F>(
        self,
        check: F,
    ) -> EndAssertion<P, F, CheckpointRoot>
    where
        F: Fn(&State<'_, P, CheckpointRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        EndAssertion::new(check)
    }
}

/// Starts a finished assertion over one complete logical checkpoint instance.
pub(in crate::lint) fn visit_checkpoints() -> CommitVisitor<(), (), (), (), (), (), CheckpointRoot>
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

/// Requests the independently observed checkpoint filename version.
pub(in crate::lint) fn artifact_version() -> ArtifactVersion {
    ArtifactVersion
}

/// The existing version invariant is registered as an ordinary finished typed assertion.
pub(in crate::lint) fn version() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(artifact_version())
                .assert_checkpoint_version(check_version),
        )
    });
    CHECK.as_ref()
}

/// Checks the root action inventory without requiring constructible whole actions.
pub(in crate::lint) fn cardinality() -> &'static dyn Finished<CheckpointRoot> {
    static CHECK: LazyLock<Box<dyn Finished<CheckpointRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_checkpoints()
                .with_state(RootCounts)
                .assert_checkpoint(check_cardinality),
        )
    });
    CHECK.as_ref()
}

fn check_version(
    value: i64,
    state: &State<'_, ArtifactVersion, CheckpointRoot>,
    d: &mut Diagnostics<'_, '_>,
) {
    if u64::try_from(value).ok() != Some(state.artifact_version()) {
        d.violation(
            "version",
            "checkpointMetadata.version equals filename version",
            format!("{:?}", Some(value)),
        );
    }
}

fn check_cardinality(state: &State<'_, RootCounts, CheckpointRoot>, d: &mut Diagnostics<'_, '_>) {
    for (name, count) in ["protocol", "metaData", "checkpointMetadata"]
        .into_iter()
        .zip(state.root_counts())
    {
        if name == "checkpointMetadata" && !state.is_v2() {
            continue;
        }
        if *count > 1 || *count == 0 && state.roots_complete() {
            d.violation_here(
                &format!("exactly one {name} action in checkpoint roots"),
                format!("{count} actions"),
            );
        } else if *count == 0 {
            d.gap_here(&format!(
                "{name} cardinality requires a complete checkpoint instance"
            ));
        }
    }
    if state.instance_complete() {
        d.evaluated_here();
    } else {
        d.gap_here("checkpoint instance or action population is incomplete");
    }
}
