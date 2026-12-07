//! Artifact observations reuse the existing end assertion and explicit branch local.

use std::marker::PhantomData;

use super::branches::BranchVisitor;
use crate::lint::rules::RuleRun;
use crate::lint::visit::CommitVisitor;
use crate::lint::visit::artifacts::claims::{CrcFrame, CrcRoot};
use crate::lint::visit::artifacts::{ArtifactVersion, CheckpointFrame, CheckpointRoot};
use crate::lint::visit::hooks::Checking;
use crate::lint::visit::typed::{Diagnostics, EndAssertion, Provider, Root, State};

pub(in crate::lint) type CheckpointHooks<O, F> =
    (O, EndAssertion<ArtifactVersion, F, CheckpointRoot>);
pub(in crate::lint) type CrcHooks<O, F> = (O, EndAssertion<ArtifactVersion, F, CrcRoot>);

impl<P: Provider, L, I, A, R, C, H, E, O> BranchVisitor<P, L, I, A, R, C, H, E, O> {
    /// Observes a checkpoint instance without installing any reconstruction root policy.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Checkpoint observation authoring is exercised independently of roots"
        )
    )]
    pub fn on_checkpoint<F>(
        self,
        check: F,
    ) -> BranchVisitor<P, L, I, A, R, C, Checking, E, CheckpointHooks<O, F>>
    where
        F: Fn(&State<'_, ArtifactVersion, CheckpointRoot>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        BranchVisitor {
            hooks: CommitVisitor {
                init: self.hooks.init,
                adds: self.hooks.adds,
                removes: self.hooks.removes,
                commits: self.hooks.commits,
                marker: PhantomData,
                root: PhantomData,
            },
            settings: self.settings,
            equal: self.equal,
            observations: (self.observations, EndAssertion::new(check)),
            marker: PhantomData,
        }
    }

    /// Observes one CRC without treating absent collections as a snapshot or visiting commits.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "CRC observation authoring is exercised independently of roots"
        )
    )]
    pub fn on_crc<F>(self, check: F) -> BranchVisitor<P, L, I, A, R, C, Checking, E, CrcHooks<O, F>>
    where
        F: Fn(&State<'_, ArtifactVersion, CrcRoot>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
    {
        BranchVisitor {
            hooks: CommitVisitor {
                init: self.hooks.init,
                adds: self.hooks.adds,
                removes: self.hooks.removes,
                commits: self.hooks.commits,
                marker: PhantomData,
                root: PhantomData,
            },
            settings: self.settings,
            equal: self.equal,
            observations: (self.observations, EndAssertion::new(check)),
            marker: PhantomData,
        }
    }
}

impl Provider<CrcRoot> for ArtifactVersion {
    type Value<'a> = u64;
    fn get(frame: &CrcFrame<'_>) -> Result<u64, String> {
        let [origin] = CrcRoot::anchor(frame).origins() else {
            return Err("CRC instance has no unique original source identity".into());
        };
        Ok(origin.source.version)
    }
}
impl State<'_, ArtifactVersion, CrcRoot> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "CRC observation authoring tests require the artifact's own version"
        )
    )]
    pub fn artifact_version(&self) -> u64 {
        self.value
    }
}

pub(in crate::lint) trait Observations<L>: Sync {
    const CHECKPOINT: bool = false;
    const CRC: bool = false;
    fn checkpoint(&self, _: &CheckpointFrame<'_>, _: &mut L, _: &mut RuleRun<'_>) {}
    fn crc(&self, _: &CrcFrame<'_>, _: &mut L, _: &mut RuleRun<'_>) {}
}
impl<L> Observations<L> for () {}
impl<L, O: Observations<L>, F> Observations<L> for CheckpointHooks<O, F>
where
    F: Fn(&State<'_, ArtifactVersion, CheckpointRoot>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
{
    const CHECKPOINT: bool = true;
    const CRC: bool = O::CRC;
    fn checkpoint(&self, frame: &CheckpointFrame<'_>, local: &mut L, run: &mut RuleRun<'_>) {
        self.0.checkpoint(frame, local, run);
        self.1.start_with_local(frame, local).finish(frame, run);
    }
    fn crc(&self, frame: &CrcFrame<'_>, local: &mut L, run: &mut RuleRun<'_>) {
        self.0.crc(frame, local, run);
    }
}
impl<L, O: Observations<L>, F> Observations<L> for CrcHooks<O, F>
where
    F: Fn(&State<'_, ArtifactVersion, CrcRoot>, &mut L, &mut Diagnostics<'_, '_>) + Sync,
{
    const CHECKPOINT: bool = O::CHECKPOINT;
    const CRC: bool = true;
    fn checkpoint(&self, frame: &CheckpointFrame<'_>, local: &mut L, run: &mut RuleRun<'_>) {
        self.0.checkpoint(frame, local, run);
    }
    fn crc(&self, frame: &CrcFrame<'_>, local: &mut L, run: &mut RuleRun<'_>) {
        self.0.crc(frame, local, run);
        self.1.start_with_local(frame, local).finish(frame, run);
    }
}
