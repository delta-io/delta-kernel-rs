use bytes::Bytes;
use delta_kernel::FileMeta;
use delta_kernel::arrow::array::RecordBatch;

use super::rules::{Check, RuleRun};
use super::visit::artifacts::CheckpointRoot;
use super::visit::artifacts::claims::{ArtifactFrame, ArtifactRoot, CrcFrame, HintFrame};
use super::{Location, SourceId};

pub(super) mod actions;
pub(super) mod checkpoint;
pub(super) mod claims;
pub(super) mod compaction;
pub(super) mod compare;
pub(super) mod crc;
pub(super) mod decode;
pub(super) mod hint;
pub(super) mod history;
pub(super) mod replay;

pub(in crate::lint) use actions::Action;

pub(in crate::lint) struct Artifact {
    pub version: Option<u64>,
    pub source: String,
    pub kind: String,
    pub file: FileMeta,
    pub bytes: Option<Bytes>,
    pub read_error: Option<String>,
}

pub(in crate::lint) struct Decoded {
    pub artifact: usize,
    pub actions: Vec<Action>,
    pub batches: Vec<RecordBatch>,
    pub complete: bool,
    pub unsupported: bool,
    pub issues: Vec<Issue>,
    pub sources: Vec<super::Source>,
}

pub(in crate::lint) struct Checkpoint {
    pub version: u64,
    pub roots: Vec<usize>,
    pub sidecars: Vec<usize>,
    pub actions: Vec<Action>,
    pub complete: bool,
    pub v2: bool,
    pub roots_complete: bool,
    pub root_action_count: usize,
    pub origin: Location,
}

impl Checkpoint {
    pub fn root_actions(&self) -> &[Action] {
        &self.actions[..self.root_action_count]
    }
}

pub(in crate::lint) struct Issue {
    pub rule: &'static str,
    pub origin: Location,
    pub subject: super::Subject,
    pub expected: String,
    pub observed: String,
    pub blocked: bool,
}

impl Artifact {
    pub fn origin(&self) -> Location {
        Location {
            source: SourceId {
                version: self.version.unwrap_or(0),
                source: self.source.clone(),
                occurrence: 0,
                first_line: 0,
                byte_offset: 0,
            },
            path: Vec::new(),
            unique: true,
            span: None,
        }
    }
}

impl Issue {
    pub fn violation(
        rule: &'static str,
        origin: Location,
        expected: &str,
        observed: impl Into<String>,
    ) -> Self {
        Self {
            rule,
            subject: super::Subject::Occurrence(super::EvidenceRef {
                origin: origin.clone(),
                ordinals: Vec::new(),
            }),
            origin,
            expected: expected.into(),
            observed: observed.into(),
            blocked: false,
        }
    }
    pub fn emit(&self, run: &mut RuleRun<'_>) {
        let subject = self.subject.clone();
        if self.blocked {
            run.block(subject, std::slice::from_ref(&self.origin), &self.observed);
        } else {
            run.violation(
                subject.clone(),
                &claims::issue_origins(&self.subject, &self.origin),
                &self.expected,
                self.observed.clone(),
            );
            run.finish_subject(subject, super::Disposition::Evaluated);
        }
    }
}

pub(super) fn load(
    engine: &delta_kernel::engine::plans::PlanBasedEngine,
    artifacts: &mut Vec<Artifact>,
    failures: &mut Vec<super::ExecutionError>,
) -> Vec<Decoded> {
    let mut decoded = Vec::new();
    let mut locations: std::collections::BTreeMap<_, _> = artifacts
        .iter()
        .enumerate()
        .map(|(index, a)| (a.file.location.clone(), index))
        .collect();
    let mut seen = std::collections::BTreeSet::new();
    let roots: Vec<_> = artifacts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.kind == "checkpoint")
        .map(|(index, _)| index)
        .collect();
    for index in roots {
        let root = decode::decode(index, &artifacts[index]);
        let base = artifacts[index].file.location.join(".");
        for action in root
            .actions
            .iter()
            .filter(|action| action.name == "sidecar")
        {
            let path = action.node.field("path");
            let Some(path) = path.string() else {
                continue;
            };
            let Ok(base) = &base else {
                continue;
            };
            let Ok(location) = checkpoint::resolve_sidecar(base, path) else {
                continue;
            };
            let index = if let Some(index) = locations.get(&location) {
                *index
            } else {
                let index = artifacts.len();
                locations.insert(location.clone(), index);
                artifacts.push(Artifact {
                    version: artifacts[root.artifact].version,
                    source: location.to_string(),
                    kind: "sidecar".into(),
                    file: FileMeta::new(location, 0, 0),
                    bytes: None,
                    read_error: None,
                });
                index
            };
            if !seen.insert(index) {
                continue;
            }
            if artifacts[index].version.is_none() {
                artifacts[index].version = artifacts[root.artifact].version;
            }
            let read = super::acquire::read_one(engine, &artifacts[index].file.location);
            artifacts[index].bytes = read.bytes;
            artifacts[index].read_error = read.errors.first().map(|error| error.message.clone());
            failures.extend(read.errors);
            decoded.push(decode::decode(index, &artifacts[index]));
        }
        decoded.push(root);
    }
    for (index, artifact) in artifacts.iter().enumerate() {
        if artifact.kind == "compaction" {
            decoded.push(decode::decode(index, artifact));
        }
    }
    decoded.sort_by_key(|d| d.artifact);
    decoded
}

pub(in crate::lint) fn inspect(
    originals: &[actions::Commit],
    evidence: &[super::facts::CommitEvidence<'_>],
    artifacts: &[Artifact],
    decoded: &[Decoded],
    directory_listing: Option<bool>,
    builder: &mut super::report::Builder,
) -> Option<replay::State> {
    let checks: Vec<_> = super::rules::history_checks(*builder.report.config()).collect();
    let groups = history::groups(&checks);
    let selected = builder.report.scope().selected_version;
    let mut histories = Vec::new();
    for group in &groups {
        match history::Scheduler::new(group, selected) {
            Ok(history) => histories.push(history),
            Err(reason) => history::failed(group, &reason, builder),
        }
    }
    inspect_with_history(
        originals,
        evidence,
        artifacts,
        decoded,
        directory_listing,
        &mut histories,
        builder,
    )
}

pub(in crate::lint) fn inspect_with_history(
    originals: &[actions::Commit],
    evidence: &[super::facts::CommitEvidence<'_>],
    artifacts: &[Artifact],
    decoded: &[Decoded],
    directory_listing: Option<bool>,
    histories: &mut [history::Scheduler<'_>],
    builder: &mut super::report::Builder,
) -> Option<replay::State> {
    let mut compactions = compaction::prepare(artifacts, decoded);
    let mut range_index = compaction::Index::default();
    let compacted_span = compactions
        .iter()
        .map(|c| *c.range.start())
        .min()
        .zip(compactions.iter().map(|c| *c.range.end()).max());
    let mut checkpoints = checkpoint::prepare(artifacts, decoded);
    let mut claims = claims::Prepared::new(artifacts);
    {
        let frame = ArtifactFrame::new(
            &claims,
            artifacts,
            decoded,
            directory_listing,
            builder.report.scope().selected_version,
        );
        for (id, check) in super::rules::artifact_checks() {
            if let Check::ArtifactVisitor(check) = check {
                super::visit::typed::dispatch_root::<ArtifactRoot>(&[(id, check)], &frame, builder);
            }
        }
    }
    let mut statistics = super::stats::Sources::new();
    for compacted in &mut compactions {
        super::stats::prepare_retained(&mut compacted.actions, &mut statistics);
    }
    for checkpoint in &mut checkpoints {
        super::stats::prepare_retained(&mut checkpoint.actions, &mut statistics);
    }
    for (_, crc) in &mut claims.crcs {
        super::stats::prepare_collection(&mut crc.actions, &mut statistics);
    }
    let crc_actions: Vec<_> = claims
        .crcs
        .iter()
        .flat_map(|(_, crc)| {
            crc.actions
                .field("allFiles")
                .elements()
                .into_iter()
                .map(|node| Action {
                    name: "add".into(),
                    node,
                })
        })
        .collect();
    let content = builder.report.config().content;
    builder.canonical = super::visit::canonical::Cache::new(
        originals
            .iter()
            .flat_map(|c| &c.actions)
            .chain(decoded.iter().flat_map(|d| &d.actions))
            .chain(crc_actions.iter())
            .filter(|a| content || !histories.is_empty() || a.name == "checkpointMetadata"),
    );
    let mut state = replay::State::default();
    if histories
        .iter()
        .any(|history| history.metadata_history_requested())
    {
        state.request_metadata_history();
    }
    let mut cursor = originals.iter().peekable();
    let selected = builder.report.scope().selected_version;
    let content = builder.report.config().content;
    let crc_versions: std::collections::BTreeSet<_> = artifacts
        .iter()
        .filter(|artifact| artifact.kind == "checksum")
        .filter_map(|artifact| artifact.version)
        .collect();
    let hint_versions: std::collections::BTreeSet<_> = claims
        .hints
        .iter()
        .filter_map(|(_, hint)| match hint.version {
            super::Fact::Usable { value, .. } => Some(value),
            _ => None,
        })
        .collect();
    let versions: std::collections::BTreeSet<_> = checkpoints
        .iter()
        .map(|cp| cp.version)
        .chain(compactions.iter().map(|c| *c.range.end()))
        .chain(crc_versions.iter().copied())
        .chain(hint_versions.iter().copied())
        .chain(content.then_some(selected))
        .chain(
            (!histories.is_empty())
                .then_some(originals.iter().map(|c| c.version))
                .into_iter()
                .flatten(),
        )
        .chain(
            (!histories.is_empty())
                .then_some(compactions.iter().map(|c| *c.range.start()))
                .into_iter()
                .flatten(),
        )
        .collect();
    let mut checkpoint_versions = std::collections::BTreeMap::<_, Vec<_>>::new();
    for (index, cp) in checkpoints.iter().enumerate() {
        checkpoint_versions
            .entry(cp.version)
            .or_default()
            .push(index);
    }
    for version in versions {
        for history in histories.iter_mut() {
            if let Err(reason) = history.before_version(
                version,
                &state,
                &compactions,
                cursor
                    .peek()
                    .copied()
                    .filter(|commit| commit.version == version),
                evidence,
                builder,
            ) {
                history.fail(&reason, builder);
            }
        }
        while cursor
            .peek()
            .is_some_and(|commit| commit.version <= version)
        {
            if let Some(commit) = cursor.next() {
                if content && commit.version == selected {
                    let adjacent = match state.version {
                        Some(prior) => prior.checked_add(1) == Some(selected),
                        None => selected == 0,
                    };
                    super::rules::dispatch_before(
                        &commit.view(),
                        adjacent.then_some(&state),
                        builder,
                    );
                }
                for history in histories.iter_mut() {
                    history.before_original(commit, &state, evidence, builder);
                }
                let input = evidence
                    .binary_search_by_key(&commit.version, |e| e.version)
                    .ok()
                    .map(|index| &evidence[index]);
                state.advance_original(
                    commit,
                    input.and_then(|input| (input.sources.len() == 1).then(|| &input.sources[0])),
                );
                if compacted_span
                    .is_some_and(|(first, last)| commit.version >= first && commit.version <= last)
                {
                    range_index.observe(commit.version, &state.prepared_actions, commit.closed);
                }
                if content && commit.version == selected {
                    super::rules::dispatch_commit(
                        &super::actions::CommitView {
                            actions: &state.prepared_actions,
                            ..commit.view()
                        },
                        &state,
                        input,
                        builder,
                    );
                }
                for history in histories.iter_mut() {
                    if let Err(reason) = history.original(commit, &state, evidence, builder) {
                        history.fail(&reason, builder);
                    }
                }
            }
        }
        if state.version == Some(version) {
            for index in checkpoint_versions.get(&version).into_iter().flatten() {
                super::stats::bind_retained(&mut checkpoints[*index].actions, &state, &statistics);
            }
            for (index, crc) in &mut claims.crcs {
                if artifacts[*index].version == Some(version) {
                    super::stats::bind_collection(&mut crc.actions, &state, &statistics);
                }
            }
        }
        for compacted in compactions.iter_mut().filter(|c| *c.range.end() == version) {
            if state.version == Some(version) {
                super::stats::bind_retained(&mut compacted.actions, &state, &statistics);
            }
            let effects = range_index.effects(&compacted.range);
            let frame = super::visit::compactions::Frame::new(compacted, &effects);
            let checks: Vec<_> = super::rules::artifact_checks()
                .filter_map(|(id, check)| {
                    if let Check::CompactionVisitor(check) = check {
                        Some((id, check))
                    } else {
                        None
                    }
                })
                .collect();
            super::visit::typed::dispatch_root::<super::visit::compactions::CompactionRoot>(
                &checks, &frame, builder,
            );
            for (id, check) in super::rules::artifact_checks() {
                if let Check::Compaction(check) = check {
                    let mut run = RuleRun {
                        builder,
                        id,
                        closed: compacted.complete,
                    };
                    check(compacted, decoded, &mut run);
                    run.finish_commit();
                }
            }
        }
        for history in histories.iter_mut() {
            if let Err(reason) = history.after_version(version, &state, &compactions) {
                history.fail(&reason, builder);
            }
        }
        let summary = state.summary(version);
        for (id, check) in super::rules::artifact_checks() {
            match check {
                Check::HintReferenceVisitor(check) if hint_versions.contains(&version) => {
                    let start = checkpoints.partition_point(|cp| cp.version < version);
                    let end = checkpoints.partition_point(|cp| cp.version <= version);
                    let mut run = RuleRun {
                        builder,
                        id,
                        closed: true,
                    };
                    for hint in claims.hints_at(version) {
                        let frame =
                            HintFrame::new(hint, &checkpoints[start..end], artifacts, decoded);
                        check.check(&frame, &mut run);
                    }
                    run.finish_commit();
                }
                Check::CrcStateVisitor(check) if crc_versions.contains(&version) => {
                    let mut run = RuleRun {
                        builder,
                        id,
                        closed: true,
                    };
                    for crc in claims.crcs_at(version) {
                        let frame = CrcFrame::new(crc, Some((&state, &summary)));
                        check.check(&frame, &mut run);
                    }
                    run.finish_commit();
                }
                _ => {}
            }
        }
        if !histories.is_empty() {
            for crc in claims.crcs_at(version) {
                let frame = CrcFrame::new(crc, Some((&state, &summary)));
                for history in histories.iter_mut() {
                    history.start_crc(crc, &state);
                    if let Err(reason) = history.observe_crc(&frame, builder) {
                        history.fail(&reason, builder);
                    }
                }
            }
        }
        for index in checkpoint_versions.get(&version).into_iter().flatten() {
            let cp = &checkpoints[*index];
            let cache = builder.canonical.clone();
            let frame = super::visit::artifacts::CheckpointFrame::new(
                cp,
                decoded,
                &cache,
                artifacts,
                Some(&state),
            );
            for (id, check) in super::rules::artifact_checks() {
                if let Check::CheckpointVisitor(check) = check {
                    super::visit::typed::dispatch_root::<CheckpointRoot>(
                        &[(id, check)],
                        &frame,
                        builder,
                    );
                }
            }
            for (id, check) in super::rules::artifact_checks() {
                if let Check::CheckpointStateVisitor(check) = check {
                    super::visit::typed::dispatch_root::<CheckpointRoot>(
                        &[(id, check)],
                        &frame,
                        builder,
                    );
                }
            }
            for history in histories.iter_mut() {
                history.start_checkpoint(cp, &state);
                if let Err(reason) = history.observe_checkpoint(&frame, builder) {
                    history.fail(&reason, builder);
                }
            }
        }
    }
    for history in histories.iter() {
        history.finish(builder);
    }
    for (id, check) in super::rules::artifact_checks() {
        match check {
            Check::CompactionVisitor(_) | Check::Compaction(_) if compactions.is_empty() => {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                run.finish_subject(super::Subject::Commit, super::Disposition::Inapplicable);
                run.finish_commit();
            }
            Check::CheckpointVisitor(_) | Check::CheckpointStateVisitor(_)
                if checkpoints.is_empty() =>
            {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                run.finish_subject(super::Subject::Commit, super::Disposition::Inapplicable);
                run.finish_commit();
            }
            Check::HintReferenceVisitor(_) => {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                if claims.hints.is_empty() {
                    run.finish_subject(super::Subject::Commit, super::Disposition::Inapplicable);
                }
                for (_, hint) in &claims.hints {
                    if !matches!(hint.version, super::Fact::Usable { .. }) {
                        run.block(
                            super::Subject::Artifact(hint.origin.source.source.clone()),
                            std::slice::from_ref(&hint.origin),
                            "hint reference version is unavailable",
                        );
                    }
                }
                run.finish_commit();
            }
            Check::CrcStateVisitor(_) if !artifacts.iter().any(|a| a.kind == "checksum") => {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                run.finish_subject(super::Subject::Commit, super::Disposition::Inapplicable);
                run.finish_commit();
            }
            Check::HintVisitor(check) => {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                for (_, hint) in &claims.hints {
                    let frame = HintFrame::new(hint, &checkpoints, artifacts, decoded);
                    check.check(&frame, &mut run);
                }
                run.finish_commit();
            }
            Check::CrcVisitor(check) => {
                let mut run = RuleRun {
                    builder,
                    id,
                    closed: true,
                };
                for (_, crc) in &claims.crcs {
                    let frame = CrcFrame::new(crc, None);
                    check.check(&frame, &mut run);
                }
                run.finish_commit();
            }
            _ => {}
        }
    }
    (state.version == Some(builder.report.scope().selected_version)).then_some(state)
}
