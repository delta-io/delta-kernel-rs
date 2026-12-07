use super::facts;
use super::report::Builder;
use super::visit::artifacts::CheckpointRoot;
use super::visit::artifacts::claims::{ArtifactRoot, CrcRoot, HintRoot};
use super::visit::typed::Finished;
use super::{
    Basis, Cause, DiagnosticKind, Disposition, Group, Location, RuleDescriptor, Severity, Subject,
    VersionEnvironment,
};

/// Returns the full revisioned known inventory, including every unmigrated declaration.
///
/// Acquisition errors are operational and cannot be suppressed. `log.commitInfo.presence`
/// recommends optional provenance with fixed Warning severity. Optional statistics advice is a
/// separate `content.stats.presence` obligation from feature-mandated `content.stats.required`.
///
/// `metadata.domain.predecessor` checks the consistency expectation that a domain removal has an
/// earlier record for the same key, including a tombstone. Known witnesses survive history gaps;
/// proving an orphan requires complete preceding enumeration. This is distinct from a protocol
/// requirement that the preceding domain be live.
///
/// `metadata.schema.typeChanges` validates Delta widening pairs; `metadata.iceberg.widening`
/// applies Iceberg compatibility restrictions. `metadata.schema.typeChangePath` independently
/// validates each record's collection path, even when its endpoints are unsupported.
pub fn inventory() -> Vec<RuleDescriptor> {
    let mut descriptors: Vec<_> = RULES.iter().map(|r| r.descriptor.clone()).collect();
    descriptors.sort_by_key(|d| d.id);
    descriptors
}

pub(super) fn artifact_checks() -> impl Iterator<Item = (&'static str, Check)> {
    RULES.iter().filter_map(|binding| {
        matches!(
            binding.check,
            Check::CompactionVisitor(_)
                | Check::Compaction(_)
                | Check::ArtifactVisitor(_)
                | Check::CheckpointVisitor(_)
                | Check::CheckpointStateVisitor(_)
                | Check::HintVisitor(_)
                | Check::HintReferenceVisitor(_)
                | Check::CrcVisitor(_)
                | Check::CrcStateVisitor(_)
        )
        .then_some((binding.descriptor.id, binding.check))
    })
}

pub(super) fn history_checks(
    config: super::Config,
) -> impl Iterator<Item = (&'static str, &'static dyn super::visit::history::Recipe)> {
    RULES.iter().filter_map(move |binding| match binding.check {
        Check::HistoryVisitor(check)
            if check.incremental() && config.selects(binding.descriptor.group) =>
        {
            Some((binding.descriptor.id, check))
        }
        _ => None,
    })
}

pub(super) fn artifact_ids() -> impl Iterator<Item = &'static str> {
    artifact_checks().map(|(id, _)| id)
}

/// Returns a registered physical check while acquisition retains shared object ownership.
pub(super) fn physical_check(
    id: &str,
) -> Option<&'static dyn Finished<super::visit::physical::PhysicalRoot>> {
    RULES.iter().find_map(|binding| match binding.check {
        Check::Physical(check) if binding.descriptor.id == id => Some(check),
        _ => None,
    })
}

pub(super) fn descriptor(id: &str) -> Option<&'static RuleDescriptor> {
    RULES
        .iter()
        .find(|binding| binding.descriptor.id == id)
        .map(|binding| &binding.descriptor)
}

pub(super) fn dispatch_before(
    commit: &super::actions::CommitView<'_>,
    state: Option<&super::artifacts::replay::State>,
    builder: &mut Builder,
) {
    if !builder.report.config().content {
        return;
    }
    let prepared = super::visit::typed::Prepared::with_cache(
        commit,
        builder.table_root.as_ref(),
        &builder.canonical,
    )
    .with_before(state);
    let checks: Vec<_> = RULES
        .iter()
        .filter_map(|binding| match binding.check {
            Check::BeforeAction(check) => Some((binding.descriptor.id, check)),
            _ => None,
        })
        .collect();
    super::visit::typed::dispatch(&checks, &prepared, builder);
    for binding in RULES {
        if let Check::BeforeVisitor(check) = binding.check {
            super::visit::typed::dispatch(&[(binding.descriptor.id, check)], &prepared, builder);
        }
    }
}

pub(super) fn dispatch_metadata_arrow(
    batches: &[delta_kernel::arrow::array::RecordBatch],
    version: u64,
    builder: &mut Builder,
) {
    let enumeration_closed = builder.report.scope().evidence_enumeration_closed;
    let origins: Vec<_> = batches
        .iter()
        .enumerate()
        .flat_map(|(batch_index, batch)| {
            (0..batch.num_rows())
                .map(move |row| super::structure::native_evidence(version, batch_index, row).origin)
        })
        .collect();
    let provenance_present = batches.iter().any(|batch| {
        batch
            .column_by_name("commitInfo")
            .is_some_and(|column| (0..batch.num_rows()).any(|row| !column.is_null(row)))
    });
    let mut provenance = RuleRun {
        builder,
        id: "log.commitInfo.presence",
        closed: enumeration_closed,
    };
    super::log::commit_info_presence(
        provenance_present,
        enumeration_closed,
        &origins,
        &mut provenance,
    );
    let environment = VersionEnvironment {
        version,
        preceding: if version == 0 {
            super::PrecedingState::Bootstrap
        } else {
            super::PrecedingState::Unavailable
        },
        effective: super::ProtocolMetadata {
            protocol: super::Fact::Unavailable {
                reason: "native Arrow observations".into(),
                origins: Vec::new(),
            },
            metadata: super::Fact::Unavailable {
                reason: "native Arrow observations".into(),
                origins: Vec::new(),
            },
        },
        actions: Vec::new(),
        enumeration_closed,
        origins,
    };
    let facts = super::metadata::MetadataFacts::from_arrow(&environment, batches);
    {
        let commit = facts.commit();
        builder.canonical = super::visit::canonical::Cache::new(&commit.actions);
        let mut state = super::artifacts::replay::State::default();
        if history_checks(*builder.report.config())
            .any(|(_, check)| check.metadata_history_requested())
        {
            state.request_metadata_history();
        }
        dispatch_before(&commit.view(), (version == 0).then_some(&state), builder);
        state.advance(&commit);
        let view = super::actions::CommitView {
            actions: &state.prepared_actions,
            ..commit.view()
        };
        dispatch_commit(&view, &state, None, builder);
        super::physical::unavailable(&view, builder);
        let prepared = super::visit::typed::Prepared::with_cache(
            &view,
            builder.table_root.as_ref(),
            &builder.canonical,
        )
        .with_metadata_history(&state);
        for (id, check) in history_checks(*builder.report.config()) {
            if let Err(reason) = check.settings().validate(version) {
                super::artifacts::history::failed(&[(id, check)], &reason, builder);
                continue;
            }
            let mut local = check.initialize();
            let mut run = RuleRun {
                builder,
                id,
                closed: enumeration_closed,
            };
            match check.start_commit(&prepared, local.as_mut()) {
                Ok(Some(mut running)) => {
                    for action in view.actions {
                        running.action(&prepared, action, &mut run);
                    }
                    running.finish(&prepared, &mut run);
                }
                Ok(None) => {}
                Err(reason) => {
                    super::artifacts::history::failed(&[(id, check)], &reason, run.builder);
                }
            }
            run.finish_commit();
        }
    }
    for binding in RULES {
        if !builder.report.config().metadata || binding.descriptor.group != Group::Metadata {
            continue;
        }
        if let Check::Metadata(begin, check) = binding.check {
            let mut run = RuleRun {
                builder,
                id: binding.descriptor.id,
                closed: enumeration_closed,
            };
            if begin(&facts, &mut run) {
                check(&facts, &mut run);
            }
            run.finish_commit();
        } else if let Check::MetadataVisitor(check) = binding.check {
            super::visit::typed::dispatch_root::<super::visit::metadata::MetadataRoot>(
                &[(binding.descriptor.id, check())],
                &facts,
                builder,
            );
        }
    }
}

pub(super) fn dispatch_commit(
    commit: &super::actions::CommitView<'_>,
    after: &super::artifacts::replay::State,
    original: Option<&facts::CommitEvidence<'_>>,
    builder: &mut Builder,
) {
    dispatch_commit_rules(commit, after, original, RULES, builder);
}

fn dispatch_commit_rules(
    commit: &super::actions::CommitView<'_>,
    after: &super::artifacts::replay::State,
    original: Option<&facts::CommitEvidence<'_>>,
    bindings: &[Binding],
    builder: &mut Builder,
) {
    if !builder.report.config().content {
        return;
    }
    let prepared = super::visit::typed::Prepared::with_cache(
        commit,
        builder.table_root.as_ref(),
        &builder.canonical,
    )
    .with_after(after)
    .with_original(original);
    let checks: Vec<_> = bindings
        .iter()
        .filter_map(|binding| {
            if let Check::Action(check) = binding.check {
                Some((binding.descriptor.id, check))
            } else {
                None
            }
        })
        .collect();
    let declarations: Vec<_> = bindings
        .iter()
        .filter_map(|binding| match binding.check {
            Check::Action(check) | Check::CommitVisitor(check) => {
                Some((binding.descriptor.id, check))
            }
            _ => None,
        })
        .collect();
    let queries = match super::visit::aggregate::PreparedQueries::new(&declarations, &prepared) {
        Ok(queries) => queries,
        Err(error) => {
            if let Some((id, _)) = declarations.first() {
                super::visit::aggregate::fail(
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
    super::visit::typed::dispatch_root_prepared(&checks, &prepared, builder, &queries);
    for binding in bindings {
        if let Check::CommitVisitor(check) = binding.check {
            super::visit::typed::dispatch_root_prepared(
                &[(binding.descriptor.id, check)],
                &prepared,
                builder,
                &queries,
            );
        }
    }
}

pub(super) fn dispatch(
    environment: &VersionEnvironment,
    commits: &[facts::CommitEvidence<'_>],
    artifacts: &[super::acquire::Artifact],
    decoded: &[super::artifacts::Decoded],
    directory_listing: Option<bool>,
    builder: &mut Builder,
) -> Option<super::artifacts::replay::State> {
    let prepared = super::metadata::prepare_actions(environment, commits);
    let originals = super::actions::originals(commits, &prepared.nodes);
    let metadata =
        builder.report.config().metadata.then(|| {
            super::metadata::MetadataFacts::new(environment, commits, prepared, &originals)
        });
    let graph = super::artifacts::history::Graph::new(environment, commits);
    let whole_history: Vec<_> = RULES
        .iter()
        .filter_map(|binding| match binding.check {
            Check::HistoryVisitor(check)
                if !check.incremental()
                    && builder.report.config().selects(binding.descriptor.group) =>
            {
                Some((binding.descriptor.id, check))
            }
            _ => None,
        })
        .collect();
    let mut history_queries = Vec::new();
    for group in super::artifacts::history::groups(&whole_history) {
        let settings = group[0].1.settings();
        if settings.validate(environment.version).is_err() {
            continue;
        }
        let scoped = graph.within(&settings.bounds, settings.sources);
        let declarations: Vec<_> = group
            .iter()
            .map(|(id, check)| {
                (
                    *id,
                    *check
                        as &dyn super::visit::typed::Finished<super::visit::history::HistoryRoot>,
                )
            })
            .collect();
        match super::visit::aggregate::PreparedQueries::new(&declarations, &scoped) {
            Ok(queries) => history_queries.push((settings.clone(), queries)),
            Err(error) => {
                super::visit::aggregate::fail(
                    &mut RuleRun {
                        builder,
                        id: group[0].0,
                        closed: false,
                    },
                    error,
                );
                return None;
            }
        }
    }
    for binding in RULES {
        let id = binding.descriptor.id;
        if !builder.report.config().selects(binding.descriptor.group) {
            continue;
        }
        let mut run = RuleRun {
            builder,
            id,
            closed: environment.enumeration_closed,
        };
        match binding.check {
            Check::BeforeAction(_)
            | Check::BeforeVisitor(_)
            | Check::Physical(_)
            | Check::CompactionVisitor(_)
            | Check::Compaction(_)
            | Check::ArtifactVisitor(_)
            | Check::CheckpointVisitor(_)
            | Check::CheckpointStateVisitor(_)
            | Check::HintVisitor(_)
            | Check::HintReferenceVisitor(_)
            | Check::CrcVisitor(_)
            | Check::CrcStateVisitor(_) => {
                // Artifact checks share a separate ordered cursor after commit callbacks.
                continue;
            }
            Check::Action(_) | Check::CommitVisitor(_) => continue,
            Check::Log(check) => {
                check(environment, commits, &mut run);
                run.finish_commit();
            }
            Check::MetadataVisitor(check) => {
                if let Some(facts) = &metadata {
                    super::visit::typed::dispatch_root::<super::visit::metadata::MetadataRoot>(
                        &[(id, check())],
                        facts,
                        run.builder,
                    );
                }
            }
            Check::HistoryVisitor(check) => {
                if check.incremental() {
                    continue;
                }
                if check
                    .settings()
                    .bounds
                    .resolve(environment.version)
                    .is_empty()
                {
                    super::artifacts::history::failed(
                        &[(id, check)],
                        "rule definition has reversed history bounds",
                        run.builder,
                    );
                    continue;
                }
                let scoped = graph.within(&check.settings().bounds, check.settings().sources);
                let Some((_, queries)) = history_queries
                    .iter()
                    .find(|(settings, _)| settings == check.settings())
                else {
                    super::artifacts::history::failed(
                        &[(id, check)],
                        "registered history queries were not prepared",
                        run.builder,
                    );
                    continue;
                };
                super::visit::typed::dispatch_root_prepared::<super::visit::history::HistoryRoot>(
                    &[(id, check as &dyn super::visit::typed::Finished<_>)],
                    &scoped,
                    run.builder,
                    queries,
                );
                run.finish_commit();
            }
            Check::Metadata(begin, check) => {
                if let Some(facts) = &metadata
                    && begin(facts, &mut run)
                {
                    check(facts, &mut run);
                }
                run.finish_commit();
            }
            Check::Implemented(check) => {
                check(environment, &mut run);
            }
            Check::Unimplemented(reason) => {
                let cause = run.builder.cause(Cause {
                    id: format!("unimplemented:{id}"),
                    message: reason.into(),
                    origins: Vec::new(),
                });
                run.builder.coverage(
                    id,
                    Subject::Commit,
                    Disposition::Unimplemented,
                    environment.enumeration_closed,
                    vec![cause.clone()],
                );
                run.builder.diagnostic(
                    id,
                    Subject::Commit,
                    DiagnosticKind::Blocked,
                    &[],
                    ("implemented checking semantics", reason),
                    vec![cause],
                );
            }
        }
    }
    super::artifacts::inspect(
        &originals,
        commits,
        artifacts,
        decoded,
        directory_listing,
        builder,
    )
}

pub(super) const INVENTORY_REVISION: &str = "delta-integrity-selected-14";
pub(super) const PROTOCOL_BASELINE: &str =
    "delta-io/delta@72b84d0d0ee4ff22ec9b05dcd33752de9b71adc9/PROTOCOL.md";
const DOCS: &str =
    "https://github.com/delta-io/delta/blob/72b84d0d0ee4ff22ec9b05dcd33752de9b71adc9/PROTOCOL.md";

#[derive(Clone, Copy)]
pub(super) enum Check {
    MetadataVisitor(
        fn() -> &'static dyn super::visit::typed::Finished<super::visit::metadata::MetadataRoot>,
    ),
    Physical(&'static dyn Finished<super::visit::physical::PhysicalRoot>),
    Action(&'static dyn super::visit::typed::Finished),
    CommitVisitor(&'static dyn Finished),
    BeforeAction(&'static dyn Finished),
    BeforeVisitor(&'static dyn Finished),
    HistoryVisitor(&'static dyn super::visit::history::Recipe),
    ArtifactVisitor(&'static dyn Finished<ArtifactRoot>),
    Compaction(
        fn(
            &super::artifacts::compaction::Compaction,
            &[super::artifacts::Decoded],
            &mut RuleRun<'_>,
        ),
    ),
    CompactionVisitor(&'static dyn Finished<super::visit::compactions::CompactionRoot>),
    CheckpointVisitor(&'static dyn Finished<CheckpointRoot>),
    CheckpointStateVisitor(&'static dyn Finished<CheckpointRoot>),
    HintVisitor(&'static dyn Finished<HintRoot>),
    HintReferenceVisitor(&'static dyn Finished<HintRoot>),
    CrcVisitor(&'static dyn Finished<CrcRoot>),
    CrcStateVisitor(&'static dyn Finished<CrcRoot>),
    Log(fn(&VersionEnvironment, &[facts::CommitEvidence<'_>], &mut RuleRun<'_>)),
    Metadata(
        fn(&super::metadata::MetadataFacts<'_>, &mut RuleRun<'_>) -> bool,
        fn(&super::metadata::MetadataFacts<'_>, &mut RuleRun<'_>),
    ),
    Implemented(fn(&VersionEnvironment, &mut RuleRun<'_>)),
    Unimplemented(&'static str),
}
const fn syntax_binding(
    id: &'static str,
    level: Severity,
    basis: Basis,
    check: fn(&VersionEnvironment, &[facts::CommitEvidence<'_>], &mut RuleRun<'_>),
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Log,
            severity: level,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Log(check),
    }
}
const fn history_binding(
    id: &'static str,
    check: fn(&VersionEnvironment, &[facts::CommitEvidence<'_>], &mut RuleRun<'_>),
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Log,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Log(check),
    }
}

const fn metadata_rule(
    id: &'static str,
    severity: Severity,
    basis: Basis,
    check: fn(&super::metadata::MetadataFacts<'_>, &mut RuleRun<'_>),
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Metadata,
            severity,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Metadata(super::metadata::begin, check),
    }
}

const fn historical_rule(
    id: &'static str,
    severity: Severity,
    basis: Basis,
    check: &'static dyn super::visit::history::Recipe,
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Metadata,
            severity,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::HistoryVisitor(check),
    }
}

struct Binding {
    descriptor: RuleDescriptor,
    check: Check,
}

const fn implemented(
    id: &'static str,
    group: Group,
    severity: Severity,
    basis: Basis,
    check: fn(&VersionEnvironment, &mut RuleRun<'_>),
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group,
            severity,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Implemented(check),
    }
}

const fn deferred(id: &'static str, group: Group, severity: Severity, basis: Basis) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group,
            severity,
            basis,
            documentation: DOCS,
            implemented: false,
        },
        check: Check::Unimplemented("known obligation is not migrated into the configurable core"),
    }
}

const fn unimplemented(id: &'static str, group: Group) -> Binding {
    deferred(id, group, Severity::Error, Basis::Protocol)
}

const fn artifact_binding(id: &'static str, check: Check) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Log,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check,
    }
}

const fn artifact_consistency_binding(id: &'static str, check: Check) -> Binding {
    let mut binding = artifact_binding(id, check);
    binding.descriptor.basis = Basis::Consistency;
    binding
}

const fn before_visitor_binding(id: &'static str, check: &'static dyn Finished) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::BeforeVisitor(check),
    }
}

const fn content_visitor_binding(
    id: &'static str,
    basis: Basis,
    check: &'static dyn Finished,
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Content,
            severity: Severity::Error,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::CommitVisitor(check),
    }
}

const fn stats_visitor_binding(id: &'static str, check: &'static dyn Finished) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::CommitVisitor(check),
    }
}

const fn physical_binding(
    id: &'static str,
    severity: Severity,
    basis: Basis,
    check: &'static dyn Finished<super::visit::physical::PhysicalRoot>,
) -> Binding {
    Binding {
        descriptor: RuleDescriptor {
            id,
            group: Group::Content,
            severity,
            basis,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Physical(check),
    }
}

static RULES: &[Binding] = &[
    stats_visitor_binding(
        "content.stats.tightness",
        &(super::stats::visitors::tightness as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation.merge",
        Basis::Consistency,
        &(super::content::merge as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation.restore",
        Basis::Consistency,
        &(super::content::restore as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.cdc.required",
        Basis::Protocol,
        &(super::content::cdc_required as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.operation.replace",
        &(super::content::replace as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation.write",
        Basis::Consistency,
        &(super::content::write as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation.optimize",
        Basis::Consistency,
        &(super::content::optimize as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.cdc.rearrangement",
        Basis::Consistency,
        &(super::content::cdc_rearrangement as fn() -> &'static dyn Finished),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.commitInfo.data-change",
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Action(
            &(super::content::data_change::commit_info_data_change
                as fn() -> &'static dyn super::visit::typed::Finished),
        ),
    },
    artifact_consistency_binding(
        "checkpoint.hint.reference",
        Check::HintReferenceVisitor(
            &(super::visit::artifacts::claims::hint_reference
                as fn() -> &'static dyn Finished<HintRoot>),
        ),
    ),
    artifact_consistency_binding(
        "crc.state",
        Check::CrcStateVisitor(
            &(super::visit::artifacts::claims::crc_state as fn() -> &'static dyn Finished<CrcRoot>),
        ),
    ),
    artifact_consistency_binding(
        "crc.histogram",
        Check::CrcStateVisitor(
            &(super::visit::artifacts::claims::crc_histogram
                as fn() -> &'static dyn Finished<CrcRoot>),
        ),
    ),
    artifact_consistency_binding(
        "crc.collections",
        Check::CrcStateVisitor(
            &(super::visit::artifacts::claims::crc_collections
                as fn() -> &'static dyn Finished<CrcRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.adds",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_adds
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.removes",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_removes
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.protocol",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_protocol
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.metadata",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_metadata
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.domains",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_domains
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.transactions",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_transactions
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_consistency_binding(
        "checkpoint.state.payload",
        Check::CheckpointStateVisitor(
            &(super::visit::artifacts::checkpoint::state_payload
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.hint.fields",
        Check::HintVisitor(
            &(super::visit::artifacts::claims::hint_fields
                as fn() -> &'static dyn Finished<HintRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.hint.checksum",
        Check::HintVisitor(
            &(super::visit::artifacts::claims::hint_checksum
                as fn() -> &'static dyn Finished<HintRoot>),
        ),
    ),
    artifact_binding(
        "crc.fields",
        Check::CrcVisitor(
            &(super::visit::artifacts::claims::crc_fields
                as fn() -> &'static dyn Finished<CrcRoot>),
        ),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "crc.optional",
            group: Group::Log,
            severity: Severity::Warning,
            basis: Basis::Recommendation,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::ArtifactVisitor(
            &(super::visit::artifacts::claims::optional
                as fn() -> &'static dyn Finished<ArtifactRoot>),
        ),
    },
    artifact_binding(
        "checkpoint.container",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::container
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.actions",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::actions
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.schema",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::schema
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.layout",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::layout
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.cardinality",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::cardinality
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.version",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::version as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.sidecar",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::sidecar
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.unique",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::unique
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.fields",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::fields
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    artifact_binding(
        "checkpoint.protocol",
        Check::CheckpointVisitor(
            &(super::visit::artifacts::checkpoint::protocol
                as fn() -> &'static dyn Finished<CheckpointRoot>),
        ),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.iceberg.schema",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::iceberg::schema),
    },
    historical_rule(
        "metadata.iceberg.nativeTransition",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::native_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.iceberg.nativeSchema",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::native::schema),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.iceberg.nativeFeatures",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::native::features),
    },
    historical_rule(
        "metadata.iceberg.nativeMapKey",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::native_map_keys
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.iceberg.nativePartitions",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::native_partitions
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.iceberg.compatTransition",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::compat_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.iceberg.ids",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::iceberg::ids),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.iceberg.widening",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::type_changes::iceberg),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.schema.typeChanges",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::type_changes::delta),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.schema.typeChangePath",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::type_changes::paths),
    },
    historical_rule(
        "metadata.schema.typeHistory",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::type_history
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.iceberg.partitions",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::iceberg_partitions
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.columnMapping.history",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::mapping_history
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.columnMapping.modeTransition",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::mapping_mode_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.timestamp.markers",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::timestamp_markers
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.protocol.upgrade",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::protocol_upgrade
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.protocol.drop",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::protocol_drop
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.default.transition",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::default_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.default.variant",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::annotations::variant_defaults),
    },
    historical_rule(
        "metadata.identity.history",
        Severity::Warning,
        Basis::Recommendation,
        &(super::metadata::historical::identity_history
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.domain.preimage",
        Severity::Warning,
        Basis::Recommendation,
        &(super::metadata::historical::domain_preimage
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.domain.predecessor",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::domain_predecessor
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.schema.evolution",
        Severity::Error,
        Basis::Consistency,
        &(super::metadata::historical::schema_evolution
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.protocol.fields",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::protocol_fields),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.protocol.version",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::protocol_version),
    },
    implemented(
        "log.commitInfo.presence",
        Group::Log,
        Severity::Warning,
        Basis::Recommendation,
        super::log::commit_info,
    ),
    syntax_binding(
        "LOG.ACTION",
        Severity::Error,
        Basis::Protocol,
        super::syntax::action,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "LOG.STRUCTURE",
            group: Group::Log,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Log(super::structure::check),
    },
    artifact_consistency_binding(
        "compaction.effects",
        Check::CompactionVisitor(
            &(super::visit::compactions::effects
                as fn() -> &'static dyn Finished<super::visit::compactions::CompactionRoot>),
        ),
    ),
    artifact_binding(
        "compaction.fields",
        Check::Compaction(super::artifacts::compaction::fields),
    ),
    artifact_binding(
        "LOG.ARTIFACT",
        Check::ArtifactVisitor(
            &(super::visit::artifacts::claims::evidence
                as fn() -> &'static dyn Finished<ArtifactRoot>),
        ),
    ),
    history_binding("LOG.BASELINE", super::log::baseline),
    syntax_binding(
        "LOG.DUPLICATE_KEY",
        Severity::Error,
        Basis::Consistency,
        super::syntax::duplicate_key,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "LOG.HISTORY",
            group: Group::Log,
            severity: Severity::Error,
            basis: Basis::Consistency,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::HistoryVisitor(
            &(super::log::history as fn() -> &'static dyn super::visit::history::Recipe),
        ),
    },
    syntax_binding(
        "LOG.JSON",
        Severity::Error,
        Basis::Protocol,
        super::syntax::json,
    ),
    syntax_binding(
        "LOG.UNKNOWN_FIELD",
        Severity::Warning,
        Basis::Recommendation,
        super::syntax::unknown_field,
    ),
    content_visitor_binding(
        "content.action.fields",
        Basis::Protocol,
        &(super::content::extended_fields as fn() -> &'static dyn Finished),
    ),
    unimplemented("content.action.maps", Group::Content),
    content_visitor_binding(
        "content.action.path",
        Basis::Protocol,
        &(super::content::paths as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.action.ranges",
        Basis::Protocol,
        &(super::content::ranges as fn() -> &'static dyn Finished),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.append-only",
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::BeforeAction(
            &(super::content::append_only::append_only as fn() -> &'static dyn Finished),
        ),
    },
    content_visitor_binding(
        "content.cdc.data-change",
        Basis::Protocol,
        &(super::content::cdc_data_change as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.cdc.feature",
        Basis::Protocol,
        &(super::content::cdc_feature as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.data-change",
        Basis::Protocol,
        &(super::content::data_change::data_change as fn() -> &'static dyn Finished),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.dv.feature",
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::Action(
            &(super::visit::dv::deletion_vectors
                as fn(&super::visit::typed::Prepared<'_>, &mut RuleRun<'_>)),
        ),
    },
    content_visitor_binding(
        "content.dv.fields",
        Basis::Protocol,
        &(super::visit::dv::fields as fn() -> &'static dyn Finished),
    ),
    physical_binding(
        "content.dv.bytes",
        Severity::Error,
        Basis::Protocol,
        &(super::visit::physical::bytes
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    physical_binding(
        "content.dv.cardinality",
        Severity::Error,
        Basis::Consistency,
        &(super::visit::physical::cardinality
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    physical_binding(
        "content.dv.bounds",
        Severity::Error,
        Basis::Consistency,
        &(super::visit::physical::bounds
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    deferred(
        "content.expectation.timestamp",
        Group::Content,
        Severity::Warning,
        Basis::Recommendation,
    ),
    unimplemented("content.file.creation-time", Group::Content),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.dv.creation",
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::BeforeAction(&(super::visit::dv::creation as fn() -> &'static dyn Finished)),
    },
    before_visitor_binding(
        "content.file.identity",
        &(super::content::lifecycle::identity as fn() -> &'static dyn Finished),
    ),
    physical_binding(
        "content.file.physical",
        Severity::Error,
        Basis::Consistency,
        &(super::visit::physical::files
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    physical_binding(
        "content.file.live",
        Severity::Error,
        Basis::Consistency,
        &(super::visit::physical::live
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    physical_binding(
        "content.file.missing",
        Severity::Warning,
        Basis::Recommendation,
        &(super::visit::physical::missing
            as fn(&super::visit::physical::PhysicalFrame<'_>, &mut RuleRun<'_>)),
    ),
    content_visitor_binding(
        "content.file.unique",
        Basis::Protocol,
        &(super::content::lifecycle::unique as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation",
        Basis::Consistency,
        &(super::content::context as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.operation.actions",
        &(super::content::delete_update as fn() -> &'static dyn Finished),
    ),
    content_visitor_binding(
        "content.operation.convention",
        Basis::Consistency,
        &(super::content::convention as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.partition.encoding",
        &(super::stats::visitors::partition_encoding as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.partition.schema",
        &(super::stats::visitors::partition_schema as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.row-tracking.fields",
        &(super::content::row_tracking::fields as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.row-tracking.overlap",
        &(super::content::row_tracking::overlap as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.row-tracking.fresh",
        &(super::content::row_tracking::fresh as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.row-tracking.high-water",
        &(super::content::row_tracking::high_water as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.row-tracking.preservation",
        &(super::content::row_tracking::preservation as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.row-tracking.ranges",
        &(super::content::row_tracking::ranges as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.row-tracking.required",
        &(super::content::row_tracking::required as fn() -> &'static dyn Finished),
    ),
    before_visitor_binding(
        "content.row-tracking.reservation",
        &(super::content::row_tracking::reservation as fn() -> &'static dyn Finished),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.row-tracking.suspended",
            group: Group::Content,
            severity: Severity::Warning,
            basis: Basis::Recommendation,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::BeforeVisitor(
            &(super::content::row_tracking::suspended as fn() -> &'static dyn Finished),
        ),
    },
    stats_visitor_binding(
        "content.stats.bounds",
        &(super::stats::visitors::bounds as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.stats.clustering",
        &(super::stats::visitors::clustering as fn() -> &'static dyn Finished),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "content.stats.counts",
            group: Group::Content,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::CommitVisitor(
            &(super::stats::visitors::record_count as fn() -> &'static dyn Finished),
        ),
    },
    stats_visitor_binding(
        "content.stats.fields",
        &(super::stats::visitors::fields as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.stats.json",
        &(super::stats::visitors::representation as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.stats.null-count",
        &(super::stats::visitors::null_counts as fn() -> &'static dyn Finished),
    ),
    deferred(
        "content.stats.presence",
        Group::Content,
        Severity::Warning,
        Basis::Recommendation,
    ),
    unimplemented("content.stats.required", Group::Content),
    stats_visitor_binding(
        "content.stats.schema",
        &(super::stats::visitors::schema_binding as fn() -> &'static dyn Finished),
    ),
    stats_visitor_binding(
        "content.stats.types",
        &(super::stats::visitors::types as fn() -> &'static dyn Finished),
    ),
    unimplemented("content.txn.fields", Group::Content),
    unimplemented("content.txn.unique", Group::Content),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.action.context",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::action_contracts::context),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.action.unique",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::action_contracts::unique),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.columnMapping.annotations",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::mapping::annotations),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.columnMapping.ids",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::mapping::ids),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.columnMapping.maxId",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::mapping::max_id),
    },
    historical_rule(
        "metadata.columnMapping.transition",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::mapping_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.commitInfo",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::commit_info
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.clustering",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_clustering),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.dependency",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_dependency),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.fields",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_fields),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.json",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_json),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.rowTracking",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_row_tracking),
    },
    historical_rule(
        "metadata.domain.transition",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::domain_transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.domain.unknown",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::domain_unknown),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.expression.coverage",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::expression_rules::coverage),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.expression.resolution",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::expression_rules::resolution),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.expression.syntax",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::expression_rules::syntax),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.expression.type",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::expression_rules::types),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.feature.classification",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::feature_classification),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.feature.coverage",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::feature_coverage),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.feature.dependencies",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::feature_dependencies),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.feature.unknown",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::feature_unknown),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.feature.use",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::feature_use),
    },
    metadata_rule(
        "metadata.fields",
        Severity::Error,
        Basis::Protocol,
        super::metadata::fields,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.format",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::action_contracts::format),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.id",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::action_contracts::id),
    },
    metadata_rule(
        "metadata.map",
        Severity::Error,
        Basis::Protocol,
        super::metadata::map,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.property.feature",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::property_feature),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.property.syntax",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::property_syntax),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.property.unknown",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::property_unknown),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.protocol.compatibility",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::protocol_compatibility),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.protocol.features",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::points::protocol_features),
    },
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.schema.annotations",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::annotations::schema),
    },
    metadata_rule(
        "metadata.schema.json",
        Severity::Error,
        Basis::Protocol,
        super::metadata::schema_json,
    ),
    metadata_rule(
        "metadata.schema.names",
        Severity::Error,
        Basis::Protocol,
        super::metadata::schema_names,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.schema.partitions",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::partitions::rule),
    },
    metadata_rule(
        "metadata.schema.serialization",
        Severity::Error,
        Basis::Protocol,
        super::metadata::schema_serialization,
    ),
    metadata_rule(
        "metadata.schema.type",
        Severity::Error,
        Basis::Protocol,
        super::metadata::schema_type,
    ),
    Binding {
        descriptor: RuleDescriptor {
            id: "metadata.state",
            group: Group::Metadata,
            severity: Severity::Error,
            basis: Basis::Protocol,
            documentation: DOCS,
            implemented: true,
        },
        check: Check::MetadataVisitor(super::metadata::action_contracts::state),
    },
    historical_rule(
        "metadata.timestamp.history",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::timestamp_history
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    historical_rule(
        "metadata.transition",
        Severity::Error,
        Basis::Protocol,
        &(super::metadata::historical::transition
            as fn() -> &'static dyn super::visit::history::Recipe),
    ),
    metadata_rule(
        "metadata.txn.fields",
        Severity::Error,
        Basis::Protocol,
        super::metadata::txn_fields,
    ),
];

pub(super) struct RuleRun<'a> {
    pub(super) builder: &'a mut Builder,
    pub(super) id: &'static str,
    pub(super) closed: bool,
}
impl RuleRun<'_> {
    pub(super) fn close_enumeration(&mut self) {
        self.closed = true;
    }

    pub(super) fn start_subject(&mut self, subject: Subject) {
        self.builder
            .coverage(self.id, subject, Disposition::Pending, false, Vec::new());
    }

    pub(super) fn finish_commit(&mut self) {
        let entries: Vec<_> = self
            .builder
            .report
            .coverage()
            .iter()
            .filter(|c| {
                c.rule == self.id
                    && !(c.subject == Subject::Commit && c.disposition == Disposition::Pending)
            })
            .collect();
        if entries
            .iter()
            .any(|c| c.disposition == Disposition::Pending)
        {
            return;
        }
        let disposition = if entries
            .iter()
            .any(|c| c.disposition == Disposition::Unimplemented)
        {
            Disposition::Unimplemented
        } else if entries
            .iter()
            .any(|c| c.disposition == Disposition::Blocked)
        {
            Disposition::Blocked
        } else if !entries.is_empty()
            && entries
                .iter()
                .all(|c| c.disposition == Disposition::Inapplicable)
        {
            Disposition::Inapplicable
        } else {
            Disposition::Evaluated
        };
        let closed = self.closed && entries.iter().all(|c| c.enumeration_closed);
        let causes = entries
            .iter()
            .flat_map(|c| c.causes.iter().cloned())
            .collect();
        self.builder
            .coverage(self.id, Subject::Commit, disposition, closed, causes);
    }

    pub(super) fn block(
        &mut self,
        subject: Subject,
        origins: &[Location],
        reason: impl Into<String>,
    ) {
        let reason = reason.into();
        let cause = self.builder.fact_cause(&subject, reason.clone(), origins);
        self.builder.coverage(
            self.id,
            subject.clone(),
            Disposition::Blocked,
            self.closed,
            vec![cause.clone()],
        );
        self.builder.diagnostic(
            self.id,
            subject,
            DiagnosticKind::Blocked,
            origins,
            ("usable unambiguous required fact", reason),
            vec![cause],
        );
    }
    pub(super) fn finish_subject(&mut self, subject: Subject, disposition: Disposition) {
        self.builder
            .coverage(self.id, subject, disposition, self.closed, Vec::new());
    }
    pub(super) fn violation(
        &mut self,
        subject: Subject,
        origins: &[Location],
        expected: &str,
        observed: String,
    ) {
        self.builder.diagnostic(
            self.id,
            subject,
            DiagnosticKind::Violation,
            origins,
            (expected, observed),
            Vec::new(),
        );
    }
}

#[cfg(test)]
mod aggregate_tests {
    use super::{Binding, Check, RULES, dispatch_commit_rules};
    use crate::lint::artifacts::replay;
    use crate::lint::visit::aggregate::observations::{self, Counts};
    use crate::lint::visit::typed::Finished;
    use crate::lint::visit::{self, canonical};
    use crate::lint::{Config, DiagnosticKind, RawCommit, actions, facts, metadata, report};
    use delta_kernel::KernelResult;
    use delta_kernel::delta_kernel_derive::{ToSchema, TryFromStructData};
    use delta_kernel::expressions::{Expression, col};
    use delta_kernel::plans::{Plan, PlanBuilder};
    use delta_kernel::schema::schema_ref;
    use std::sync::LazyLock;

    #[derive(ToSchema, TryFromStructData)]
    struct Count {
        count: i64,
    }
    #[derive(ToSchema, TryFromStructData)]
    struct Total {
        count: i64,
        total: Option<i64>,
    }

    fn input_values(input: PlanBuilder) -> KernelResult<PlanBuilder> {
        input.filter(col!("add").is_not_null())?.project(
            Expression::struct_from([col!("add.size")]),
            schema_ref! { not_null "value": LONG },
        )
    }

    fn count_query(input: PlanBuilder) -> KernelResult<Plan> {
        input_values(input)?
            .aggregate_ungrouped(|a| a.count_star())?
            .build()
    }

    fn total_query(input: PlanBuilder) -> KernelResult<Plan> {
        input_values(input)?
            .aggregate_ungrouped(|a| {
                a.count_star().aggregate_as(
                    delta_kernel::plans::ir::nodes::Agg::sum(
                        delta_kernel::expressions::column_name!("value"),
                    ),
                    "total",
                )
            })?
            .build()
    }

    fn counts() -> &'static dyn Finished {
        static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
            Box::new(
                visit::visit_commits()
                    .aggregate::<Count>(count_query)
                    .on_commit(|summary, _, d| {
                        assert_eq!(summary.count, 3);
                        d.evaluated_here();
                    })
                    .finish_commit(),
            )
        });
        CHECK.as_ref()
    }

    fn totals() -> &'static dyn Finished {
        static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
            Box::new(
                visit::visit_commits()
                    .aggregate::<Total>(total_query)
                    .on_commit(|summary, _, d| {
                        assert_eq!(summary.count, 3);
                        assert_eq!(summary.total, Some(6));
                        d.evaluated_here();
                    })
                    .finish_commit(),
            )
        });
        CHECK.as_ref()
    }

    fn binding(id: &str, check: &'static dyn Finished) -> Binding {
        Binding {
            descriptor: RULES
                .iter()
                .find(|binding| binding.descriptor.id == id)
                .unwrap()
                .descriptor
                .clone(),
            check: Check::CommitVisitor(check),
        }
    }

    fn run_raw(raw: &[RawCommit], bindings: &[Binding]) -> (crate::lint::Report, Counts) {
        let evidence = facts::prepare(raw, 0);
        let environment = evidence.commits[0].environment();
        let prepared = metadata::prepare_actions(&environment, &evidence.commits);
        let originals = actions::originals(&evidence.commits, &prepared.nodes);
        let original = &originals[0];
        let mut builder = report::Builder::new(
            0,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        );
        builder.sources = evidence.sources;
        builder.canonical = canonical::Cache::new(&original.actions);
        let mut state = replay::State::default();
        state.advance_original(
            original,
            (evidence.commits[0].sources.len() == 1).then(|| &evidence.commits[0].sources[0]),
        );
        let (_, counts) = observations::observe(|| {
            dispatch_commit_rules(
                &original.view(),
                &state,
                Some(&evidence.commits[0]),
                bindings,
                &mut builder,
            )
        });
        (builder.finish(), counts)
    }

    #[test]
    fn aggregate_registry_factories_share_input_execution_and_duplicate_computation() {
        // GIVEN: two real registry descriptors use different exact summaries of the same input.
        let bytes = b"{\"add\":{\"size\":1}}\n{\"add\":{\"size\":2}}\n{\"add\":{\"size\":3}}\n";
        let bindings = [
            binding(
                "content.data-change",
                &(counts as fn() -> &'static dyn Finished),
            ),
            binding(
                "content.cdc.rearrangement",
                &(totals as fn() -> &'static dyn Finished),
            ),
        ];
        // WHEN: the same production runner dispatches both factory proxies at their end positions.
        let (report, counts) = run_raw(&[RawCommit::new(0, bytes)], &bindings);
        // THEN: both independent typed summaries are correct, while COUNT is computed only once.
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| bindings.iter().any(|b| b.descriptor.id == d.rule)
                    && d.kind == DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        assert_eq!(counts.retained, 1);
        assert_eq!(counts.executed_aggregates, vec![2]);
        assert_eq!(counts.decodes, 2);
    }

    #[test]
    fn aggregate_fixed_public_registry_uses_shared_preparation_through_its_factory() {
        // GIVEN: the actual installed data-change factory sees one complete mixed source cohort.
        let bytes = b"{\"add\":{\"dataChange\":true}}\n{\"remove\":{\"dataChange\":false}}\n";
        // WHEN: the public API traverses the fixed complete production registry.
        let (result, counts) = observations::observe(|| {
            crate::lint::inspect_commits(
                &[RawCommit::new(0, bytes)],
                0,
                &Config {
                    metadata: false,
                    content: true,
                    warnings_as_errors: false,
                },
            )
        });
        let report = result.unwrap();
        // THEN: the real predicate runs once from prepared results, without a per-rule fallback.
        assert_eq!(
            report
                .findings()
                .iter()
                .filter(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
                .count(),
            1
        );
        assert_eq!(counts.retained, 2);
        assert_eq!(counts.executed_aggregates, vec![1, 3]);
        assert_eq!(counts.decodes, 2);
    }
}
