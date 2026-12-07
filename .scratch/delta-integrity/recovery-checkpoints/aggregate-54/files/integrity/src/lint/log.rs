//! Source-history and optional provenance requirements over original log observations.

use std::sync::LazyLock;

use delta_kernel::KernelResult;
use delta_kernel::delta_kernel_derive::{ToSchema, TryFromStructData};
use delta_kernel::expressions::column_name;
use delta_kernel::plans::ir::nodes::Agg;
use delta_kernel::plans::{Plan, PlanBuilder};

use super::facts;
use super::rules::RuleRun;
use super::{DiagnosticKind, Disposition, Location, Subject, VersionEnvironment};
use crate::lint::visit::history::{
    Bounds, HistoryRoot, OriginalHistory, Recipe, Sources, visit_log_history,
};
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn baseline(
    env: &VersionEnvironment,
    commits: &[facts::CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
) {
    check_history(env, commits, run, |commit, origins, run| {
        if !commit.enumeration_closed {
            run.block(
                Subject::Commit,
                origins,
                format!(
                    "original state-changing actions cannot be fully classified at version {}",
                    commit.version
                ),
            );
        }
    });
}

pub(super) fn commit_info(env: &VersionEnvironment, run: &mut RuleRun<'_>) {
    commit_info_presence(
        env.actions.iter().any(|action| action.name == "commitInfo"),
        env.enumeration_closed,
        &env.origins,
        run,
    );
}

pub(super) fn commit_info_presence(
    present: bool,
    enumeration_closed: bool,
    origins: &[Location],
    run: &mut RuleRun<'_>,
) {
    if present {
        run.closed = true;
        run.finish_commit();
        return;
    }
    if !enumeration_closed {
        run.block(
            Subject::Commit,
            origins,
            "commitInfo absence cannot be established from open action enumeration",
        );
        run.finish_commit();
        return;
    }
    run.builder.diagnostic(
        run.id,
        Subject::Commit,
        DiagnosticKind::Advice,
        origins,
        (
            "optional commitInfo provenance recommended",
            "commitInfo is absent",
        ),
        Vec::new(),
    );
    run.finish_commit();
}

/// Requires one independently observed original source at every requested history version.
pub(in crate::lint) fn history() -> &'static dyn Recipe {
    static CHECK: LazyLock<Box<dyn Recipe + Send>> = LazyLock::new(|| {
        let mut pass = visit_log_history(Bounds::SelectedFrom(0), Sources::ORIGINALS)
            .with_state(OriginalHistory)
            .aggregate::<OriginalSources>(source_counts)
            .on_history(check_original_sources)
            .finish_history();
        pass.check.partial = Some(|state, _, diagnostics| state.require_originals(diagnostics));
        pass.check.order = Some(|left, right| left.version.cmp(&right.version));
        Box::new(pass)
    });
    CHECK.as_ref()
}

fn check_history(
    env: &VersionEnvironment,
    commits: &[facts::CommitEvidence<'_>],
    run: &mut RuleRun<'_>,
    check: fn(&facts::CommitEvidence<'_>, &[Location], &mut RuleRun<'_>),
) {
    let mut expected = Some(0);
    for commit in commits {
        let origins: Vec<_> = commit
            .sources
            .iter()
            .flat_map(|s| s.origins.clone())
            .collect();
        if expected != Some(commit.version) {
            run.block(
                Subject::Commit,
                &origins,
                format!(
                    "missing original history before version {} (next expected {expected:?})",
                    commit.version
                ),
            );
        }
        check(commit, &origins, run);
        expected = commit.version.checked_add(1);
    }
    if commits.last().is_none_or(|c| c.version != env.version) {
        run.block(
            Subject::Commit,
            &env.origins,
            "selected history endpoint unavailable",
        );
    }
    run.finish_subject(Subject::Commit, Disposition::Evaluated);
}

#[derive(ToSchema, TryFromStructData)]
struct OriginalSources {
    version: i64,
    sources_count: i64,
}

fn source_counts(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .aggregate_by([column_name!("version")], |a| {
            a.aggregate_as(Agg::count_star(), "sourcesCount")
        })?
        .build()
}

fn check_original_sources(
    summary: &OriginalSources,
    state: &State<'_, OriginalHistory, HistoryRoot>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    let Ok(version) = u64::try_from(summary.version) else {
        diagnostics
            .definition_error("original-source aggregate returned a negative version".into());
        return;
    };
    if summary.sources_count != 1 {
        diagnostics.with_origins(&state.original_origins(version), |diagnostics| {
            diagnostics.gap_here(&format!("multiple original sources for version {version}"));
        });
    }
}
