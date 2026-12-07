use std::sync::Arc;

use super::{Bounds, Sources};

use super::super::typed;
use super::super::typed::{CommitInfoProvider, Provider, TableConfigurationProvider};
use crate::lint::artifacts::replay;
use crate::lint::report::Builder;
use crate::lint::rules::RuleRun;
use crate::lint::{Config, Fact, RawCommit, actions, facts, metadata};

#[test]
fn finished_history_recipes_clone_isolated_locals_and_compare_exact_values() {
    // GIVEN: canonical add hooks retain branch-local values and current-only summaries.
    let raw = [
        RawCommit::new(
            0,
            concat!(
                "{\"commitInfo\":{\"dataChange\":false}}\n",
                "{\"add\":{\"path\":\"a\",\"size\":1,\"modificationTime\":0,",
                "\"partitionValues\":{},\"dataChange\":false}}\n",
            ),
        ),
        RawCommit::new(
            1,
            concat!(
                "{\"add\":{\"path\":\"b\",\"size\":2,\"modificationTime\":0,",
                "\"partitionValues\":{},\"dataChange\":false}}\n",
            ),
        ),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let check = super::visit_log_history(super::Bounds::SelectedFrom(0), super::Sources::ALL)
        .with_state(typed::commit_info())
        .with_local_state(Vec::<i64>::new)
        .on_add(|add, _, local, _| local.push(add.size()))
        .on_commit(|state, local, _| {
            local.push(if state.commit_info_data_change().is_some() {
                0
            } else {
                -1
            });
        })
        .starting_from_checkpoint()
        .starting_from_crc()
        .finish_history();
    let recipe: &dyn super::Recipe = &check;
    let mut prefix = recipe.initialize();
    let mut builder = Builder::new(1, &Config::default());
    let drive = |index: usize, local: &mut dyn std::any::Any, builder: &mut Builder| {
        let view = originals[index].view();
        let frame = typed::Prepared::new(&view, None);
        let mut run = RuleRun {
            builder,
            id: "LOG.HISTORY",
            closed: true,
        };
        let mut execution = recipe.start_commit(&frame, local).unwrap().unwrap();
        for action in view.actions {
            execution.action(&frame, action, &mut run);
        }
        execution.finish(&frame, &mut run);
    };

    // WHEN: equal forks receive the same original suffix through fresh frame providers.
    drive(0, prefix.as_mut(), &mut builder);
    let mut left = recipe.fork(prefix.as_ref()).unwrap();
    let mut right = recipe.fork(prefix.as_ref()).unwrap();
    drive(1, left.as_mut(), &mut builder);
    drive(1, right.as_mut(), &mut builder);

    // THEN: exact local equality converges without changing the prefix or sharing mutable scratch.
    assert!(recipe.equivalent(left.as_ref(), right.as_ref()));
    assert_eq!(prefix.downcast_ref::<Vec<i64>>().unwrap(), &[1, 0]);
    assert_eq!(left.downcast_ref::<Vec<i64>>().unwrap(), &[1, 0, 2, -1]);
    right.downcast_mut::<Vec<i64>>().unwrap().push(9);
    assert!(!recipe.equivalent(left.as_ref(), right.as_ref()));
    assert_eq!(left.downcast_ref::<Vec<i64>>().unwrap(), &[1, 0, 2, -1]);
}

#[test]
fn scoped_branch_witnesses_survive_every_diagnostic_path_and_restore_after_errors() {
    // GIVEN: real source observations provide both offending fields and branch decisions.
    let raw = [
        RawCommit::new(
            0,
            concat!(
                "{\"add\":{\"path\":\"a\",\"size\":-1,\"modificationTime\":0,",
                "\"partitionValues\":{},\"dataChange\":false}}\n",
            ),
        ),
        RawCommit::new(1, "{\"commitInfo\":{\"dataChange\":\"bad\"}}\n"),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let file = &originals[0].actions[0].node;
    let view = originals[1].view();
    let frame = typed::Prepared::new(&view, None);
    assert!(<typed::CommitInfoProvider as typed::Provider>::get(&frame).is_err());
    let outer = input.commits[0].sources[0].origins[0].clone();
    let inner = input.commits[1].sources[0].origins[0].clone();
    let mut builder = Builder::new(1, &Config::default());
    builder.sources.extend(input.sources.iter().cloned());

    // WHEN: field gaps, provider gaps and violations pass through nested witness scopes.
    let result = builder.with_history_origins(std::slice::from_ref(&outer), |builder| {
        {
            let mut run = RuleRun {
                builder,
                id: "LOG.HISTORY",
                closed: true,
            };
            let mut d = typed::Diagnostics::from_prepared(file, file, &mut run);
            d.gap("size", "inside-field");
        }
        builder.with_history_origins(std::slice::from_ref(&inner), |builder| {
            let mut run = RuleRun {
                builder,
                id: "LOG.HISTORY",
                closed: true,
            };
            <typed::CommitInfoProvider as typed::Provider>::block(
                &frame,
                &frame.claim,
                &mut run,
                "inside-provider".into(),
            );
            typed::Diagnostics::from_prepared(file, file, &mut run).violation(
                "size",
                "nonnegative size",
                "-1",
            );
        });
        let mut run = RuleRun {
            builder,
            id: "LOG.HISTORY",
            closed: true,
        };
        file.field("size").block(&mut run, "outer-after-inner");
        Err::<(), ()>(())
    });
    assert!(result.is_err());
    {
        let mut run = RuleRun {
            builder: &mut builder,
            id: "LOG.HISTORY",
            closed: true,
        };
        file.field("size").block(&mut run, "outside-after-error");
    }
    let report = builder.finish();

    // THEN: primary operands stay primary; every path retains its real witnesses without leaks.
    let finding = |name: &str| {
        report
            .findings()
            .iter()
            .find(|f| f.observed == name)
            .unwrap()
    };
    assert!(finding("inside-field").related.contains(&outer));
    assert!(finding("inside-provider").related.contains(&outer));
    assert!(finding("inside-provider").related.contains(&inner));
    let violation = finding("-1");
    assert_eq!(
        violation.primary.as_ref(),
        file.field("size").origins().first()
    );
    assert!(violation.related.contains(&outer) && violation.related.contains(&inner));
    assert!(finding("outer-after-inner").related.contains(&outer));
    assert!(!finding("outer-after-inner").related.contains(&inner));
    assert!(!finding("outside-after-error").related.contains(&outer));
    assert!(!finding("outside-after-error").related.contains(&inner));
    for diagnostic in report.findings().iter().filter(|f| f.rule == "LOG.HISTORY") {
        for origin in diagnostic.primary.iter().chain(&diagnostic.related) {
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|source| source.id == origin.source)
            );
        }
    }
}

#[test]
fn history_locals_survive_frames_without_retaining_current_commit_providers() {
    // GIVEN: the same finished hook pass sees a present then absent original summary.
    let raw = [
        RawCommit::new(0, "{\"commitInfo\":{\"dataChange\":false}}\n"),
        RawCommit::new(1, "{\"commitInfo\":{}}\n"),
    ];
    let facts = facts::prepare(&raw, 1);
    let env = facts.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &facts.commits);
    let originals = actions::originals(&facts.commits, &prepared.nodes);
    let check = super::super::visit_commits()
        .with_state(typed::commit_info())
        .with_local_state(Vec::<Option<bool>>::new)
        .on_commit(|state, local, _| local.push(state.commit_info_data_change()))
        .finish_commit();
    let mut local = Vec::new();
    let mut builder = Builder::new(1, &Config::default());

    // WHEN: history borrows one local across fresh, short-lived original-commit frames.
    for original in &originals {
        let view = original.view();
        let frame = typed::Prepared::new(&view, None);
        let mut run = RuleRun {
            builder: &mut builder,
            id: "LOG.HISTORY",
            closed: true,
        };
        let mut execution = check.start_with_local(&frame, &mut local);
        execution.finish(&frame, &mut run);
    }

    // THEN: the local accumulates both events while commitInfo does not leak across versions.
    assert_eq!(local, vec![Some(false), None]);
}

#[test]
fn forks_isolate_current_files_historical_emissions_and_gap_resets() {
    // GIVEN: real original preparation retains one add and a later replacement.
    let raw = [
        RawCommit::new(
            0,
            concat!(
                "{\"add\":{\"path\":\"a\",\"size\":1,\"modificationTime\":0,",
                "\"partitionValues\":{},\"dataChange\":false}}\n",
            ),
        ),
        RawCommit::new(
            1,
            concat!(
                "{\"remove\":{\"path\":\"a\",\"dataChange\":false}}\n",
                "{\"add\":{\"path\":\"b\",\"size\":2,\"modificationTime\":0,",
                "\"partitionValues\":{},\"dataChange\":false}}\n",
            ),
        ),
        RawCommit::new(2, "{\"commitInfo\":{}}\n"),
    ];
    let prepared = facts::prepare(&raw, 2);
    let environment = prepared.commits.last().unwrap().environment();
    let typed = metadata::prepare_actions(&environment, &prepared.commits);
    let originals = actions::originals(&prepared.commits, &typed.nodes);
    let mut prefix = replay::State::default();
    prefix.advance(&originals[0]);

    // WHEN: actual branch forks receive different suffixes, including a missing version.
    let mut left = prefix.clone();
    let mut right = prefix.clone();
    left.advance(&originals[1]);
    right.advance(&originals[2]);

    // THEN: current contents, historical witnesses and closure are isolated per branch.
    assert_eq!(prefix.files.len(), 1);
    assert_eq!(prefix.files.keys().next().unwrap().path, "a");
    assert!(matches!(prefix.last_add("b"), Fact::Absent { .. }));
    assert_eq!(left.files.keys().next().unwrap().path, "b");
    assert!(matches!(left.last_add("a"), Fact::Usable { .. }));
    assert!(matches!(left.last_add("b"), Fact::Usable { .. }));
    assert!(right.files.is_empty());
    assert!(!right.files_closed);
    assert!(matches!(right.last_add("a"), Fact::Unavailable { .. }));
    assert!(prefix.files_closed && left.files_closed);
}

#[test]
fn no_op_suffix_keeps_forked_keyed_storage_shared_until_an_actual_write() {
    // GIVEN: an existing original state is forked at a real alternative edge.
    let raw = [
        RawCommit::new(
            0,
            concat!(
                "{\"txn\":{\"appId\":\"app\",\"version\":1}}\n",
                "{\"domainMetadata\":{\"domain\":\"user\",\"configuration\":\"a\",",
                "\"removed\":false}}\n",
            ),
        ),
        RawCommit::new(1, "{\"commitInfo\":{}}\n"),
        RawCommit::new(
            2,
            concat!(
                "{\"txn\":{\"appId\":\"app\",\"version\":2}}\n",
                "{\"domainMetadata\":{\"domain\":\"user\",\"configuration\":\"b\",",
                "\"removed\":false}}\n",
            ),
        ),
    ];
    let facts = facts::prepare(&raw, 2);
    let env = facts.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &facts.commits);
    let originals = actions::originals(&facts.commits, &prepared.nodes);
    let mut prefix = replay::State::default();
    prefix.advance(&originals[0]);
    let mut fork = prefix.clone();

    // WHEN: the fork first observes a no-op and then changes the two keyed populations.
    fork.advance(&originals[1]);
    assert!(Arc::ptr_eq(&prefix.files, &fork.files));
    assert!(Arc::ptr_eq(&prefix.removes, &fork.removes));
    assert!(Arc::ptr_eq(&prefix.domains, &fork.domains));
    assert!(Arc::ptr_eq(&prefix.txns, &fork.txns));
    fork.advance(&originals[2]);

    // THEN: only writes split storage, and the other branch retains its original values.
    assert!(!Arc::ptr_eq(&prefix.domains, &fork.domains));
    assert!(!Arc::ptr_eq(&prefix.txns, &fork.txns));
    assert_eq!(prefix.txns["app"].field("version").integer(), Some(1));
    assert_eq!(fork.txns["app"].field("version").integer(), Some(2));
    assert_eq!(
        prefix.domains["user"].field("configuration").string(),
        Some("a")
    );
    assert_eq!(
        fork.domains["user"].field("configuration").string(),
        Some("b")
    );
}

#[test]
fn provider_equivalence_requires_ready_actual_configuration_identity_and_current_claims() {
    // GIVEN: actual frames vary configuration values, identities, current claims and table roots.
    let original = provider_commit(false, false, "memory:///original.json");
    let same = provider_commit(false, false, "memory:///original.json");
    let changed = provider_commit(true, true, "memory:///original.json");
    let other_source = provider_commit(false, false, "memory:///other.json");
    let a = original.view();
    let b = same.view();
    let c = changed.view();
    let e = other_source.view();
    let root = url::Url::parse("memory:///table/").unwrap();
    let other_root = url::Url::parse("memory:///other-table/").unwrap();
    let a = typed::Prepared::new(&a, Some(&root));
    let b = typed::Prepared::new(&b, Some(&root));
    let c = typed::Prepared::new(&c, Some(&root));
    let e = typed::Prepared::new(&e, Some(&root));
    // WHEN: each provider compares the declared qualified frame dependencies.
    assert!(a.configuration.is_ok(), "{:?}", a.configuration);
    // THEN: only ready matching dependencies prove equality; unfamiliar dependencies refuse it.
    assert!(TableConfigurationProvider::history_equivalent(&a, &b));
    assert!(CommitInfoProvider::history_equivalent(&a, &b));
    assert!(!TableConfigurationProvider::history_equivalent(&a, &c));
    assert!(!CommitInfoProvider::history_equivalent(&a, &c));
    assert!(!TableConfigurationProvider::history_equivalent(&a, &e));
    let view = original.view();
    let wrong_url = typed::Prepared::new(&view, Some(&other_root));
    let unavailable = typed::Prepared::new(&view, None);
    assert!(!TableConfigurationProvider::history_equivalent(
        &a, &wrong_url
    ));
    assert!(!TableConfigurationProvider::history_equivalent(
        &unavailable,
        &unavailable
    ));
    assert!(<() as Provider>::history_equivalent(
        &unavailable,
        &unavailable
    ));
    assert!(
        <(TableConfigurationProvider, CommitInfoProvider) as Provider>::history_equivalent(&a, &b)
    );
    assert!(
        !<(TableConfigurationProvider, CommitInfoProvider) as Provider>::history_equivalent(&a, &c)
    );

    // A ready value alone never opts an unfamiliar dependency into equivalence.
    struct UnknownHistory;
    impl Provider for UnknownHistory {
        type Value<'a> = ();
        fn get(_: &typed::Prepared<'_>) -> Result<(), String> {
            Ok(())
        }
    }
    assert!(!UnknownHistory::history_equivalent(&a, &a));
    assert!(!<((), UnknownHistory) as Provider>::history_equivalent(
        &a, &a
    ));
}

fn provider_commit(append_only: bool, claim: bool, source: &str) -> actions::Commit {
    let mut raw = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n{}\n{}\n",
            serde_json::json!({"metaData":{"id":"history-config","format":{
            "provider":"parquet","options":{}},"schemaString":
            "{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],
            "configuration":{"delta.appendOnly":append_only.to_string()}}}),
            serde_json::json!({"commitInfo":{"dataChange":claim}}),
        ),
    );
    raw.source = source.to_owned();
    let raw = [raw];
    let inputs = facts::prepare(&raw, 0);
    let env = inputs.commits[0].environment();
    let prepared = metadata::prepare_actions(&env, &inputs.commits);
    actions::originals(&inputs.commits, &prepared.nodes).remove(0)
}

#[test]
fn review_nested_history_scope_keeps_order_and_restores_after_result() {
    // GIVEN: three distinct actual parents supply ordered outer and inner witness scopes.
    let raw = [
        RawCommit::new(0, ""),
        RawCommit::new(1, ""),
        RawCommit::new(2, ""),
    ];
    let input = facts::prepare(&raw, 2);
    let origins: Vec<_> = input
        .commits
        .iter()
        .map(|commit| commit.sources[0].origins[0].clone())
        .collect();
    let mut builder = Builder::new(2, &Config::default());
    let mut cause = String::new();

    // WHEN: the nested scope returns an error, followed by a cause in the restored outer scope.
    let result = builder.with_history_origins(&origins[..2], |builder| {
        let result = builder.with_history_origins(&origins[2..], |builder| {
            cause = builder.fact_cause(&crate::lint::Subject::Commit, "ordered-inner".into(), &[]);
            Err::<(), ()>(())
        });
        builder.fact_cause(&crate::lint::Subject::Commit, "restored-outer".into(), &[]);
        result
    });
    assert!(result.is_err());
    builder.fact_cause(&crate::lint::Subject::Commit, "restored-empty".into(), &[]);
    let report = builder.finish();

    // THEN: the exact first-observed order is outer then inner and both scopes are restored.
    assert_eq!(
        report
            .causes()
            .iter()
            .find(|c| c.id == cause)
            .unwrap()
            .origins,
        origins
    );
    assert_eq!(
        report
            .causes()
            .iter()
            .find(|c| c.message == "restored-outer")
            .unwrap()
            .origins,
        origins[..2]
    );
    assert!(
        report
            .causes()
            .iter()
            .find(|c| c.message == "restored-empty")
            .unwrap()
            .origins
            .is_empty()
    );
}

struct ReviewContext;
impl typed::Provider for ReviewContext {
    type Value<'a> = &'static str;
    fn get(frame: &typed::Prepared<'_>) -> Result<&'static str, String> {
        frame
            .commit
            .metadata
            .origins()
            .first()
            .map(|origin| {
                if origin.source.source.ends_with("/c.json") {
                    "unproved-c"
                } else {
                    "known-ab"
                }
            })
            .ok_or_else(|| "actual metadata source is unavailable".into())
    }
    fn history_equivalent(left: &typed::Prepared<'_>, right: &typed::Prepared<'_>) -> bool {
        matches!(
            (Self::get(left), Self::get(right)),
            (Ok("known-ab"), Ok("known-ab"))
        )
    }
}
struct ReviewUnproved;
impl typed::Provider for ReviewUnproved {
    type Value<'a> = ();
    fn get(_: &typed::Prepared<'_>) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn review_disjoint_membership_keeps_its_actual_metadata_context() {
    // GIVEN: three actual P&M source roots agree on payload but C has no provider equality proof.
    let pm = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"same-root\",\"format\":{\"provider\":\"parquet\",",
        "\"options\":{}},\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],\"configuration\":{}}}\n",
    );
    let mut raw = vec![RawCommit::new(0, pm)];
    for source in ["a", "b", "c"] {
        let mut commit = RawCommit::new(1, pm);
        commit.source = format!("memory:///context/{source}.json");
        raw.push(commit);
    }
    raw.push(RawCommit::new(
        2,
        concat!(
            "{\"add\":{\"path\":\"negative\",\"size\":-1,\"modificationTime\":0,",
            "\"partitionValues\":{},\"dataChange\":false}}\n",
        ),
    ));
    let input = facts::prepare(&raw, 2);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let context =
        super::visit_log_history(super::Bounds::SelectedFrom(0), super::Sources::ORIGINALS)
            .with_state(ReviewContext)
            .with_local_state(|| ())
            .on_add(|add, state, _, d| {
                if add.size() < 0 {
                    d.violation_here("own actual metadata context", state.value);
                }
            })
            .finish_history();
    let companion =
        super::visit_log_history(super::Bounds::SelectedFrom(0), super::Sources::ORIGINALS)
            .with_state(ReviewUnproved)
            .with_local_state(|| ())
            .on_add(|_, _, _, _| {})
            .finish_history();
    let checks: &[(&str, &dyn super::Recipe)] =
        &[("LOG.HISTORY", &context), ("LOG.BASELINE", &companion)];
    let mut histories = [crate::lint::artifacts::history::Scheduler::new(checks, 2).unwrap()];
    let mut builder = Builder::new(2, &Config::default());
    builder.sources.extend(input.sources.iter().cloned());

    // WHEN: A/B share one rule slot while the companion keeps B's branch and C stays unproved.
    crate::lint::artifacts::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    let report = builder.finish();

    // THEN: C's remaining execution receives C's context, never a vacant slot on B's state.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "own actual metadata context")
        .collect();
    assert_eq!(findings.len(), 2, "{}", report.to_text());
    let c = findings
        .iter()
        .find(|finding| finding.observed == "unproved-c")
        .unwrap();
    assert!(
        c.related
            .iter()
            .any(|origin| origin.source.source.ends_with("/c.json"))
    );
    assert_eq!(
        findings
            .iter()
            .filter(|finding| finding.observed == "known-ab")
            .count(),
        1
    );
}

#[derive(
    delta_kernel::delta_kernel_derive::ToSchema,
    delta_kernel::delta_kernel_derive::TryFromStructData,
)]
struct SourceCount {
    count: i64,
}

#[derive(
    delta_kernel::delta_kernel_derive::ToSchema,
    delta_kernel::delta_kernel_derive::TryFromStructData,
)]
struct SourceMinimum {
    count: i64,
    minimum: Option<i64>,
}

fn all_sources(
    input: delta_kernel::plans::PlanBuilder,
) -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
    input.aggregate_ungrouped(|a| a.count_star())?.build()
}

fn source_minimum(
    input: delta_kernel::plans::PlanBuilder,
) -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
    input
        .aggregate_ungrouped(|a| {
            a.count_star().aggregate_as(
                delta_kernel::plans::ir::nodes::Agg::min(delta_kernel::expressions::column_name!(
                    "version"
                )),
                "minimum",
            )
        })?
        .build()
}

fn counted_history() -> &'static dyn super::Recipe {
    static CHECK: std::sync::LazyLock<Box<dyn super::Recipe + Send>> =
        std::sync::LazyLock::new(|| {
            Box::new(
                super::visit_log_history(super::Bounds::Versions(1..=2), super::Sources::ORIGINALS)
                    .aggregate::<SourceCount>(all_sources)
                    .assert_expr(
                        delta_kernel::expressions::col!("count")
                            .eq(delta_kernel::expressions::lit(3_i64)),
                        "three actual bounded sources",
                    ),
            )
        });
    CHECK.as_ref()
}

fn minimum_history() -> &'static dyn super::Recipe {
    static CHECK: std::sync::LazyLock<Box<dyn super::Recipe + Send>> =
        std::sync::LazyLock::new(|| {
            Box::new(
                super::visit_log_history(super::Bounds::Versions(1..=2), super::Sources::ORIGINALS)
                    .with_state(super::OriginalHistory)
                    .aggregate::<SourceMinimum>(source_minimum)
                    .on_history(|summary, state, diagnostics| {
                        assert_eq!(summary.count, 3);
                        assert_eq!(summary.minimum, Some(1));
                        assert!(!state.original_origins(1).is_empty());
                        diagnostics.evaluated_here();
                    })
                    .finish_history(),
            )
        });
    CHECK.as_ref()
}

#[test]
fn aggregate_history_recipe_proxies_fuse_only_the_actual_bounded_source_population() {
    // GIVEN: three bounded sources and actual outer versions excluded from these bounds.
    let raw = [
        RawCommit::new(0, b"{\"commitInfo\":{}}\n"),
        RawCommit::new(1, b"{\"commitInfo\":{}}\n"),
        RawCommit::new(1, b"{\"commitInfo\":{}}\n"),
        RawCommit::new(2, b"{\"commitInfo\":{}}\n"),
        RawCommit::new(3, b"{\"commitInfo\":{}}\n"),
    ];
    let evidence = facts::prepare(&raw, 3);
    let environment = evidence.commits.last().unwrap().environment();
    let graph = crate::lint::artifacts::history::Graph::new(&environment, &evidence.commits);
    let scoped = graph.within(&super::Bounds::Versions(1..=2), super::Sources::ORIGINALS);
    let factories: [fn() -> &'static dyn super::Recipe; 2] = [counted_history, minimum_history];
    let checks: &[(&str, &dyn typed::Finished<super::HistoryRoot>)] = &[
        ("LOG.HISTORY", &factories[0]),
        ("LOG.BASELINE", &factories[1]),
    ];
    let mut builder = Builder::new(3, &Config::default());
    builder.sources.extend(evidence.sources.iter().cloned());
    // WHEN: actual Recipe factory proxies pass through the same shared root dispatcher.
    let (_, counts) = crate::lint::visit::aggregate::observations::observe(|| {
        typed::dispatch_root::<super::HistoryRoot>(checks, &scoped, &mut builder);
    });
    let report = builder.finish();
    // THEN: source counts exclude outer versions and reconstructed paths.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.HISTORY"
                && finding.kind == crate::lint::DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![2]);
    assert_eq!(counts.decodes, 2);
}

#[rstest::rstest]
#[case::missing_tail(Bounds::Versions(0..=2), Sources::ORIGINALS)]
#[case::originals_unselected(Bounds::Selected, Sources {
    originals: false, ..Sources::ALL
})]
fn aggregate_history_incomplete_scope_never_certifies_count_zero(
    #[case] bounds: Bounds,
    #[case] sources: Sources,
) {
    // GIVEN: one observed source and either an unavailable endpoint or unselected originals.
    let raw = [RawCommit::new(0, b"{\"commitInfo\":{}}\n")];
    let evidence = facts::prepare(&raw, 0);
    let environment = evidence.commits[0].environment();
    let graph = crate::lint::artifacts::history::Graph::new(&environment, &evidence.commits);
    let scoped = graph.within(&bounds, sources);
    let check = super::visit_log_history(bounds, sources)
        .aggregate::<SourceCount>(all_sources)
        .assert_expr(
            delta_kernel::expressions::Predicate::FALSE,
            "must not execute unknown input",
        );
    let mut builder = Builder::new(0, &Config::default());
    // WHEN: the explicit history adapter qualifies its entire visitor scope before retention.
    let (_, counts) = crate::lint::visit::aggregate::observations::observe(|| {
        typed::dispatch_root::<super::HistoryRoot>(
            &[("LOG.HISTORY", &check)],
            &scoped,
            &mut builder,
        );
    });
    let report = builder.finish();
    // THEN: no synthetic empty aggregate or terminal corruption claim replaces missing originals.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.HISTORY"
                && finding.kind == crate::lint::DiagnosticKind::Violation)
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|coverage| coverage.rule == "LOG.HISTORY"
                && coverage.disposition == crate::lint::Disposition::Blocked)
    );
    assert_eq!(
        counts,
        crate::lint::visit::aggregate::observations::Counts::default()
    );
}

#[test]
fn aggregate_history_callback_receives_the_declared_count_field() {
    // GIVEN: one real version in an explicitly complete whole-graph history scope.
    let raw = [RawCommit::new(0, b"{\"commitInfo\":{}}\n")];
    let evidence = facts::prepare(&raw, 0);
    let environment = evidence.commits[0].environment();
    let graph = crate::lint::artifacts::history::Graph::new(&environment, &evidence.commits);
    let check = super::visit_log_history(super::Bounds::Selected, super::Sources::ORIGINALS)
        .aggregate::<SourceCount>(all_sources)
        .on_history(|summary, _, d| {
            assert_eq!(summary.count, 1);
            d.evaluated_here();
        })
        .finish_history();
    let mut builder = Builder::new(0, &Config::default());
    // WHEN: the finished history callback uses the shared aggregate dispatcher.
    typed::dispatch_root::<super::HistoryRoot>(&[("LOG.HISTORY", &check)], &graph, &mut builder);
    // THEN: the typed field is assessed, rather than merely receiving a schema-only decode.
    assert!(
        builder
            .finish()
            .coverage()
            .iter()
            .any(|coverage| coverage.rule == "LOG.HISTORY"
                && coverage.disposition == crate::lint::Disposition::Evaluated)
    );
}
