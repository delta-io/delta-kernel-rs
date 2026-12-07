use std::io::Cursor;

use delta_kernel::actions::{Add, Remove, get_all_actions_schema};
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use url::Url;

use delta_kernel::arrow::array::{ArrayRef, Int64Array, StructArray};
use delta_kernel::arrow::datatypes::Field;
use delta_kernel::expressions::Expression;
use rstest::rstest;

use super::*;
use crate::lint::actions::Action;
use crate::lint::metadata::Node;
use crate::lint::report::Builder;
use crate::lint::{Config, DiagnosticKind};

#[test]
fn commit_hooks_share_non_clone_scratch_and_finish_once() {
    struct Scratch {
        adds: usize,
        removes: usize,
    }
    // GIVEN: one original commit contains both canonical file-action kinds.
    with_prepared(complete_commit(), 0, None, |prepared| {
        let check = visit_commits()
            .with_state(typed::commit_info())
            .with_local_state(|| Scratch {
                adds: 0,
                removes: 0,
            })
            .on_add(|_: &Add, _, local, _| local.adds += 1)
            .on_remove(|_: &Remove, _, local, _| local.removes += 1)
            .on_commit(|state, local, diagnostics| {
                assert_eq!((local.adds, local.removes), (1, 1));
                assert_eq!(state.commit_info_data_change(), None);
                diagnostics.violation_here("hook relationship", "both action kinds");
            })
            .finish_commit();
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        let mut run = RuleRun {
            builder: &mut builder,
            id: "content.commitInfo.data-change",
            closed: true,
        };
        // WHEN: a finished pass executes through the same infrastructure as registered checks.
        typed::Finished::check(&check, prepared, &mut run);
        run.finish_commit();
        // THEN: the single end hook observes both updates without cloning rule scratch.
        assert_eq!(
            builder
                .finish()
                .findings()
                .iter()
                .filter(|f| f.rule == "content.commitInfo.data-change")
                .count(),
            1
        );
    });
}

#[rstest]
#[case::constant_false(Predicate::FALSE, DiagnosticKind::Violation)]
#[case::null(Predicate::NULL, DiagnosticKind::Blocked)]
#[case::unsupported(
    Predicate::from_expr(Expression::unknown("unavailable")),
    DiagnosticKind::Blocked
)]
#[case::nested(col!("unavailable.child").ge(lit(0_i64)), DiagnosticKind::Blocked)]
fn expressions_without_a_range_inspection_equivalent_retain_the_action_origin(
    #[case] predicate: Predicate,
    #[case] kind: DiagnosticKind,
) {
    // GIVEN: a finished author assertion over one real logical Arrow action observation.
    let array: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("size", DataType::Int64, false)),
        Arc::new(Int64Array::from(vec![1])) as ArrayRef,
    )]));
    let origin = crate::lint::structure::native_evidence(0, 0, 0).origin;
    let node = Node::from_arrow(array, 0, origin.clone()).unwrap();
    let actions = [Action {
        name: "add".into(),
        node: node.clone(),
    }];
    let commit = CommitView {
        version: 0,
        actions: &actions,
        protocol: &node,
        metadata: &node,
        closed: true,
    };
    let assertion = visit_commits().assert_add_expr(predicate, "author requirement");
    let mut builder = Builder::new(
        0,
        &Config {
            metadata: false,
            content: true,
            warnings_as_errors: false,
        },
    );
    // WHEN: infrastructure evaluates the finished expression with the normal diagnostic path.
    let mut run = RuleRun {
        builder: &mut builder,
        id: "content.action.ranges",
        closed: true,
    };
    assertion.check(&commit, &mut run);
    run.finish_commit();
    let report = builder.finish();
    // THEN: false is located corruption; NULL and unsupported semantics are located gaps.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.action.ranges")
        .unwrap();
    assert_eq!(finding.kind, kind, "{}", report.to_text());
    assert_eq!(finding.primary.as_ref(), Some(&origin));
    if kind == DiagnosticKind::Violation {
        assert!(finding.observed.contains("predicate = false"));
    }
}

#[test]
fn typed_author_terminal_receives_canonical_add_and_installed_configuration() {
    fn requirement(
        _: &Add,
        _: &super::typed::State<'_, super::typed::TableConfigurationProvider>,
        _: &mut super::typed::Diagnostics<'_, '_>,
    ) {
    }
    let _finished = visit_commits()
        .with_state(super::typed::table_configuration())
        .assert_add(requirement);
}

fn with_prepared(
    input: &str,
    version: u64,
    root: Option<&Url>,
    check: impl FnOnce(&typed::Prepared<'_>),
) {
    let raw = [crate::lint::RawCommit::new(version, input)];
    let facts = crate::lint::facts::prepare(&raw, version);
    let commit = facts.commits.last().unwrap();
    let env = commit.environment();
    let typed = crate::lint::metadata::prepare_actions(&env, &facts.commits);
    let originals = crate::lint::actions::originals(&facts.commits, &typed.nodes);
    let view = originals.last().unwrap().view();
    check(&typed::Prepared::new(&view, root));
}

fn complete_commit() -> &'static str {
    concat!(
        r#"{"add":{"path":"a","size":-5,"partitionValues":{"p":null},"#,
        r#""modificationTime":-7,"dataChange":false,"tags":{"null":null,"value":"v"}}}"#,
        "\n",
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":{"id":"typed","format":{"provider":"parquet","options":{}},"#,
        r#""schemaString":"{\"type\":\"struct\",\"fields\":[]}","#,
        r#""partitionColumns":[],"configuration":{}}}"#,
        "\n",
        r#"{"remove":{"path":"a","dataChange":false,"size":-11,"tags":{"key":"v"}}}"#,
        "\n",
    )
}

#[test]
fn canonical_callbacks_share_inputs_retain_negatives_and_use_actual_configuration_version() {
    // GIVEN: constructible canonical actions, including negatives and a null partition value.
    let table = tempfile::tempdir().unwrap();
    let root = Url::from_directory_path(table.path()).unwrap();
    with_prepared(complete_commit(), 7, Some(&root), |prepared| {
        let add = prepared.adds.values().next().unwrap().as_ref().unwrap();
        let configuration = prepared.configuration.as_ref().unwrap();
        assert_eq!(add.size(), -5);
        assert_eq!(add.modification_time(), -7);
        assert!(add.partition_values().is_empty());
        assert_eq!(add.tags.as_ref().unwrap().get("null"), Some(&None));
        let original = prepared
            .commit
            .actions
            .iter()
            .find(|a| a.name == "add")
            .unwrap();
        assert!(original.node.field("partitionValues").field("p").null());
        let requirement = |value: &Add,
                           state: &typed::State<'_, typed::TableConfigurationProvider>,
                           diagnostics: &mut typed::Diagnostics<'_, '_>| {
            assert!(std::ptr::eq(value, add));
            assert!(std::ptr::eq(state.table_configuration(), configuration));
            assert_eq!(state.table_configuration().version(), 7);
            assert_eq!(state.table_configuration().table_root(), &root);
            diagnostics.violation("size", "author requirement", value.size().to_string());
        };
        let first = visit_commits()
            .with_state(typed::table_configuration())
            .assert_add(requirement);
        let second = visit_commits()
            .with_state(typed::table_configuration())
            .assert_add(requirement);
        let remove = visit_commits().assert_remove(
            |value: &Remove,
             _: &typed::State<'_, ()>,
             diagnostics: &mut typed::Diagnostics<'_, '_>| {
                assert_eq!(value.size(), Some(-11));
                diagnostics.violation("size", "remove requirement", "-11");
            },
        );
        let mut builder = Builder::new(
            7,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        let mut run = RuleRun {
            builder: &mut builder,
            id: "content.action.ranges",
            closed: true,
        };
        // WHEN: independent finished requirements borrow the same immutable prepared values.
        typed::Finished::check(&first, prepared, &mut run);
        typed::Finished::check(&second, prepared, &mut run);
        typed::Finished::check(&remove, prepared, &mut run);
        // THEN: neither failure stops the next check, and no canonical value was reconstructed.
        let report = builder.finish();
        assert_eq!(
            report
                .findings()
                .iter()
                .filter(|f| f.rule == "content.action.ranges")
                .count(),
            3,
            "{}",
            report.to_text()
        );
    });
}

#[test]
fn missing_table_url_blocks_only_installed_configuration_consumers() {
    // GIVEN: raw evidence has canonical actions and no acquired physical table URL.
    with_prepared(complete_commit(), 0, None, |prepared| {
        let plain = visit_commits().assert_add(
            |add: &Add, _: &typed::State<'_, ()>, diagnostics: &mut typed::Diagnostics<'_, '_>| {
                diagnostics.violation("size", "nonnegative size", add.size().to_string());
            },
        );
        let configured = visit_commits()
            .with_state(typed::table_configuration())
            .assert_add(
                |_: &Add,
                 _: &typed::State<'_, typed::TableConfigurationProvider>,
                 _: &mut typed::Diagnostics<'_, '_>| {
                    panic!("unavailable provider must not run")
                },
            );
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        let mut run = RuleRun {
            builder: &mut builder,
            id: "content.action.ranges",
            closed: true,
        };
        // WHEN: action-only and configured terminals share the prepared frame.
        typed::Finished::check(&plain, prepared, &mut run);
        typed::Finished::check(&configured, prepared, &mut run);
        // THEN: a provider gap and the independent action contradiction are both retained.
        let report = builder.finish();
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.kind == DiagnosticKind::Violation)
        );
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.kind == DiagnosticKind::Blocked)
        );
    });
}

#[rstest]
#[case::fraction("1.5")]
#[case::string(r#""1""#)]
#[case::overflow("2147483648")]
#[case::negative_overflow("-2147483649")]
fn canonical_configuration_rejects_coerced_protocol_integers(#[case] value: &str) {
    // GIVEN: syntactically invalid Int32 evidence beside otherwise constructible configuration.
    let table = tempfile::tempdir().unwrap();
    let root = Url::from_directory_path(table.path()).unwrap();
    let input = complete_commit().replace(
        r#""minReaderVersion":1"#,
        &format!(r#""minReaderVersion":{value}"#),
    );
    // WHEN: canonical preparation considers that protocol with its original qualifications.
    with_prepared(&input, 0, Some(&root), |prepared| {
        // THEN: normalization cannot turn the original value into a usable configuration.
        assert!(prepared.configuration.is_err(), "coerced protocol {value}");
    });
}

#[rstest]
#[case::numeric_path(r#""path":"a""#, r#""path":42"#)]
#[case::numeric_tag(r#""value":"v""#, r#""value":42"#)]
#[case::duplicate_size(r#""size":-5"#, r#""size":-5,"size":6"#)]
#[case::missing_size(r#""size":-5,"#, "")]
#[case::null_required_path(r#""path":"a""#, r#""path":null"#)]
fn full_canonical_action_does_not_invent_or_normalize_required_values(
    #[case] from: &str,
    #[case] to: &str,
) {
    // GIVEN: a malformed member of an otherwise readable original add.
    let input = complete_commit().replacen(from, to, 1);
    // WHEN: source-qualified canonical preparation attempts construction once.
    with_prepared(&input, 0, None, |prepared| {
        // THEN: full-action callbacks cannot receive a fabricated or silently normalized value.
        assert!(prepared.adds.values().next().unwrap().is_err(), "{input}");
    });
}

#[test]
fn canonical_action_only_terminal_runs_on_native_arrow_without_a_table_url() {
    // GIVEN: native Arrow supplies typed actions but cannot establish a physical table URL.
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(complete_commit()))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let environment = crate::lint::VersionEnvironment {
        version: 0,
        preceding: crate::lint::PrecedingState::Unavailable,
        effective: crate::lint::ProtocolMetadata {
            protocol: crate::lint::Fact::Unavailable {
                reason: "native".into(),
                origins: vec![],
            },
            metadata: crate::lint::Fact::Unavailable {
                reason: "native".into(),
                origins: vec![],
            },
        },
        actions: vec![],
        enumeration_closed: true,
        origins: vec![],
    };
    let facts = crate::lint::metadata::MetadataFacts::from_arrow(&environment, &batches);
    let commit = facts.commit();
    let view = commit.view();
    let prepared = typed::Prepared::new(&view, None);
    let check = visit_commits().assert_add(
        |add: &Add, _: &typed::State<'_, ()>, diagnostics: &mut typed::Diagnostics<'_, '_>| {
            assert_eq!(add.tags.as_ref().unwrap().get("null"), Some(&None));
            diagnostics.violation("size", "nonnegative size", add.size().to_string());
        },
    );
    let mut builder = Builder::new(
        0,
        &Config {
            content: true,
            ..Config::default()
        },
    );
    let mut run = RuleRun {
        builder: &mut builder,
        id: "content.action.ranges",
        closed: true,
    };
    // WHEN: the action-only terminal borrows the same prepared native view as configured checks.
    typed::Finished::check(&check, &prepared, &mut run);
    run.finish_commit();
    // THEN: its canonical input is available and its location remains logical Arrow evidence.
    let report = builder.finish();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "content.action.ranges")
        .collect();
    assert_eq!(findings.len(), 1, "{}", report.to_text());
    assert_eq!(findings[0].kind, DiagnosticKind::Violation);
    assert!(findings[0].primary.as_ref().unwrap().span.is_none());
}

#[test]
fn compatible_passes_fan_out_in_source_order_with_isolated_nonclone_locals() {
    struct Scratch(usize);
    let trace = std::sync::Mutex::new(Vec::new());
    let input = format!(
        "{}\n{}",
        complete_commit(),
        complete_commit()
            .lines()
            .next()
            .unwrap()
            .replacen("\"a\"", "\"b\"", 1)
    );
    // GIVEN: two related passes request the same original action population.
    with_prepared(&input, 0, None, |prepared| {
        let first = visit_commits()
            .with_local_state(|| Scratch(0))
            .on_add(|add: &Add, _, local, d| {
                trace
                    .lock()
                    .unwrap()
                    .push(format!("first:add:{}", add.path()));
                local.0 += 1;
                d.violation("size", "first action requirement", add.size().to_string());
            })
            .on_remove(|_: &Remove, _, local, _| {
                trace.lock().unwrap().push("first:remove".into());
                local.0 += 10;
            })
            .on_commit(|_, local, _| assert_eq!(local.0, 12))
            .finish_commit();
        let second = visit_commits()
            .with_local_state(|| Scratch(100))
            .on_add(|add: &Add, _, local, d| {
                let same = prepared
                    .adds
                    .values()
                    .find_map(|v| v.as_ref().ok().filter(|a| a.path() == add.path()))
                    .unwrap();
                assert!(std::ptr::eq(add, same));
                trace
                    .lock()
                    .unwrap()
                    .push(format!("second:add:{}", add.path()));
                local.0 += 1;
                d.violation("size", "second action requirement", add.size().to_string());
            })
            .on_remove(|_: &Remove, _, local, _| {
                trace.lock().unwrap().push("second:remove".into());
                local.0 += 10;
            })
            .on_commit(|_, local, _| assert_eq!(local.0, 112))
            .finish_commit();
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: infrastructure advances both executions in a single action-order fanout.
        typed::dispatch(
            &[
                ("content.action.ranges", &first),
                ("content.data-change", &second),
            ],
            prepared,
            &mut builder,
        );
        // THEN: locals remain private, canonical values are borrowed, and all failures survive.
        assert_eq!(
            *trace.lock().unwrap(),
            [
                "first:add:a",
                "second:add:a",
                "first:remove",
                "second:remove",
                "first:add:b",
                "second:add:b"
            ]
        );
        assert_eq!(
            builder
                .finish()
                .findings()
                .iter()
                .filter(|f| f.kind == DiagnosticKind::Violation)
                .count(),
            4
        );
    });
}

#[test]
fn commit_execution_resets_non_send_local_and_current_info() {
    struct Scratch(std::rc::Rc<std::cell::Cell<usize>>);
    let seen = std::sync::Mutex::new(Vec::new());
    let check = visit_commits()
        .with_local_state(|| Scratch(std::rc::Rc::new(std::cell::Cell::new(0))))
        .with_state(typed::commit_info())
        .on_add(|_, _, local, _| local.0.set(local.0.get() + 1))
        .on_commit(|state, local, _| {
            assert_eq!(local.0.get(), 1);
            seen.lock().unwrap().push(state.commit_info_data_change());
        })
        .finish_commit();
    let input = format!(
        "{{\"commitInfo\":{{\"dataChange\":false}}}}\n{}",
        complete_commit()
    );
    // GIVEN: the same finished pass executes distinct original commits.
    for (version, input) in [(0, input.as_str()), (1, complete_commit())] {
        with_prepared(input, version, None, |prepared| {
            let mut builder = Builder::new(
                version,
                &Config {
                    content: true,
                    ..Config::default()
                },
            );
            // WHEN: each execution starts its own non-Clone, non-Send accumulator.
            typed::dispatch(
                &[("content.commitInfo.data-change", &check)],
                prepared,
                &mut builder,
            );
        });
    }
    // THEN: neither scratch nor the earlier optional claim carries into the next original.
    assert_eq!(*seen.lock().unwrap(), [Some(false), None]);
}

#[test]
fn nested_provider_composition_borrows_one_prepared_configuration() {
    let root = Url::parse("file:///typed-provider-test/").unwrap();
    // GIVEN: a concrete configuration consumer shares its storage with a composed hook pass.
    with_prepared(complete_commit(), 9, Some(&root), |prepared| {
        let expected = prepared.configuration.as_ref().unwrap();
        let check = visit_commits()
            .with_state((
                typed::table_configuration(),
                (typed::commit_info(), typed::table_configuration()),
            ))
            .on_add(|_, state, _: &mut (), _| {
                assert!(std::ptr::eq(state.first().table_configuration(), expected));
                assert!(std::ptr::eq(
                    state.second().second().table_configuration(),
                    expected
                ));
                assert_eq!(state.second().first().commit_info_data_change(), None);
            })
            .on_remove(|_, _, _, _| {})
            .on_commit(|state, _, _| assert!(state.enumeration_closed()))
            .finish_commit();
        let mut builder = Builder::new(
            9,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: generic tuples select capabilities without a runtime provider map.
        typed::dispatch(&[("content.action.ranges", &check)], prepared, &mut builder);
        // THEN: all accesses above resolve to the original shared immutable objects.
        assert!(
            !builder
                .finish()
                .findings()
                .iter()
                .any(|f| f.rule == "content.action.ranges")
        );
    });
}

#[test]
fn end_only_pass_runs_once_even_without_file_actions() {
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let check = visit_commits()
        .on_commit(|_, _: &mut (), _| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .finish_commit();
    // GIVEN: an original commit has no selected actions.
    with_prepared("", 0, None, |prepared| {
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: a valid end-only recipe executes.
        typed::dispatch(&[("content.action.ranges", &check)], prepared, &mut builder);
    });
    // THEN: a checking end hook still runs exactly once.
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn retained_original_subjects_share_one_inspection_lifetime_canonical_cache() {
    let input = complete_commit();
    let raws = [
        crate::lint::RawCommit::new(0, input),
        crate::lint::RawCommit::new(1, input),
    ];
    // GIVEN: retained file occurrences belong to older and current original commits.
    let facts = crate::lint::facts::prepare(&raws, 1);
    let env = facts.commits.last().unwrap().environment();
    let typed = crate::lint::metadata::prepare_actions(&env, &facts.commits);
    let originals = crate::lint::actions::originals(&facts.commits, &typed.nodes);
    let cache = super::canonical::Cache::new(originals.iter().flat_map(|c| &c.actions));
    let old = originals[0].view();
    let current = originals[1].view();
    let first = typed::Prepared::with_cache(&old, None, &cache);
    let second = typed::Prepared::with_cache(&current, None, &cache);
    // WHEN: selected frames and a future retained-file consumer query by original Subject.
    assert!(Arc::ptr_eq(&first.adds, &second.adds));
    assert!(Arc::ptr_eq(&first.removes, &second.removes));
    let subject = &originals[0]
        .actions
        .iter()
        .find(|a| a.name == "add")
        .unwrap()
        .node
        .subject;
    let original = first.adds[subject].as_ref().unwrap();
    let retained = cache.adds[subject].as_ref().unwrap();
    // THEN: they borrow the same canonical value rather than reconstructing an older action.
    assert!(std::ptr::eq(original, retained));
    assert_eq!(cache.adds.len(), 2);
    assert_eq!(cache.removes.len(), 2);
}

#[test]
fn before_capability_in_an_after_frame_never_supplies_stale_history() {
    // GIVEN: ordinary commit preparation has not received the driver's adjacent BEFORE state.
    with_prepared(complete_commit(), 1, None, |prepared| {
        let check = visit_commits()
            .with_state(before::before_state())
            .assert_add(|add, state, diagnostics| {
                assert_eq!(state.has_prior_add(add, diagnostics), None);
            });
        let mut builder = Builder::new(
            1,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: an author accidentally executes the BEFORE consumer in an ordinary AFTER frame.
        typed::dispatch(&[("content.dv.creation", &check)], prepared, &mut builder);
        // THEN: no earlier frame is substituted and the dependent obligation stays blocked.
        let report = builder.finish();
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.creation" && d.kind == DiagnosticKind::Blocked)
        );
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.creation" && d.kind == DiagnosticKind::Violation)
        );
    });
}

#[rstest]
fn misspelled_rule_owned_property_is_an_execution_failure(#[values(false, true)] peek: bool) {
    // GIVEN: a finished author assertion requests an unknown rule-owned property name.
    with_prepared(complete_commit(), 0, None, |prepared| {
        let check = visit_commits()
            .with_state(before::effective_metadata())
            .assert_add(|_, state, diagnostics| {
                if peek {
                    assert!(!state.known_enabled("delta.enableDeletionVectorz", diagnostics));
                } else {
                    assert_eq!(
                        state.enabled("delta.enableDeletionVectorz", diagnostics),
                        None
                    );
                }
            });
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: the shared catalog resolves the author's key before interpreting table values.
        typed::dispatch(&[("content.dv.creation", &check)], prepared, &mut builder);
        // THEN: a definition error is an inspection failure, never table corruption or false.
        let report = builder.finish();
        assert_eq!(report.exit_code(), 2);
        assert!(matches!(
            report.execution(),
            crate::lint::Execution::Failed(_)
        ));
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.kind == DiagnosticKind::Violation)
        );
    });
}

#[rstest]
#[case::absent("")]
#[case::disabled(r#""delta.enableDeletionVectors":"false""#)]
#[case::malformed(r#""delta.enableDeletionVectors":"not-a-boolean""#)]
#[case::null(r#""delta.enableDeletionVectors":null"#)]
#[case::ambiguous(concat!(
    r#""delta.enableDeletionVectors":"true","#,
    r#""delta.enableDeletionVectors":"false""#
))]
fn positive_enablement_probe_does_not_emit_dependent_gaps(#[case] properties: &str) {
    // GIVEN: activation is not provably true, while a different proof may discharge a requirement.
    let input = complete_commit().replace(
        "\"configuration\":{}",
        &format!("\"configuration\":{{{properties}}}"),
    );
    with_prepared(&input, 0, None, |prepared| {
        let check = visit_commits()
            .with_state(before::effective_metadata())
            .assert_add(|_, state, diagnostics| {
                assert!(!state.known_enabled("delta.enableDeletionVectors", diagnostics));
            });
        let mut builder = Builder::new(
            0,
            &Config {
                content: true,
                ..Config::default()
            },
        );
        // WHEN: the rule probes only for the independent positive permission proof.
        typed::dispatch(&[("content.dv.creation", &check)], prepared, &mut builder);
        // THEN: unknown or false table values do not emit premature gaps or violations.
        let report = builder.finish();
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.creation"),
            "{}",
            report.to_text()
        );
        assert_eq!(report.execution(), &crate::lint::Execution::Finished);
    });
}
