use crate::lint::Disposition;
use crate::lint::visit;
use delta_kernel::KernelResult;
use delta_kernel::delta_kernel_derive::{ToSchema, TryFromStructData};
use delta_kernel::engine::arrow_conversion::TryFromArrow;
use delta_kernel::expressions::{Expression, col, column_name, lit};
use delta_kernel::plans::ir::nodes::Agg;
use delta_kernel::plans::{Plan, PlanBuilder};
use delta_kernel::schema::{StructType, schema_ref};
use std::sync::{Arc, LazyLock};

use super::observations::{self, Counts};
use crate::lint::visit::typed::{self, CommitRoot, Finished, Prepared};
use crate::lint::visit::visit_commits;
use crate::lint::{
    Config, DiagnosticKind, Execution, RawCommit, Report, actions, facts, metadata, report,
};

#[derive(ToSchema, TryFromStructData)]
struct Count {
    count: i64,
}

#[derive(ToSchema, TryFromStructData)]
struct NarrowCount {
    count: i32,
}

#[derive(ToSchema, TryFromStructData)]
struct Reversed {
    total: Option<i64>,
    count: i64,
}

fn count(input: PlanBuilder) -> KernelResult<Plan> {
    input.aggregate_ungrouped(|a| a.count_star())?.build()
}

fn other_name(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::count_star(), "other"))?
        .build()
}

fn total(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .aggregate_ungrouped(|a| {
            a.count_star()
                .aggregate_as(Agg::sum(column_name!("add.size")), "total")
        })?
        .build()
}

fn run(
    checks: &[(&'static str, &dyn Finished)],
    bytes: &[u8],
    before: Option<&dyn Finished>,
) -> (Report, Counts) {
    let raw = [RawCommit::new(0, bytes)];
    let evidence = facts::prepare(&raw, 0);
    let environment = evidence.commits[0].environment();
    let prepared = metadata::prepare_actions(&environment, &evidence.commits);
    let originals = actions::originals(&evidence.commits, &prepared.nodes);
    let view = originals[0].view();
    let frame = Prepared::new(&view, None).with_original(Some(&evidence.commits[0]));
    let mut builder = report::Builder::new(
        0,
        &Config {
            metadata: false,
            content: true,
            warnings_as_errors: false,
        },
    );
    builder.sources = evidence.sources.clone();
    if let Some(check) = before {
        typed::dispatch_root::<CommitRoot>(
            &[("content.file.physical", check)],
            &frame,
            &mut builder,
        );
    }
    let (_, counts) = observations::observe(|| {
        typed::dispatch_root::<CommitRoot>(checks, &frame, &mut builder);
    });
    (builder.finish(), counts)
}

#[rstest::rstest]
#[case::name(0)]
#[case::logical_type(1)]
#[case::ordered_fields(2)]
fn aggregate_exact_consumer_contract_rejects_wrong_name_type_or_order(#[case] variant: u8) {
    // GIVEN: a required LONG COUNT contract, or the same named fields in a different order.
    let name = visit_commits()
        .aggregate::<Count>(other_name)
        .on_commit(|summary, _, _| panic!("invalid name reached callback: {}", summary.count))
        .finish_commit();
    let narrow = visit_commits()
        .aggregate::<NarrowCount>(count)
        .on_commit(|summary, _, _| panic!("invalid type reached callback: {}", summary.count))
        .finish_commit();
    let reversed = visit_commits()
        .aggregate::<Reversed>(total)
        .on_commit(|summary, _, _| {
            panic!(
                "invalid order reached callback: {:?}/{}",
                summary.total, summary.count
            )
        })
        .finish_commit();
    let checks: [&dyn Finished; 3] = [&name, &narrow, &reversed];
    // WHEN: the normal root dispatcher validates the consumer before retaining its real input.
    let (report, counts) = run(
        &[("content.data-change", checks[usize::from(variant)])],
        b"{\"add\":{\"size\":1}}\n",
        None,
    );
    // THEN: mismatched declarations fail execution without inventing table corruption or decoding.
    assert!(
        matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert_eq!(report.exit_code(), 2);
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
    );
    assert_eq!(counts, Counts::default());
}

#[derive(ToSchema, TryFromStructData)]
struct BooleanMinimum {
    total: Option<bool>,
}

#[derive(ToSchema, TryFromStructData)]
struct LongSum {
    total: Option<i64>,
}

fn boolean_minimum(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::min(column_name!("add.dataChange")), "total"))?
        .build()
}

#[derive(ToSchema, TryFromStructData)]
struct ShortValue {
    total: Option<i16>,
}

fn short_value(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .project(
            Expression::struct_from([lit(delta_kernel::expressions::Scalar::Short(7))]),
            schema_ref! { not_null "value": SHORT },
        )?
        .aggregate_ungrouped(|a| {
            a.aggregate_as(Agg::first_non_null(column_name!("value")), "total")
        })?
        .build()
}

#[test]
fn aggregate_unsupported_export_gaps_before_execution_without_blocking_ready_count() {
    // GIVEN: SHORT is executable and decodable, but the shared EngineData bridge cannot export it.
    let unsupported = visit_commits()
        .aggregate::<ShortValue>(short_value)
        .on_commit(|summary, _, _| panic!("unsupported export decoded {:?}", summary.total))
        .finish_commit();
    let supported = visit_commits()
        .aggregate::<Count>(count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 1);
            d.evaluated_here();
        })
        .finish_commit();
    // WHEN: both declarations use the ordinary shared root preparation and dispatcher.
    let (report, counts) = run(
        &[
            ("content.data-change", &unsupported),
            ("content.cdc.rearrangement", &supported),
        ],
        b"{\"add\":{\"size\":1}}\n",
        None,
    );
    // THEN: only COUNT executes; unsupported export is an analysis gap, never an execution error.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    for (rule, disposition) in [
        ("content.data-change", Disposition::Blocked),
        ("content.cdc.rearrangement", Disposition::Evaluated),
    ] {
        assert!(
            report
                .coverage()
                .iter()
                .any(|c| c.rule == rule && c.disposition == disposition),
            "{}",
            report.to_text()
        );
    }
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 1);
}

fn long_sum(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("add.size")), "total"))?
        .build()
}

#[test]
fn aggregate_unsupported_declaration_gaps_before_execution_while_supported_consumer_runs() {
    // GIVEN: exact BOOLEAN MIN is outside the backend capability; COUNT is independently supported.
    let unsupported = visit_commits()
        .aggregate::<BooleanMinimum>(boolean_minimum)
        .on_commit(|summary, _, _| panic!("unsupported MIN reached callback: {:?}", summary.total))
        .finish_commit();
    let supported = visit_commits()
        .aggregate::<Count>(count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 2);
            d.evaluated_here();
        })
        .finish_commit();
    // WHEN: the shared planner preflights both declarations over actual readable flags.
    let (report, counts) = run(
        &[
            ("content.data-change", &unsupported),
            ("content.cdc.rearrangement", &supported),
        ],
        b"{\"add\":{\"dataChange\":true}}\n{\"add\":{\"dataChange\":false}}\n",
        None,
    );
    // THEN: unsupported means a localized gap, with one supported execution and standard decode.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|coverage| coverage.rule == "content.data-change"
                && coverage.disposition == crate::lint::Disposition::Blocked)
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation)
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 1);
}

#[test]
fn aggregate_runtime_overflow_fails_once_and_retains_earlier_owned_findings() {
    // GIVEN: an earlier independent negative-size finding and a qualified LONG sum that overflows.
    let before = visit_commits().assert_add(|add, _, d| {
        if add.size() < 0 {
            d.violation("size", "nonnegative size", add.size().to_string());
        }
    });
    let overflow = visit_commits()
        .aggregate::<LongSum>(long_sum)
        .on_commit(|summary, _, _| panic!("overflow reached callback: {:?}", summary.total))
        .finish_commit();
    let bytes = concat!(
        "{\"add\":{\"path\":\"a\",\"size\":-1,\"modificationTime\":0,",
        "\"partitionValues\":{},\"dataChange\":false}}\n",
        "{\"add\":{\"path\":\"b\",\"size\":9223372036854775807,\"modificationTime\":0,",
        "\"partitionValues\":{},\"dataChange\":false}}\n",
        "{\"add\":{\"path\":\"c\",\"size\":2,\"modificationTime\":0,",
        "\"partitionValues\":{},\"dataChange\":false}}\n",
    )
    .as_bytes();
    // WHEN: the real dispatcher executes the preflight-supported query with checked arithmetic.
    let (report, counts) = run(&[("content.data-change", &overflow)], bytes, Some(&before));
    // THEN: one operational failure retains the earlier corruption and its original bytes.
    assert!(
        matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert_eq!(report.exit_code(), 2);
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation)
        .unwrap();
    let origin = finding.primary.as_ref().unwrap();
    let source = report
        .sources()
        .iter()
        .find(|source| source.id == origin.source)
        .unwrap();
    assert!(!source.bytes.is_empty());
    let start = source.id.byte_offset;
    assert_eq!(source.bytes, bytes[start..start + source.bytes.len()]);
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 0);
}

#[derive(ToSchema, TryFromStructData)]
struct Empty {}

fn empty_summary(input: PlanBuilder) -> KernelResult<Plan> {
    input.aggregate_ungrouped(|a| a)?.build()
}

#[rstest::rstest]
#[case::empty(b"".as_slice())]
#[case::nonempty(b"{\"commitInfo\":{}}\n".as_slice())]
fn aggregate_zero_field_summary_still_checks_its_single_ungrouped_row(#[case] bytes: &[u8]) {
    // GIVEN: an ungrouped exact empty Rust summary still represents one real aggregate result row.
    let check = visit_commits()
        .aggregate::<Empty>(empty_summary)
        .assert_expr(
            delta_kernel::expressions::Predicate::FALSE,
            "false empty-summary invariant",
        );
    // WHEN: shared-result projection and the standard decoder consume that result.
    let (report, counts) = run(&[("content.data-change", &check)], bytes, None);
    // THEN: dropping every output column cannot silently erase the terminal assertion's one row.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|finding| finding.rule == "content.data-change"
                && finding.kind == DiagnosticKind::Violation)
            .count(),
        1,
        "{}",
        report.to_text()
    );
    assert_eq!(counts.decodes, 1);
}

fn run_raw(
    raw: &[RawCommit],
    bindings: &[(&'static str, &dyn Finished)],
) -> (crate::lint::Report, Counts) {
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
    builder.sources = evidence.sources.clone();
    let view = original.view();
    let frame = Prepared::new(&view, None).with_original(Some(&evidence.commits[0]));
    let (_, counts) = observations::observe(|| {
        typed::dispatch_root::<CommitRoot>(bindings, &frame, &mut builder)
    });
    (builder.finish(), counts)
}

#[derive(ToSchema, TryFromStructData)]
struct NullableCount {
    count: Option<i64>,
}

#[derive(ToSchema, TryFromStructData)]
struct RequiredSum {
    total: i64,
}

#[derive(ToSchema, TryFromStructData)]
struct NullableSum {
    total: Option<i64>,
}

fn input_values(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    input.filter(col!("add").is_not_null())?.project(
        Expression::struct_from([col!("add.size")]),
        schema_ref! { not_null "value": LONG },
    )
}

fn all_count_query(input: PlanBuilder) -> KernelResult<Plan> {
    input.aggregate_ungrouped(|a| a.count_star())?.build()
}

fn nonempty() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit::visit_commits()
                .aggregate::<Count>(all_count_query)
                .assert_expr(col!("count").gt(lit(0_i64)), "at least one original action"),
        )
    });
    CHECK.as_ref()
}

fn one_action() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit::visit_commits()
                .aggregate::<Count>(all_count_query)
                .assert_expr(col!("count").eq(lit(1_i64)), "one original action"),
        )
    });
    CHECK.as_ref()
}

fn sum_query(input: PlanBuilder) -> KernelResult<Plan> {
    input_values(input)?
        .aggregate_ungrouped(|a| {
            a.aggregate_as(
                delta_kernel::plans::ir::nodes::Agg::sum(delta_kernel::expressions::column_name!(
                    "value"
                )),
                "total",
            )
        })?
        .build()
}

fn nullable_count() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit::visit_commits()
                .aggregate::<NullableCount>(all_count_query)
                .on_commit(|summary, _, _| {
                    panic!(
                        "invalid nullable COUNT contract reached callback: {:?}",
                        summary.count
                    )
                })
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn required_sum() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit::visit_commits()
                .aggregate::<RequiredSum>(sum_query)
                .on_commit(|summary, _, _| {
                    panic!(
                        "invalid required SUM contract reached callback: {}",
                        summary.total
                    )
                })
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

fn nullable_sum() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(
            visit::visit_commits()
                .aggregate::<NullableSum>(sum_query)
                .on_commit(|summary, _, d| {
                    assert_eq!(summary.total, None);
                    d.evaluated_here();
                })
                .finish_commit(),
        )
    });
    CHECK.as_ref()
}

#[test]
fn aggregate_unclassified_population_never_becomes_a_completed_zero_count() {
    // GIVEN: a source record cannot be classified as a complete action population.
    let bindings: [(&'static str, &dyn Finished); 1] = [(
        "content.data-change",
        &(nonempty as fn() -> &'static dyn Finished),
    )];
    // WHEN: the registered author expression requests COUNT over its complete visitor input.
    let (report, counts) = run_raw(&[RawCommit::new(0, b"{}\n")], &bindings);
    // THEN: no invented zero reaches the predicate or produces a false corruption finding.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.data-change" && c.disposition == Disposition::Blocked)
    );
    assert_eq!(counts.retained, 0);
    assert!(counts.executed_aggregates.is_empty());
    assert_eq!(counts.decodes, 0);
}

#[test]
fn aggregate_closed_empty_raw_source_has_a_real_zero_count() {
    // GIVEN: the caller supplied a real, completely enumerated empty original commit.
    let bindings: [(&'static str, &dyn Finished); 1] = [(
        "content.data-change",
        &(nonempty as fn() -> &'static dyn Finished),
    )];
    // WHEN: an ungrouped aggregate counts that empty visitor input.
    let (report, counts) = run_raw(&[RawCommit::new(0, b"")], &bindings);
    // THEN: its genuine zero reaches the predicate and differs from an unknown population.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
            .count(),
        1
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 1);
}

#[rstest::rstest]
#[case::closed(true, 1)]
#[case::open(false, 0)]
fn aggregate_native_empty_population_requires_its_actual_closure(
    #[case] closed: bool,
    #[case] expected_violations: usize,
) {
    // GIVEN: native preparation knows whether its empty batch population is complete.
    let raw = [RawCommit::new(0, b"")];
    let evidence = facts::prepare(&raw, 0);
    let mut environment = evidence.commits[0].environment();
    environment.enumeration_closed = closed;
    let native = metadata::MetadataFacts::from_arrow(&environment, &[]);
    let commit = native.commit();
    let bindings: [(&'static str, &dyn Finished); 1] = [(
        "content.data-change",
        &(nonempty as fn() -> &'static dyn Finished),
    )];
    let mut builder = report::Builder::new(
        0,
        &Config {
            metadata: false,
            content: true,
            warnings_as_errors: false,
        },
    );
    // WHEN: the same production dispatch has no original-JSON source to borrow.
    let (_, counts) = observations::observe(|| {
        typed::dispatch_root::<CommitRoot>(
            &bindings,
            &Prepared::new(&commit.view(), None),
            &mut builder,
        )
    });
    let report = builder.finish();
    // THEN: None does not convert an open native population into an empty, completed COUNT.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
            .count(),
        expected_violations
    );
    assert_eq!(counts.decodes, usize::from(closed));
    if !closed {
        assert!(
            report
                .coverage()
                .iter()
                .any(|c| c.rule == "content.data-change" && c.disposition == Disposition::Blocked)
        );
    }
}

#[rstest::rstest]
#[case::both_nonempty(b"{\"add\":{\"size\":1}}\n".as_slice(), 0, 2)]
#[case::real_empty(b"".as_slice(), 1, 2)]
#[case::unclassified(b"{}\n".as_slice(), 0, 1)]
fn aggregate_plain_summary_keeps_real_alternatives_disjoint(
    #[case] first: &[u8],
    #[case] expected_violations: usize,
    #[case] expected_decodes: usize,
) {
    // GIVEN: actual alternative sources include a separately known or unavailable population.
    let raw = [
        RawCommit::new(0, first),
        RawCommit::new(0, b"{\"remove\":{\"dataChange\":false}}\n"),
    ];
    let bindings: [(&'static str, &dyn Finished); 1] = [(
        "content.data-change",
        &(one_action as fn() -> &'static dyn Finished),
    )];
    // WHEN: an ordinary ungrouped COUNT uses only its declared count field, without ordinals.
    let (report, counts) = run_raw(&raw, &bindings);
    // THEN: each real source is checked independently and an unknown source contributes no zero.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
            .count(),
        expected_violations,
        "{}",
        report.to_text()
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.decodes, expected_decodes);
    assert_eq!(counts.executed_aggregates.len(), expected_decodes);
}

#[rstest::rstest]
#[case::count_is_nonnullable(nullable_count as fn() -> &'static dyn Finished)]
#[case::sum_is_nullable(required_sum as fn() -> &'static dyn Finished)]
fn aggregate_consumer_nullability_mismatch_is_a_definition_failure(
    #[case] factory: fn() -> &'static dyn Finished,
) {
    // GIVEN: the consumer's Rust field makes the opposite nullability promise from its query.
    let bindings: [(&'static str, &dyn Finished); 1] = [("content.data-change", factory())];
    // WHEN: the actual registry prepares the declaration before executing any query.
    let (report, counts) = run_raw(&[RawCommit::new(0, b"")], &bindings);
    // THEN: a type contract error fails execution and does not accuse the input table.
    assert!(matches!(
        report.execution(),
        crate::lint::Execution::Failed(_)
    ));
    assert_eq!(report.exit_code(), 2);
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.data-change" && d.kind == DiagnosticKind::Violation)
    );
    assert_eq!(counts.retained, 0);
    assert!(counts.executed_aggregates.is_empty());
    assert_eq!(counts.decodes, 0);
}

#[test]
fn aggregate_empty_sum_retains_genuine_null_in_its_optional_consumer() {
    // GIVEN: a genuinely empty closed source and an exactly nullable SUM result contract.
    let bindings: [(&'static str, &dyn Finished); 1] = [(
        "content.data-change",
        &(nullable_sum as fn() -> &'static dyn Finished),
    )];
    // WHEN: the registered query aggregates and the standard derived decoder consumes it.
    let (report, counts) = run_raw(&[RawCommit::new(0, b"")], &bindings);
    // THEN: the Rust callback received None, with no widening of a required result field.
    assert!(!matches!(
        report.execution(),
        crate::lint::Execution::Failed(_)
    ));
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 1);
}

#[derive(ToSchema, TryFromStructData)]
struct EmptyGrouped {
    key: i64,
    count: i64,
}

fn grouped_count(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .project(
            Expression::struct_from([lit(7_i64)]),
            schema_ref! { not_null "key": LONG },
        )?
        .aggregate_by([column_name!("key")], |a| a.count_star())?
        .build()
}

#[rstest::rstest]
#[case::closed_empty(b"".as_slice(), false)]
#[case::unknown_population(b"{}\n".as_slice(), true)]
fn aggregate_terminal_paths_are_validated_without_any_decoded_group(
    #[case] bytes: &[u8],
    #[case] incomplete: bool,
    #[values(false, true)] typo: bool,
) {
    // GIVEN: a valid empty grouping or unknown contributors, and one rule-authored terminal path.
    let operand = if typo { col!("typo") } else { col!("count") };
    let check = visit_commits()
        .aggregate::<EmptyGrouped>(grouped_count)
        .assert_expr(operand.eq(lit(0_i64)), "well-defined terminal path");
    // WHEN: no decoded group can reach the assertion callback.
    let (report, counts) = run(&[("content.data-change", &check)], bytes, None);
    // THEN: definition validation is unconditional; valid table uncertainty remains only a gap.
    assert_eq!(
        matches!(report.execution(), Execution::Failed(_)),
        typo,
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "content.data-change"
                && finding.kind == DiagnosticKind::Violation)
    );
    if typo || incomplete {
        assert_eq!(counts.retained, 0);
        assert_eq!(counts.decodes, 0);
    }
    if !typo {
        assert!(
            report
                .coverage()
                .iter()
                .any(|coverage| coverage.rule == "content.data-change"
                    && coverage.disposition
                        == if incomplete {
                            Disposition::Blocked
                        } else {
                            Disposition::Evaluated
                        })
        );
    }
}

struct PlannedQuery(super::Query<CommitRoot>);

impl Finished for PlannedQuery {
    fn aggregate_query(&self) -> Option<&super::Query<CommitRoot>> {
        Some(&self.0)
    }
    fn start<'a>(&'a self, _: &'a Prepared<'_>) -> Box<dyn typed::Running + 'a> {
        panic!("planning contract must not invoke a rule callback")
    }
}

fn collision_group(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    input.project(
        Expression::struct_from([lit(7_i64)]),
        schema_ref! { not_null "__aggregate_0": LONG },
    )
}

fn collision_count(input: PlanBuilder) -> KernelResult<Plan> {
    collision_group(input)?
        .aggregate_by([column_name!("__aggregate_0")], |a| a.count_star())?
        .build()
}

fn collision_total(input: PlanBuilder) -> KernelResult<Plan> {
    collision_group(input)?
        .aggregate_by([column_name!("__aggregate_0")], |a| {
            a.aggregate_as(Agg::count_star(), "total")
        })?
        .build()
}

#[test]
fn aggregate_generated_alias_cannot_reserve_an_authored_group_name_or_break_later_dedup() {
    // GIVEN: a valid authored group name matches the planner's initial generated alias candidate.
    let raw = [RawCommit::new(
        0,
        b"{\"commitInfo\":{}}\n{\"commitInfo\":{}}\n",
    )];
    let evidence = facts::prepare(&raw, 0);
    let environment = evidence.commits[0].environment();
    let prepared = metadata::prepare_actions(&environment, &evidence.commits);
    let originals = actions::originals(&evidence.commits, &prepared.nodes);
    let view = originals[0].view();
    let frame = Prepared::new(&view, None).with_original(Some(&evidence.commits[0]));
    let first = PlannedQuery(super::Query {
        input: <CommitRoot as super::InputRoot>::aggregate_input,
        build: collision_count,
        schema: schema_ref! { not_null "__aggregate_0": LONG, not_null "count": LONG },
        ready: |frame| <() as typed::Provider>::get(frame).map(|_| ()),
        validate_decode: || Ok(()),
        terminal: None,
    });
    let second = PlannedQuery(super::Query {
        input: <CommitRoot as super::InputRoot>::aggregate_input,
        build: collision_total,
        schema: schema_ref! { not_null "__aggregate_0": LONG, not_null "total": LONG },
        ready: |frame| <() as typed::Provider>::get(frame).map(|_| ()),
        validate_decode: || Ok(()),
        terminal: None,
    });
    // WHEN: the ordinary shared planner prepares two aliased consumers of the same COUNT.
    let (result, counts) = observations::observe(|| {
        super::PreparedQueries::new(
            &[
                ("content.data-change", &first),
                ("content.cdc.rearrangement", &second),
            ],
            &frame,
        )
    });
    let results = result.expect("valid authored names have no reserved aggregate prefix");
    // THEN: both independent output contracts retain key seven and count two, with one computation.
    for query in [&first.0, &second.0] {
        let output = results.get(query).unwrap();
        let (batch, mapping, _) = &output.batches[0];
        let projected = output.project(batch, mapping, &query.schema).unwrap();
        assert_eq!(projected.num_rows(), 1);
        for (column, expected) in [(0, 7_i64), (1, 2_i64)] {
            let values = projected
                .column(column)
                .as_any()
                .downcast_ref::<delta_kernel::arrow::array::Int64Array>()
                .unwrap();
            assert_eq!(values.value(0), expected);
        }
    }
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
}

fn filtered_count(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .filter(col!("add.size").gt(lit(1_i64)))?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

fn key_input(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    input.project(
        Expression::struct_from([lit(7_i64)]),
        schema_ref! { not_null "key": LONG },
    )
}

fn projected_count(input: PlanBuilder) -> KernelResult<Plan> {
    key_input(input)?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

#[rstest::rstest]
#[case::different_prefix(false)]
#[case::different_grouping(true)]
fn aggregate_incompatible_queries_share_input_without_combining_results(#[case] grouping: bool) {
    // GIVEN: one pair changes its filter, while another changes grouping over the same projection.
    let all = visit_commits()
        .aggregate::<Count>(count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 2);
            d.evaluated_here();
        })
        .finish_commit();
    let filtered = visit_commits()
        .aggregate::<Count>(filtered_count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 1);
            d.evaluated_here();
        })
        .finish_commit();
    let projected = visit_commits()
        .aggregate::<Count>(projected_count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 2);
            d.evaluated_here();
        })
        .finish_commit();
    let grouped = visit_commits()
        .aggregate::<EmptyGrouped>(grouped_count)
        .on_commit(|summary, _, d| {
            assert_eq!((summary.key, summary.count), (7, 2));
            d.evaluated_here();
        })
        .finish_commit();
    let pair: [&dyn Finished; 2] = if grouping {
        [&projected, &grouped]
    } else {
        [&all, &filtered]
    };
    // WHEN: shared preparation schedules the two valid but incompatible declarations.
    let (report, counts) = run(
        &[
            ("content.data-change", pair[0]),
            ("content.cdc.rearrangement", pair[1]),
        ],
        b"{\"add\":{\"size\":1}}\n{\"add\":{\"size\":2}}\n",
        None,
    );
    // THEN: both typed answers are assessed exactly, from one input and two distinct executions.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1, 1]);
    assert_eq!(counts.decodes, 2);
}

struct MissingContext;

impl typed::Provider for MissingContext {
    type Value<'a> = ();
    fn get<'a>(_: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Err("declared aggregate context is unavailable".into())
    }
}

#[rstest::rstest]
#[case::ready_overflow(false)]
#[case::missing_context(true)]
fn aggregate_provider_readiness_gates_an_unused_overflow_before_execution(#[case] missing: bool) {
    // GIVEN: the same exact LONG sum overflows, but one declaration lacks its required provider.
    let unavailable = visit_commits()
        .with_state(MissingContext)
        .aggregate::<LongSum>(long_sum)
        .on_commit(|summary, _, _| panic!("unavailable context decoded {:?}", summary.total))
        .finish_commit();
    let ready = visit_commits()
        .aggregate::<LongSum>(long_sum)
        .on_commit(|summary, _, _| panic!("overflow decoded {:?}", summary.total))
        .finish_commit();
    let check: &dyn Finished = if missing { &unavailable } else { &ready };
    // WHEN: shared preparation qualifies dependencies of the finished summary callback.
    let (report, counts) = run(
        &[("content.data-change", check)],
        b"{\"add\":{\"size\":9223372036854775807}}\n{\"add\":{\"size\":1}}\n",
        None,
    );
    // THEN: missing context leaves its provider gap; a ready declaration overflows at runtime.
    assert_eq!(
        matches!(report.execution(), Execution::Failed(_)),
        !missing,
        "{}",
        report.to_text()
    );
    assert_eq!(counts.retained, usize::from(!missing));
    assert_eq!(
        counts.executed_aggregates,
        if missing { vec![] } else { vec![1] }
    );
    assert_eq!(counts.decodes, 0);
    if missing {
        assert!(report.findings().iter().any(|finding| {
            finding.rule == "content.data-change"
                && finding.kind == DiagnosticKind::Blocked
                && finding
                    .observed
                    .contains("declared aggregate context is unavailable")
        }));
    }
}

#[test]
fn aggregate_unavailable_provider_does_not_block_an_independent_ready_consumer() {
    // GIVEN: an overflowing query lacks its provider, while a compatible-input COUNT is ready.
    let unavailable = visit_commits()
        .with_state(MissingContext)
        .aggregate::<LongSum>(long_sum)
        .on_commit(|summary, _, _| panic!("unavailable sum decoded {:?}", summary.total))
        .finish_commit();
    let ready = visit_commits()
        .aggregate::<Count>(count)
        .on_commit(|summary, _, d| {
            assert_eq!(summary.count, 2);
            d.evaluated_here();
        })
        .finish_commit();
    // WHEN: the same root prepares both declarations without executing an unused dependency.
    let (report, counts) = run(
        &[
            ("content.data-change", &unavailable),
            ("content.cdc.rearrangement", &ready),
        ],
        b"{\"add\":{\"size\":9223372036854775807}}\n{\"add\":{\"size\":1}}\n",
        None,
    );
    // THEN: provider qualification stays local and the independent exact COUNT executes once.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|coverage| coverage.rule == "content.data-change"
                && coverage.disposition == Disposition::Blocked)
    );
    assert_eq!(counts.retained, 1);
    assert_eq!(counts.executed_aggregates, vec![1]);
    assert_eq!(counts.decodes, 1);
}

fn alias_add(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    let schema = crate::lint::structure::action_schema()?;
    let schema = StructType::try_from_arrow(&crate::lint::structure::nullable_schema(&schema))?;
    let field = schema.field("add").unwrap().clone().with_name("x");
    input.project(
        Expression::struct_from([col!("add")]),
        Arc::new(StructType::try_new([field])?),
    )
}

fn alias_sum(input: PlanBuilder) -> KernelResult<Plan> {
    alias_add(input)?
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("x.size")), "total"))?
        .build()
}

fn alias_presence(input: PlanBuilder) -> KernelResult<Plan> {
    alias_add(input)?
        .filter(col!("x").is_not_null())?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

fn join_count(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .semi_join(
            PlanBuilder::values(
                schema_ref! { not_null "key": LONG },
                vec![vec![1_i64.into()]],
            )?,
            [column_name!("add.size")],
            [column_name!("key")],
        )?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

fn build_join_count(input: PlanBuilder) -> KernelResult<Plan> {
    PlanBuilder::values(
        schema_ref! { not_null "key": LONG },
        vec![vec![1_i64.into()]],
    )?
    .semi_join(input, [column_name!("key")], [column_name!("add.size")])?
    .aggregate_ungrouped(|a| a.count_star())?
    .build()
}

fn prefix_count(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .prefix_sum(column_name!("add.size"), "offset")?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

#[rstest::rstest]
#[case::projected_size(alias_sum, true)]
#[case::probe_key(join_count, false)]
#[case::build_key(build_join_count, false)]
#[case::prefix_operand(prefix_count, false)]
fn aggregate_intermediate_dependencies_gate_unknowns_without_hiding_known_siblings(
    #[case] query: super::BuildQuery,
    #[case] sum: bool,
    #[values(false, true)] unknown: bool,
) {
    // GIVEN: size is missing, or independently known beside an unrelated malformed path.
    let bytes = if unknown {
        b"{\"add\":{\"path\":\"a\"}}\n".as_slice()
    } else {
        b"{\"add\":{\"size\":1,\"path\":false}}\n".as_slice()
    };
    let scalar = visit_commits()
        .aggregate::<LongSum>(query)
        .on_commit(|s, _, d| {
            assert_eq!(s.total, Some(1));
            d.evaluated_here();
        })
        .finish_commit();
    let rows = visit_commits()
        .aggregate::<Count>(query)
        .on_commit(|s, _, d| {
            assert_eq!(s.count, 1);
            d.evaluated_here();
        })
        .finish_commit();
    let check: &dyn Finished = if sum { &scalar } else { &rows };
    // WHEN: the aggregate consumes a projected field, either join side, or a prefix operand.
    let (report, counts) = run(&[("content.data-change", check)], bytes, None);
    // THEN: missing contributors gap before execution; only the requested known field is needed.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.data-change"
                && c.disposition
                    == if unknown {
                        Disposition::Blocked
                    } else {
                        Disposition::Evaluated
                    }),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.executed_aggregates.len(), usize::from(!unknown));
    assert_eq!(counts.decodes, usize::from(!unknown));
}

#[test]
fn aggregate_projected_struct_presence_does_not_require_its_unknown_children() {
    // GIVEN: the Add object is present even though its required size cannot be classified.
    let check = visit_commits()
        .aggregate::<Count>(alias_presence)
        .on_commit(|s, _, d| {
            assert_eq!(s.count, 1);
            d.evaluated_here();
        })
        .finish_commit();
    // WHEN: only the aliased object's presence affects filtering and COUNT.
    let (report, counts) = run(
        &[("content.data-change", &check)],
        b"{\"add\":{\"size\":false}}\n",
        None,
    );
    // THEN: no descendant uncertainty turns an independently known object into an unknown object.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.data-change" && c.disposition == Disposition::Evaluated),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.decodes, 1);
}

#[derive(ToSchema, TryFromStructData)]
struct NullableDv {
    storage_type: Option<String>,
    path_or_inline_dv: Option<String>,
    offset: Option<i32>,
    size_in_bytes: Option<i32>,
    cardinality: Option<i64>,
}

#[derive(ToSchema, TryFromStructData)]
struct DvValue {
    total: Option<NullableDv>,
}

fn dv_input(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    let schema = crate::lint::structure::action_schema()?;
    let schema = StructType::try_from_arrow(&crate::lint::structure::nullable_schema(&schema))?;
    let field = schema
        .field_at(&column_name!("add.deletionVector"))?
        .clone()
        .with_name("dv");
    input.project(
        Expression::struct_from([col!("add.deletionVector")]),
        Arc::new(StructType::try_new([field])?),
    )
}

fn dv_value(input: PlanBuilder) -> KernelResult<Plan> {
    dv_input(input)?
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::first_non_null(column_name!("dv")), "total"))?
        .build()
}

fn dv_presence(input: PlanBuilder) -> KernelResult<Plan> {
    dv_input(input)?
        .filter(col!("dv").is_not_null())?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

#[rstest::rstest]
#[case::known(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"i","pathOrInlineDv":"a","#,
        r#""sizeInBytes":1,"cardinality":1}}}"#,
    ).as_bytes(),
    false, true,
)]
#[case::unknown_child(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"i","pathOrInlineDv":"a","#,
        r#""sizeInBytes":1,"cardinality":false}}}"#,
    ).as_bytes(),
    true, true,
)]
#[case::absent(br#"{"add":{}}"#.as_slice(), false, false)]
fn aggregate_whole_struct_value_and_presence_have_distinct_dependencies(
    #[case] bytes: &[u8],
    #[case] unknown: bool,
    #[case] present: bool,
    #[values(false, true)] presence_only: bool,
) {
    // GIVEN: an optional DV is absent, known, or present with an unreadable required child.
    let value = visit_commits()
        .aggregate::<DvValue>(dv_value)
        .on_commit(|s, _, d| {
            assert!(
                !unknown,
                "unknown child reached the standard optional decoder"
            );
            assert_eq!(s.total.is_some(), present);
            if let Some(dv) = &s.total {
                assert_eq!(
                    (&dv.storage_type, &dv.path_or_inline_dv),
                    (&Some("i".into()), &Some("a".into()))
                );
                assert_eq!(
                    (dv.offset, dv.size_in_bytes, dv.cardinality),
                    (None, Some(1), Some(1))
                );
            }
            d.evaluated_here();
        })
        .finish_commit();
    let presence = visit_commits()
        .aggregate::<Count>(dv_presence)
        .on_commit(|s, _, d| {
            assert_eq!(s.count, i64::from(present));
            d.evaluated_here();
        })
        .finish_commit();
    let check: &dyn Finished = if presence_only { &presence } else { &value };
    // WHEN: the query consumes the projected struct's value or just its classified presence.
    let (report, counts) = run(&[("content.data-change", check)], bytes, None);
    // THEN: substituted child NULLs never decode as known, and real optional absence stays legal.
    let blocked = unknown && !presence_only;
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.data-change"
                && c.disposition
                    == if blocked {
                        Disposition::Blocked
                    } else {
                        Disposition::Evaluated
                    }),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.decodes, usize::from(!blocked));
}

fn union_sum(input: PlanBuilder) -> KernelResult<Plan> {
    let schema = schema_ref! { nullable "value": LONG };
    let original = input.project(Expression::struct_from([col!("add.size")]), schema.clone())?;
    let literal = PlanBuilder::values(schema, vec![vec![9_i64.into()]])?;
    PlanBuilder::union_all([original, literal])?
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("value")), "total"))?
        .build()
}

#[rstest::rstest]
#[case::known(br#"{"add":{"size":1,"path":false}}"#.as_slice(), false)]
#[case::unknown(br#"{"add":{"path":"a"}}"#.as_slice(), true)]
fn aggregate_union_keeps_original_dependencies_separate_from_literal_rows(
    #[case] bytes: &[u8],
    #[case] unknown: bool,
) {
    // GIVEN: a union combines a projected original size with an independent literal value.
    let check = visit_commits()
        .aggregate::<LongSum>(union_sum)
        .on_commit(|s, _, d| {
            assert_eq!(s.total, Some(10));
            d.evaluated_here();
        })
        .finish_commit();
    // WHEN: dependencies cross both UnionAll inputs and the original's projection.
    let (report, counts) = run(&[("content.data-change", &check)], bytes, None);
    // THEN: literal rows cannot turn an unknown original contributor into a completed sum of nine.
    assert!(
        !matches!(report.execution(), Execution::Failed(_)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.data-change"
                && c.disposition
                    == if unknown {
                        Disposition::Blocked
                    } else {
                        Disposition::Evaluated
                    }),
        "{}",
        report.to_text()
    );
    assert_eq!(counts.decodes, usize::from(!unknown));
}

fn eager_project_count(input: PlanBuilder) -> KernelResult<Plan> {
    input
        .project(
            Expression::struct_from([col!("add.size") + lit(i64::MAX)]),
            schema_ref! { nullable "unused": LONG },
        )?
        .aggregate_ungrouped(|a| a.count_star())?
        .build()
}

fn disconnected_eager_count(input: PlanBuilder) -> KernelResult<Plan> {
    let mut plan = eager_project_count(input)?;
    let project = plan.nodes.len() - 2;
    let upstream = plan.nodes[project].inputs.clone();
    plan.nodes.last_mut().unwrap().inputs = upstream;
    Ok(plan)
}

#[rstest::rstest]
#[case::known_overflow(br#"{"add":{"size":1}}"#.as_slice(), false)]
#[case::unknown_contributor(br#"{"add":{"path":"a"}}"#.as_slice(), true)]
fn aggregate_eager_project_dependencies_are_required_even_for_unused_columns(
    #[case] bytes: &[u8],
    #[case] unknown: bool,
    #[values(false, true)] disconnected: bool,
) {
    // GIVEN: an eager projected addition overflows for size=1, but a filler NULL would mask it.
    let check = visit_commits()
        .aggregate::<Count>(if disconnected {
            disconnected_eager_count
        } else {
            eager_project_count
        })
        .on_commit(|s, _, _| panic!("unused projected computation certified COUNT {}", s.count))
        .finish_commit();
    // WHEN: the terminal COUNT does not reference the computed output column.
    let (report, counts) = run(&[("content.data-change", &check)], bytes, None);
    // THEN: unknown input gaps before execution; known arithmetic failure stays operational.
    assert_eq!(
        matches!(report.execution(), Execution::Failed(_)),
        !unknown,
        "{}",
        report.to_text()
    );
    assert_eq!(counts.executed_aggregates.len(), usize::from(!unknown));
    assert_eq!(counts.decodes, 0);
    if unknown {
        assert!(
            report
                .coverage()
                .iter()
                .any(|c| c.rule == "content.data-change" && c.disposition == Disposition::Blocked),
            "{}",
            report.to_text()
        );
    }
}
