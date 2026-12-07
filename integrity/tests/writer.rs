use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, Disposition, Execution};
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::schema::schema_ref;
use rstest::rstest;
use test_utils::table_builder::{FeatureSet, LogState, TestTable, TestTableBuilder};
use url::Url;

#[rstest]
#[case::plain(FeatureSet::empty())]
#[case::column_mapping(FeatureSet::new().column_mapping("name"))]
#[case::row_tracking(FeatureSet::new().row_tracking())]
#[case::timestamps(FeatureSet::new().ict())]
#[case::append_only(FeatureSet::new().append_only())]
fn kernel_created_tables_pass_raw_log_inspection(
    #[case] features: FeatureSet,
    #[values(false, true)] content: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: the real Kernel writer creates version zero through existing test helpers.
    let table = TestTableBuilder::new()
        .with_features(features)
        .with_schema(schema_ref! { nullable "id": LONG })
        .with_data(1, 3)
        .build()?;
    // WHEN: the checker uses a declarative executor over the writer's store.
    let config = Config {
        content,
        ..Default::default()
    };
    let report = lint::inspect_table(
        &plan_engine(&table),
        &Url::parse(table.table_root())?,
        0,
        &config,
    )?;
    // THEN: observed contradictions remain failures; coverage gaps remain in the full report.
    assert_eq!(report.execution(), &Execution::Finished);
    assert_eq!(report.scope().resolved_targets, vec![0]);
    assert_eq!(report.config(), &config);
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.coverage().iter().any(|entry| {
        entry.rule == "metadata.protocol.version" && entry.disposition == Disposition::Evaluated
    }));
    if content {
        // Version zero creates the table; file writes occur in subsequent commits.
        for rule in ["content.action.ranges", "content.file.physical"] {
            assert!(
                report.coverage().iter().any(|entry| {
                    entry.rule == rule && entry.disposition == Disposition::Inapplicable
                }),
                "{rule}: {}",
                report.to_text()
            );
        }
    }
    Ok(())
}

#[test]
fn kernel_write_without_operation_mode_has_an_explicit_mode_coverage_gap()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: the test builder's follow-up WRITE records no Append/Overwrite parameter.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_schema(schema_ref! { nullable "id": LONG })
        .with_data(1, 3)
        .build()?;
    // WHEN: operation consistency is derived from the recorded commitInfo, without external intent.
    let config = Config {
        content: true,
        ..Default::default()
    };
    let report = lint::inspect_table(
        &plan_engine(&table),
        &Url::parse(table.table_root())?,
        1,
        &config,
    )?;
    // THEN: the recorded mode gap stays distinct from violations and acquisition failures.
    assert_eq!(report.execution(), &Execution::Finished);
    assert_eq!(report.scope().resolved_targets, vec![1]);
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.operation.write"
            && finding.kind == DiagnosticKind::Blocked
            && finding.observed.contains("mode")
    }));
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_success());
    Ok(())
}

fn plan_engine(table: &TestTable) -> PlanBasedEngine {
    PlanBasedEngine::new(
        None,
        Arc::new(SyncPlanExecutor::new(Some(table.store().clone()))),
    )
}
