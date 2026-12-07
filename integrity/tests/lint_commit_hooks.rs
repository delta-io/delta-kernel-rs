use delta_integrity::lint::{self, Config, DiagnosticKind, Disposition, RawCommit};
use rstest::rstest;

const RULE: &str = "content.commitInfo.data-change";
const ADD: &str =
    r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}}"#;

#[rstest]
fn current_claim_survives_unrelated_info_errors_and_retains_both_original_witnesses(
    #[values(false, true)] bad_parameters: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: the summary and file are readable independently of malformed operation context.
    let info = if bad_parameters {
        r#"{"commitInfo":{"operationParameters":false,"dataChange":false}}"#
    } else {
        r#"{"commitInfo":{"operation":[],"dataChange":false}}"#
    };
    let input = if reverse {
        format!("{ADD}\n{info}\n")
    } else {
        format!("{info}\n{ADD}\n")
    };
    let config = Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    };
    // WHEN: the public original-commit pipeline executes the related hook pass.
    let report = lint::inspect_commits(&[RawCommit::new(0, input.clone())], 0, &config).unwrap();
    // THEN: both original fields remain owned witnesses of the one violated relationship.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == RULE)
        .collect();
    assert_eq!(findings.len(), 1, "{}", report.to_text());
    assert_eq!(findings[0].kind, DiagnosticKind::Violation);
    assert_eq!(findings[0].related.len(), 1);
    for origin in findings[0].primary.iter().chain(&findings[0].related) {
        let source = report
            .sources()
            .iter()
            .find(|s| s.id == origin.source)
            .unwrap();
        assert!(!source.bytes.is_empty());
    }
    assert!(
        report
            .coverage()
            .iter()
            .filter(|c| c.rule == RULE)
            .all(|c| c.disposition == Disposition::Evaluated)
    );
}

#[test]
fn absent_current_info_does_not_inherit_an_earlier_summary_or_local_or_value() {
    // GIVEN: the first commit has a true file flag and false summary; the next has neither.
    let first = format!("{{\"commitInfo\":{{\"dataChange\":false}}}}\n{ADD}\n");
    let config = Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    };
    // WHEN: only the later original commit is selected.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, first), RawCommit::new(1, "")],
        1,
        &config,
    )
    .unwrap();
    // THEN: its optional relationship is absent, rather than inherited or contradicted.
    assert!(
        !report.findings().iter().any(|f| f.rule == RULE),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == RULE && c.disposition == Disposition::Inapplicable)
    );
}
