pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::{RuleObservations, VALID_COMMIT};
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::json;

const RULE: &str = "metadata.domain.predecessor";

fn domain(name: &str, removed: bool) -> String {
    json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": removed}})
        .to_string()
}

fn inspect(commits: &[RawCommit], version: u64) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(commits, version, &Config::default()).unwrap(),
        &[RULE],
    )
}

#[test]
fn removal_without_a_prior_domain_record_is_a_consistency_violation() {
    // GIVEN: a complete prefix containing no record for the removed domain.
    let commits = [
        RawCommit::new(0, VALID_COMMIT),
        RawCommit::new(1, domain("app.settings", true)),
    ];
    // WHEN: the current tombstone is inspected through the public core.
    let report = inspect(&commits, 1);
    // THEN: the missing predecessor is an observed consistency violation at the tombstone.
    let violation = report
        .findings()
        .iter()
        .find(|finding| finding.kind == DiagnosticKind::Violation)
        .expect("orphan domain removal must violate");
    assert_eq!(violation.primary.as_ref().unwrap().source.version, 1);
    assert_eq!(violation.basis, lint::Basis::Consistency);
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::bootstrap(0, "", true)]
#[case::matching_record(1, "app.settings", false)]
#[case::different_key(1, "other.settings", true)]
#[case::case_sensitive_key(1, "App.settings", true)]
fn predecessor_requires_the_exact_key_in_an_earlier_commit(
    #[case] target: u64,
    #[case] prior_key: &str,
    #[case] violation: bool,
) {
    // GIVEN: a bootstrap removal or one earlier domain with a known key.
    let mut commits = vec![RawCommit::new(
        0,
        format!(
            "{}\n{}",
            String::from_utf8_lossy(VALID_COMMIT),
            domain(
                if target == 0 {
                    "app.settings"
                } else {
                    prior_key
                },
                target == 0
            ),
        ),
    )];
    if target > 0 {
        commits.push(RawCommit::new(target, domain("app.settings", true)));
    }
    // WHEN: only the selected commit's removal obligations are observed.
    let report = inspect(&commits, target);
    // THEN: neither another key nor the removal itself supplies an earlier matching record.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::prior_active(false)]
#[case::prior_tombstone(true)]
fn earlier_tombstones_count_as_domain_predecessors(#[case] prior_removed: bool) {
    // GIVEN: an earlier matching record, which may itself be a tombstone.
    let commits = [
        RawCommit::new(0, domain("app.settings", prior_removed)),
        RawCommit::new(1, domain("app.settings", true)),
        RawCommit::new(2, domain("app.settings", true)),
    ];
    // WHEN: the repeated removal is inspected, without selecting a prior payload.
    let report = inspect(&commits, 2);
    // THEN: predecessor existence closes; this rule imposes no repeated-remove prohibition.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn same_commit_domain_records_do_not_supply_a_predecessor() {
    // GIVEN: an add and remove appear in one commit after an empty domain history.
    let commits = [
        RawCommit::new(0, VALID_COMMIT),
        RawCommit::new(
            1,
            format!(
                "{}\n{}",
                domain("app.settings", false),
                domain("app.settings", true)
            ),
        ),
    ];
    // WHEN: the removal's prior-record obligation runs.
    let report = inspect(&commits, 1);
    // THEN: action ordering inside that commit cannot supply an earlier commit.
    assert_eq!(report.findings().len(), 1, "{}", report.to_text());
    assert!(report.has_violations());
    assert!(report.is_complete());
}

#[test]
fn inherited_tombstones_are_not_rechecked_as_current_removals() {
    // GIVEN: a preceding orphan tombstone and no current domain action.
    let commits = [
        RawCommit::new(0, domain("app.settings", true)),
        RawCommit::new(1, "{\"commitInfo\":{}}"),
    ];
    // WHEN: the later commit is selected.
    let report = inspect(&commits, 1);
    // THEN: this commit has no new predecessor obligation.
    assert!(report.findings().is_empty());
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::missing_prefix(false, false)]
#[case::known_before_gap(true, false)]
#[case::known_after_gap(true, true)]
fn positive_predecessor_witnesses_survive_missing_history(
    #[case] known: bool,
    #[case] after_gap: bool,
) {
    // GIVEN: missing version 1, with an optional matching record before or after the gap.
    let commits = [
        RawCommit::new(
            0,
            if known && !after_gap {
                domain("app.settings", false)
            } else {
                "{}".into()
            },
        ),
        RawCommit::new(
            2,
            if after_gap {
                domain("app.settings", false)
            } else {
                "{\"commitInfo\":{}}".into()
            },
        ),
        RawCommit::new(3, domain("app.settings", true)),
    ];
    // WHEN: predecessor existence is checked in the current commit.
    let report = inspect(&commits, 3);
    // THEN: positive witnesses remain valid, but missing history cannot prove absence.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.findings().is_empty(), known, "{}", report.to_text());
    if !known {
        assert!(
            report
                .findings()
                .iter()
                .all(|finding| finding.kind == DiagnosticKind::Blocked)
        );
    }
}

#[rstest::rstest]
#[case::unclassified("not JSON")]
#[case::unknown_domain(r#"{"domainMetadata":{"configuration":"{}","removed":false}}"#)]
#[case::ambiguous_domain(concat!(
    r#"{"domainMetadata":{"domain":"other","domain":"app.settings","#,
    r#""configuration":"{}","removed":false}}"#,
))]
#[case::duplicate_outer(concat!(
    r#"{"domainMetadata":{"domain":"app.settings","configuration":"{}","removed":false},"#,
    r#""domainMetadata":{"domain":"app.settings","configuration":"{}","removed":false}}"#,
))]
fn ambiguous_history_blocks_only_negative_predecessor_conclusions(
    #[case] uncertain: &str,
    #[values(false, true)] known: bool,
) {
    // GIVEN: an uncertain historical record and, optionally, an independent matching witness.
    let commits = [
        RawCommit::new(
            0,
            if known {
                domain("app.settings", false)
            } else {
                "{\"commitInfo\":{}}".into()
            },
        ),
        RawCommit::new(1, uncertain),
        RawCommit::new(2, domain("app.settings", true)),
    ];
    // WHEN: the current removal is evaluated against the prepared history.
    let report = inspect(&commits, 2);
    // THEN: no uncertain alternative is selected, and no known positive witness is erased.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.findings().is_empty(), known, "{}", report.to_text());
}

#[rstest::rstest]
#[case::different_alternatives(false)]
#[case::identical_alternatives(true)]
fn alternative_sources_cannot_supply_a_selected_predecessor(
    #[case] identical: bool,
    #[values(false, true)] independent: bool,
) {
    // GIVEN: two candidate original sources for a version, only one proven domain observation.
    let prior = RawCommit::new(
        0,
        if independent {
            domain("app.settings", false)
        } else {
            "{\"commitInfo\":{}}".into()
        },
    );
    let first = RawCommit::new(1, domain("app.settings", false));
    let second = RawCommit::new(
        1,
        if identical {
            domain("app.settings", false)
        } else {
            domain("other", false)
        },
    );
    let commits = [
        prior,
        first,
        second,
        RawCommit::new(2, domain("app.settings", true)),
    ];
    // WHEN: the selected removal needs an earlier qualified record.
    let report = inspect(&commits, 2);
    // THEN: equality of alternative source contents does not make a source uniquely observed.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(
        report.findings().is_empty(),
        independent,
        "{}",
        report.to_text()
    );
}

#[test]
fn earlier_domain_existence_does_not_require_interpreting_its_payload() {
    // GIVEN: the earlier action's key is qualified, although required payload fields are absent.
    let commits = [
        RawCommit::new(0, r#"{"domainMetadata":{"domain":"app.settings"}}"#),
        RawCommit::new(1, domain("app.settings", true)),
    ];
    // WHEN: the current removal only needs proof that an earlier same-key record exists.
    let report = inspect(&commits, 1);
    // THEN: independent source-shape failures do not erase the observed predecessor key.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn alternative_current_sources_do_not_create_an_orphan_violation() {
    // GIVEN: the target has alternative original sources with domain tombstones.
    let commits = [
        RawCommit::new(0, domain("app.settings", true)),
        RawCommit::new(0, domain("other", true)),
    ];
    // WHEN: the current action cohort cannot be selected uniquely.
    let report = inspect(&commits, 0);
    // THEN: no source alternative is promoted to an established removal violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::ambiguous_key(r#"{"domain":"app.settings","domain":"other","removed":true}"#)]
#[case::ambiguous_flag(r#"{"domain":"app.settings","removed":true,"removed":false}"#)]
#[case::missing_flag(r#"{"domain":"app.settings"}"#)]
fn uncertain_current_fields_do_not_establish_an_orphan_removal(#[case] payload: &str) {
    // GIVEN: an otherwise readable current action with an ambiguous or absent required operand.
    let commits = [RawCommit::new(
        0,
        format!("{{\"domainMetadata\":{payload}}}"),
    )];
    // WHEN: the predecessor predicate reads qualified typed fields.
    let report = inspect(&commits, 0);
    // THEN: source ambiguity blocks the predicate instead of selecting an orphan alternative.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::bootstrap(0, DiagnosticKind::Violation)]
#[case::unavailable_history(4, DiagnosticKind::Blocked)]
fn native_domain_removals_distinguish_bootstrap_from_unavailable_history(
    #[case] version: u64,
    #[case] kind: DiagnosticKind,
) {
    // GIVEN: a canonical native Arrow tombstone with no preceding history supplied.
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(domain("app.settings", true)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the native API runs the same predecessor backend.
    let report = RuleObservations::new(
        lint::inspect_arrow(&batches, version, &Config::default()),
        &[RULE],
    );
    // THEN: only bootstrap can establish the absence of an earlier domain record.
    assert_eq!(report.findings().len(), 1, "{}", report.to_text());
    assert_eq!(report.findings()[0].kind, kind);
}
