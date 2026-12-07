pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;

use common::{RuleObservations, VALID_COMMIT};
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};

#[rstest::rstest]
#[case::missing(b"{\"commitInfo\":{}}\n".as_slice(), 2)]
#[case::present(VALID_COMMIT, 0)]
fn registered_state_checks_independent_table_actions(
    #[case] input: &[u8],
    #[case] expected: usize,
) {
    // GIVEN: a complete bootstrap with either both table actions or neither.
    let commits = [RawCommit::new(0, input.to_vec())];
    // WHEN: the public pipeline executes the actual registered state recipe.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 0, &Config::default()).unwrap(),
        &["metadata.state"],
    );
    // THEN: independently absent protocol and metadata each contradict their own obligation.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), expected, "{}", report.to_text());
    if expected == 2 {
        assert_ne!(violations[0].subject, violations[1].subject);
    }
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::canonical("c6beb08b-75bc-4ab7-86b8-5a465cf204c0", None)]
#[case::compact("c6beb08b75bc4ab786b85a465cf204c0", None)]
#[case::malformed(
    "c6beb08-b75bc4ab7-86b8-5a46-5cf204c0",
    Some(DiagnosticKind::Violation)
)]
#[case::braced(
    "{c6beb08b-75bc-4ab7-86b8-5a465cf204c0}",
    Some(DiagnosticKind::Blocked)
)]
fn registered_id_uses_qualified_strings_beside_rejected_name(
    #[case] id: &str,
    #[case] expected: Option<DiagnosticKind>,
) {
    // GIVEN: a readable identifier beside a name rejected by the full Metadata reader.
    let input = format!("{{\"metaData\":{{\"id\":{id:?},\"name\":false}}}}\n");
    // WHEN: the registered identifier rule inspects the original partial action.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input.clone())], 0, &Config::default()).unwrap(),
        &["metadata.id"],
    );
    // THEN: the known spelling is checked without the unrelated name prerequisite.
    if let Some(kind) = expected {
        assert!(
            report.findings().iter().any(|d| d.kind == kind),
            "{}",
            report.to_text()
        );
    } else {
        assert!(report.findings().is_empty(), "{}", report.to_text());
        assert!(report.is_complete());
    }
    for finding in report.findings() {
        let origin = finding.primary.as_ref().unwrap();
        assert_eq!(
            origin.path.last(),
            Some(&lint::PathSegment::Key("id".into()))
        );
        assert!(
            report
                .sources()
                .iter()
                .any(|s| s.id == origin.source && s.bytes == input.as_bytes())
        );
    }
}

#[rstest::rstest]
#[case::parquet("parquet", false)]
#[case::unsupported("orc", true)]
#[case::case_sensitive("Parquet", true)]
fn registered_format_keeps_support_gap_beside_rejected_name(
    #[case] provider: &str,
    #[case] blocked: bool,
) {
    // GIVEN: a readable provider beside an unrelated invalid metadata name.
    let input =
        format!("{{\"metaData\":{{\"format\":{{\"provider\":{provider:?}}},\"name\":false}}}}\n");
    // WHEN: the actual registered format recipe inspects those independent operands.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &["metadata.format"],
    );
    // THEN: unsupported spelling is a precise gap, without inventing a format violation.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked
    );
    assert!(!report.has_violations());
    if !blocked {
        assert!(report.is_complete());
    }
}

#[rstest::rstest]
#[case::protocol("protocol", r#"{}"#)]
#[case::metadata("metaData", r#"{}"#)]
#[case::domain("domainMetadata", r#"{"domain":"user"}"#)]
#[case::transaction("txn", r#"{"appId":"app"}"#)]
fn registered_uniqueness_retains_every_duplicate_action(#[case] name: &str, #[case] payload: &str) {
    // GIVEN: two partial actions with the same reconciliation key in one original commit.
    let line = format!("{{{name:?}:{payload}}}\n");
    let input = line.repeat(2);
    // WHEN: the actual registered uniqueness rule checks current occurrences.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &["metadata.action.unique"],
    );
    // THEN: both offending action subjects and both original line witnesses survive.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), 2, "{}", report.to_text());
    for finding in findings {
        let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
        assert!(origins.iter().any(|p| p.source.first_line == 1));
        assert!(origins.iter().any(|p| p.source.first_line == 2));
    }
}

#[rstest::rstest]
#[case::sidecar("sidecar")]
#[case::checkpoint_metadata("checkpointMetadata")]
fn registered_context_checks_kind_without_a_valid_payload(#[case] name: &str) {
    // GIVEN: a checkpoint-only action name whose payload is independently malformed.
    let input = format!("{{{name:?}:false}}\n");
    // WHEN: the selected original commit passes the real registered context recipe.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input.clone())], 0, &Config::default()).unwrap(),
        &["metadata.action.context"],
    );
    // THEN: unavailable action fields cannot hide the observed forbidden commit context.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 1, "{}", report.to_text());
    let origin = violations[0].primary.as_ref().unwrap();
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id == origin.source && s.bytes == input.as_bytes())
    );
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::null_id(r#"{"id":null}"#, "metadata.id")]
#[case::number_id(r#"{"id":123}"#, "metadata.id")]
#[case::absent_id(r#"{}"#, "metadata.id")]
#[case::null_provider(r#"{"format":{"provider":null}}"#, "metadata.format")]
#[case::absent_provider(r#"{"format":{}}"#, "metadata.format")]
#[case::bad_format(r#"{"format":false}"#, "metadata.format")]
fn unknown_scalar_inputs_remain_gaps(#[case] payload: &str, #[case] rule: &str) {
    // GIVEN: the scalar needed by a point policy cannot be independently established.
    let input = format!("{{\"metaData\":{payload}}}\n");
    // WHEN: the public registered rule inspects the partial metadata.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &[rule],
    );
    // THEN: a missing usable scalar does not become a fabricated semantic contradiction.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::duplicate_ids(r#"{"id":"bad-a","id":"bad-b"}"#, "metadata.id", 2)]
#[case::duplicate_providers(
    r#"{"format":{"provider":"orc","provider":"delta"}}"#,
    "metadata.format",
    0
)]
#[case::duplicate_formats(
    r#"{"format":{"provider":"orc"},"format":{"provider":"delta"}}"#,
    "metadata.format",
    0
)]
fn repeated_fields_keep_ambiguity_and_every_known_bad_string(
    #[case] payload: &str,
    #[case] rule: &str,
    #[case] violations: usize,
) {
    // GIVEN: repeated fields with two independently readable offending strings.
    let input = format!("{{\"metaData\":{payload}}}\n");
    // WHEN: source recovery supplies each occurrence alongside the ambiguous aggregate.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input.clone())], 0, &Config::default()).unwrap(),
        &[rule],
    );
    // THEN: ambiguity stays visible and no independently readable offending value is discarded.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        violations,
        "{}",
        report.to_text()
    );
    assert!(!report.is_complete());
    if rule == "metadata.format" {
        assert!(
            report
                .findings()
                .iter()
                .filter(|d| d.kind == DiagnosticKind::Blocked)
                .count()
                >= 2
        );
    }
    assert!(report.sources().iter().any(|s| s.bytes == input.as_bytes()));
}

#[rstest::rstest]
#[case::same_name(false)]
#[case::different_names(true)]
fn same_version_source_alternatives_are_not_duplicate_committed_actions(#[case] distinct: bool) {
    // GIVEN: two alternative original sources, each containing one transaction update.
    let input = "{\"txn\":{\"appId\":\"app\",\"version\":1}}\n";
    let first = RawCommit::new(0, input);
    let mut second = RawCommit::new(0, input);
    if distinct {
        second.source = "alternative.json".into();
    }
    // WHEN: the selected version retains both real source cohorts.
    let report = RuleObservations::new(
        lint::inspect_commits(&[first, second], 0, &Config::default()).unwrap(),
        &["metadata.action.unique"],
    );
    // THEN: the unresolved source choice is a gap, not proof of duplicate committed actions.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
}

#[test]
fn known_duplicates_within_one_alternative_survive_other_source_uncertainty() {
    // GIVEN: one source contains two updates, while another contains a separate alternative.
    let input = "{\"txn\":{\"appId\":\"app\",\"version\":\"bad\"}}\n";
    let first = RawCommit::new(0, input.repeat(2));
    let second = RawCommit::new(0, input);
    // WHEN: source-qualified key recovery inspects the selected alternatives.
    let report = RuleObservations::new(
        lint::inspect_commits(&[first, second], 0, &Config::default()).unwrap(),
        &["metadata.action.unique"],
    );
    // THEN: only the two actions from the offending cohort form a duplicate proof.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 2, "{}", report.to_text());
    let cohort = violations[0].primary.as_ref().unwrap().source.occurrence;
    for finding in violations {
        let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
        assert!(origins.iter().all(|p| p.source.occurrence == cohort));
        assert!(origins.iter().any(|p| p.source.first_line == 1));
        assert!(origins.iter().any(|p| p.source.first_line == 2));
    }
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::null(r#"{"appId":null}"#)]
#[case::missing(r#"{}"#)]
#[case::wrong_kind(r#"{"appId":false}"#)]
#[case::duplicate_key(r#"{"appId":"app","appId":"other"}"#)]
fn unknown_reconciliation_keys_never_choose_a_winner(#[case] payload: &str) {
    // GIVEN: one unknown key and an independent readable transaction identity.
    let input = format!("{{\"txn\":{payload}}}\n{{\"txn\":{{\"appId\":\"app\",\"version\":1}}}}\n");
    // WHEN: reconciliation groups only independently qualified action keys.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &["metadata.action.unique"],
    );
    // THEN: the unknown action remains a gap and does not manufacture a duplicate key.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::inherited(1, "bad", "orc", true)]
#[case::replaced(1, "12345678123412341234123456789abc", "parquet", false)]
fn selected_metadata_inputs_distinguish_current_and_inherited(
    #[case] target: u64,
    #[case] id: &str,
    #[case] provider: &str,
    #[case] inherited: bool,
) {
    // GIVEN: a bad predecessor, optionally replaced by independently valid selected metadata.
    let first = RawCommit::new(
        0,
        "{\"metaData\":{\"id\":\"bad\",\"format\":{\"provider\":\"orc\"}}}\n",
    );
    let after = if inherited {
        "{\"commitInfo\":{}}\n".into()
    } else {
        format!("{{\"metaData\":{{\"id\":{id:?},\"format\":{{\"provider\":{provider:?}}}}}}}\n")
    };
    // WHEN: only the selected target's metadata obligations execute.
    let report = RuleObservations::new(
        lint::inspect_commits(
            &[first, RawCommit::new(target, after)],
            target,
            &Config::default(),
        )
        .unwrap(),
        &["metadata.id", "metadata.format"],
    );
    // THEN: inherited witnesses keep their version; a current replacement is checked on its own.
    assert_eq!(report.has_violations(), inherited, "{}", report.to_text());
    if inherited {
        assert!(
            report
                .findings()
                .iter()
                .all(|d| d.primary.as_ref().unwrap().source.version == 0)
        );
    } else {
        assert!(report.findings().is_empty());
    }
}

#[test]
fn selected_context_and_uniqueness_do_not_reaudit_inherited_action_occurrences() {
    // GIVEN: checkpoint-only actions and duplicate transactions exist only in an earlier commit.
    let commits = [
        RawCommit::new(
            0,
            concat!(
                "{\"sidecar\":false}\n",
                "{\"txn\":{\"appId\":\"app\",\"version\":1}}\n",
                "{\"txn\":{\"appId\":\"app\",\"version\":2}}\n",
            ),
        ),
        RawCommit::new(1, "{\"commitInfo\":{}}\n"),
    ];
    // WHEN: the selected target has no current checkpoint-only or keyed actions.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 1, &Config::default()).unwrap(),
        &["metadata.action.context", "metadata.action.unique"],
    );
    // THEN: earlier occurrences do not become selected action-context or multiplicity findings.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn missing_history_does_not_fabricate_initial_table_action_absence() {
    // GIVEN: a non-bootstrap commit without the earlier table state.
    let commits = [RawCommit::new(3, "{\"commitInfo\":{}}\n")];
    // WHEN: the required-table-action recipe inspects the selected state.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 3, &Config::default()).unwrap(),
        &["metadata.state"],
    );
    // THEN: unavailable history blocks both obligations without claiming known absence.
    assert!(!report.has_violations());
    assert!(!report.is_complete());
    assert!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Blocked)
            .count()
            >= 2
    );
}

#[rstest::rstest]
#[case::valid("12345678123412341234123456789abc", "parquet", false)]
#[case::bad_id("bad", "parquet", true)]
#[case::unknown_format("12345678123412341234123456789abc", "orc", false)]
fn native_partial_metadata_uses_independent_typed_strings(
    #[case] id: &str,
    #[case] provider: &str,
    #[case] violation: bool,
) {
    // GIVEN: native metadata has scalar operands beside a wrongly declared name field.
    let input = format!(
        concat!(
            "{{\"metaData\":{{\"id\":{id:?},\"format\":{{\"provider\":{provider:?}}},",
            "\"name\":false}}}}\n"
        ),
        id = id,
        provider = provider
    );
    let batches = native_batches(&input, 1);
    // WHEN: the native public pipeline checks the same registered metadata rules.
    let report = RuleObservations::new(
        lint::inspect_arrow(&batches, 0, &Config::default()),
        &["metadata.id", "metadata.format"],
    );
    // THEN: independent scalar facts survive without inventing original JSON bytes or spans.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "metadata.format"),
        provider != "parquet"
    );
    assert!(
        report
            .findings()
            .iter()
            .flat_map(|d| d.primary.iter().chain(&d.related))
            .all(|p| p.span.is_none() && p.source.source == "native-arrow")
    );
}

#[rstest::rstest]
#[case::one_batch(2)]
#[case::separate_batches(1)]
fn native_batch_fragments_share_the_same_reconciliation_population(#[case] batch_size: usize) {
    // GIVEN: two transaction actions in one supplied native commit, optionally split into batches.
    let input = "{\"txn\":{\"appId\":\"app\",\"version\":\"bad\"}}\n".repeat(2);
    let batches = native_batches(&input, batch_size);
    // WHEN: the native public API inspects the complete supplied commit population.
    let report = RuleObservations::new(
        lint::inspect_arrow(&batches, 0, &Config::default()),
        &["metadata.action.unique"],
    );
    // THEN: batches are fragments rather than mutually exclusive source alternatives.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 2, "{}", report.to_text());
    for finding in violations {
        let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
        assert_eq!(origins.len(), 2);
        if batch_size == 1 {
            assert!(origins.iter().any(|p| p.source.occurrence == 0));
            assert!(origins.iter().any(|p| p.source.occurrence == 1));
        }
    }
}

#[test]
fn native_duplicate_parent_fields_do_not_select_an_identifier() {
    // GIVEN: duplicate native metadata columns with independently contradictory IDs.
    let original = native_batches("{\"metaData\":{\"id\":\"bad\"}}\n", 1).remove(0);
    let field = original.schema().field(0).clone();
    let duplicated = RecordBatch::try_new(
        Arc::new(Schema::new(vec![field.clone(), field])),
        vec![original.column(0).clone(), original.column(0).clone()],
    )
    .unwrap();
    // WHEN: duplicate parent qualification precedes the actual registered ID recipe.
    let report = RuleObservations::new(
        lint::inspect_arrow(&[duplicated], 0, &Config::default()),
        &["metadata.id"],
    );
    // THEN: neither ambiguous parent supplies a selected semantic identifier.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::sidecar("sidecar")]
#[case::checkpoint_metadata("checkpointMetadata")]
fn native_context_checks_observed_kind_despite_a_bad_payload(#[case] name: &str) {
    // GIVEN: a native checkpoint-only action with an explicitly incompatible payload type.
    let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Boolean, true)]));
    let input = format!("{{{name:?}:false}}\n");
    let batches = ReaderBuilder::new(schema)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native pipeline dispatches the same context rule.
    let report = RuleObservations::new(
        lint::inspect_arrow(&batches, 0, &Config::default()),
        &["metadata.action.context"],
    );
    // THEN: typed payload rejection does not conceal the checkpoint-only action name.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        1,
        "{}",
        report.to_text()
    );
}

#[test]
fn every_current_metadata_occurrence_keeps_independent_id_and_provider_findings() {
    // GIVEN: two current metadata actions with different bad identifiers and unsupported providers.
    let input = concat!(
        "{\"metaData\":{\"id\":\"bad-a\",\"format\":{\"provider\":\"orc\"}}}\n",
        "{\"metaData\":{\"id\":\"bad-b\",\"format\":{\"provider\":\"delta\"}}}\n",
    );
    // WHEN: selected governing metadata is ambiguous but individual fields remain readable.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &["metadata.id", "metadata.format"],
    );
    // THEN: every known bad field is retained rather than checking an arbitrary governing action.
    for (rule, kind) in [
        ("metadata.id", DiagnosticKind::Violation),
        ("metadata.format", DiagnosticKind::Blocked),
    ] {
        let findings: Vec<_> = report
            .findings()
            .iter()
            .filter(|d| d.rule == rule && d.kind == kind)
            .collect();
        assert_eq!(findings.len(), 2, "{}", report.to_text());
        assert!(
            findings
                .iter()
                .any(|d| d.primary.as_ref().unwrap().source.first_line == 1)
        );
        assert!(
            findings
                .iter()
                .any(|d| d.primary.as_ref().unwrap().source.first_line == 2)
        );
    }
}

fn native_batches(input: &str, batch_size: usize) -> Vec<RecordBatch> {
    let provider = DataType::Struct(vec![Field::new("provider", DataType::Utf8, true)].into());
    let metadata = DataType::Struct(
        vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("format", provider, true),
            Field::new("name", DataType::Boolean, true),
        ]
        .into(),
    );
    let txn = DataType::Struct(
        vec![
            Field::new("appId", DataType::Utf8, true),
            Field::new("version", DataType::Utf8, true),
        ]
        .into(),
    );
    let schema = Schema::new(vec![
        Field::new("metaData", metadata, true),
        Field::new("txn", txn, true),
    ]);
    ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(batch_size)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}
