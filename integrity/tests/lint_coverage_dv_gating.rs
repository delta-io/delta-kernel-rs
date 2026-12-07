pub mod common;

use std::collections::BTreeSet;
use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Basis, Config, DiagnosticKind, RawCommit, Severity};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::array::{Int64Array, RecordBatch};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use rstest::rstest;
use serde_json::{Value, json};

const FEATURE: &str = "content.dv.feature";
const CREATION: &str = "content.dv.creation";

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn protocol(supported: bool) -> Value {
    if supported {
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}})
    } else {
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}})
    }
}

fn metadata(flag: Option<&str>) -> Value {
    let mut value: Value = serde_json::from_slice::<Value>(
        common::VALID_COMMIT.split(|b| *b == b'\n').nth(1).unwrap(),
    )
    .unwrap();
    value["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[{
        "name":"id","type":"long","nullable":true,"metadata":{}}]})
        .to_string()
    );
    if let Some(flag) = flag {
        value["metaData"]["configuration"]["delta.enableDeletionVectors"] = json!(flag);
    }
    value
}

fn add(indices: &[u64]) -> Value {
    let bitmap: RoaringTreemap = indices.iter().copied().collect();
    let mut bytes = 1681511377_u32.to_le_bytes().to_vec();
    bitmap.serialize_into(&mut bytes).unwrap();
    let size = bytes.len();
    bytes.resize(size.next_multiple_of(4), 0);
    json!({"add":{"path":"data.parquet","partitionValues":{},"size":0,
        "modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":10,\"tightBounds\":false}",
        "deletionVector":{"storageType":"i","pathOrInlineDv":z85::encode(bytes),
        "sizeInBytes":size,"cardinality":indices.len()}}})
}

fn lines(actions: &[Value]) -> String {
    actions.iter().map(|action| format!("{action}\n")).collect()
}

fn assert_original_sources(commits: &[(u64, String)], report: &lint::Report) {
    for source in report
        .sources()
        .iter()
        .filter(|s| s.id.source.ends_with(".json"))
    {
        let (_, input) = commits
            .iter()
            .find(|(v, _)| *v == source.id.version)
            .unwrap();
        assert!(input.as_bytes()[source.id.byte_offset..].starts_with(&source.bytes));
    }
}

fn local(name: &str, commits: Vec<(u64, Vec<Value>)>, target: u64) -> lint::Report {
    local_with(name, commits, target, |input| input)
}

fn local_with(
    _name: &str,
    mut commits: Vec<(u64, Vec<Value>)>,
    target: u64,
    patch: impl Fn(String) -> String,
) -> lint::Report {
    let table = tempfile::tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..10))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut paths = BTreeSet::new();
    let mut inputs = Vec::new();
    for (version, actions) in &mut commits {
        for action in actions.iter_mut() {
            if let Some(add) = action.get_mut("add") {
                paths.insert(add["path"].as_str().unwrap().to_string());
                if add["size"] == json!(0) {
                    add["size"] = json!(bytes.len());
                }
            }
        }
        let input = patch(lines(actions));
        fs::write(
            table.path().join(format!("_delta_log/{version:020}.json")),
            &input,
        )
        .unwrap();
        inputs.push((*version, input));
    }
    for path in paths {
        fs::write(table.path().join(path), &bytes).unwrap();
    }
    let report = lint::inspect_local(table.path().to_str().unwrap(), target, &config()).unwrap();
    assert_original_sources(&inputs, &report);
    report
}

fn expect(report: lint::Report, violation: bool, gap: bool) {
    let observations = common::RuleObservations::new(report, &[FEATURE, CREATION]);
    for finding in observations.findings() {
        assert_eq!(finding.basis, Basis::Protocol);
        assert_eq!(finding.severity, Severity::Error);
        for origin in finding.primary.iter().chain(finding.related.iter()) {
            assert!(
                observations.sources().iter().any(|s| s.id == origin.source)
                    || (origin.source.source == "native-arrow" && origin.span.is_none())
            );
        }
    }
    assert_eq!(
        observations.has_violations(),
        violation,
        "{}",
        observations.to_text()
    );
    assert_eq!(
        observations
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked),
        gap,
        "{}",
        observations.to_text()
    );
    assert_eq!(
        observations.is_complete(),
        !gap,
        "{}",
        observations.to_text()
    );
    assert_eq!(observations.exit_code(), u8::from(violation || gap));
}

#[rstest]
#[case::supported_disabled(true, Some("false"), true)]
#[case::supported_property_absent(true, None, true)]
#[case::supported_enabled(true, Some("true"), false)]
#[case::unsupported_protocol(false, Some("false"), true)]
fn new_local_dv_creation_requires_activation(
    #[case] support: bool,
    #[case] flag: Option<&str>,
    #[case] violation: bool,
) {
    // GIVEN: a version-zero add introduces a valid, nonempty inline DV and a real Parquet file.
    let name = format!("new_local_{support}_{flag:?}");
    // WHEN: local inspection provides canonical configuration and independent physical metadata.
    let report = local(
        &name,
        vec![(0, vec![protocol(support), metadata(flag), add(&[1])])],
        0,
    );
    // THEN: new creation requires activation; protocol support alone is insufficient.
    assert!(
        !report.findings().iter().any(|f| matches!(
            f.rule.as_str(),
            "content.dv.bytes"
                | "content.dv.fields"
                | "content.dv.cardinality"
                | "content.dv.bounds"
        ) && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    expect(report, violation, !support);
}

fn remove(old: &Value) -> Value {
    let mut value = json!({"remove":{"path":old["add"]["path"],
        "deletionTimestamp":1,"dataChange":true}});
    if let Some(dv) = old["add"].get("deletionVector") {
        value["remove"]["deletionVector"] = dv.clone();
    }
    value
}

#[rstest]
#[case::flag_enabled(false)]
#[case::support_and_flag_enabled(true)]
fn same_commit_enables_creation_in_either_action_order(
    #[case] upgrade: bool,
    #[values(false, true)] reversed: bool,
) {
    // GIVEN: the preceding table has no files and creation is disabled.
    let initial = vec![protocol(!upgrade), metadata(Some("false"))];
    let mut selected = vec![metadata(Some("true")), add(&[1])];
    if upgrade {
        selected.push(protocol(true));
    }
    if reversed {
        selected.reverse();
    }
    // WHEN: the effective whole-commit P&M enables the new DV before interpreting its actions.
    let report = local(
        &format!("same_commit_enable_{upgrade}_{reversed}"),
        vec![(0, initial), (1, selected)],
        1,
    );
    // THEN: property and protocol line ordering cannot make this creation illegal or unknown.
    expect(report, false, false);
}

#[rstest]
#[case::new_dv_on_plain_file(false)]
#[case::replace_existing_dv(true)]
fn replacement_creates_a_different_dv_only_when_enabled(
    #[case] had_dv: bool,
    #[values(false, true)] enabled: bool,
    #[values(false, true)] reversed: bool,
) {
    // GIVEN: the old logical file has either no DV or the known bitmap containing row one.
    let mut old = add(&[1]);
    if !had_dv {
        old["add"].as_object_mut().unwrap().remove("deletionVector");
    }
    let initial = vec![protocol(true), metadata(Some("true")), old.clone()];
    let flag = if enabled { "true" } else { "false" };
    let mut selected = vec![metadata(Some(flag)), remove(&old), add(&[1, 2])];
    if reversed {
        selected.reverse();
    }
    // WHEN: a valid remove/add replacement introduces distinct, independently encoded DV bytes.
    let report = local(
        &format!("replace_{had_dv}_{enabled}_{reversed}"),
        vec![(0, initial), (1, selected)],
        1,
    );
    // THEN: support and an older enabled state cannot authorize creation after disablement.
    expect(report, !enabled, false);
}

#[rstest]
#[case::retained_snapshot("retained")]
#[case::statistics_only_readd("stats")]
#[case::remove_existing_dv("remove")]
fn disabling_creation_keeps_existing_references_legal(
    #[case] operation: &str,
    #[values(false, true)] remove_property: bool,
) {
    // GIVEN: the exact logical file and bitmap were committed while DV creation was enabled.
    let old = add(&[1]);
    let initial = vec![protocol(true), metadata(Some("true")), old.clone()];
    let mut selected = vec![metadata(if remove_property { None } else { Some("false") })];
    if operation == "stats" {
        let mut retained = old.clone();
        retained["add"]["dataChange"] = json!(false);
        retained["add"]["stats"] = json!("{\"tightBounds\":false,\"numRecords\":10}");
        selected.push(json!({"commitInfo":{"operation":"COMPUTE STATS"}}));
        selected.push(retained);
    } else if operation == "remove" {
        selected.push(remove(&old));
    }
    // WHEN: the selected commit disables or removes activation without creating a new DV.
    let report = local(
        &format!("retain_{operation}_{remove_property}"),
        vec![(0, initial), (1, selected)],
        1,
    );
    // THEN: disabled creation is not a ban on existing logical identities or tombstones.
    expect(report, false, false);
}

#[rstest]
fn qualified_restore_reuses_historical_dv_without_creation(
    #[values(false, true)] intervening_dv: bool,
    #[values(false, true)] remove_property: bool,
) {
    // GIVEN: the historical target records bitmap A; the next commit removes or replaces it.
    let old = add(&[1]);
    let replacement = add(&[1, 2]);
    let initial = vec![protocol(true), metadata(Some("true")), old.clone()];
    let mut middle = vec![remove(&old)];
    if intervening_dv {
        middle.push(replacement.clone());
    }
    let mut selected = vec![
        metadata(if remove_property { None } else { Some("false") }),
        json!({"commitInfo":{"operation":"RESTORE","operationParameters":{"version":"0"}}}),
        old,
    ];
    if intervening_dv {
        selected.push(remove(&replacement));
    }
    // WHEN: RESTORE names version zero and reuses its exact prior path and descriptor bytes.
    let report = local(
        &format!("restore_{intervening_dv}_{remove_property}"),
        vec![(0, initial), (1, middle), (2, selected)],
        2,
    );
    // THEN: historical reuse is legal even if the immediately preceding logical identity differs.
    expect(report, false, false);
}

#[rstest]
#[case::supported(true)]
#[case::missing_reader_feature(false)]
fn malformed_activation_keeps_independent_protocol_contradictions(#[case] support: bool) {
    // GIVEN: an invalid property prevents configuration construction, but protocol lists are known.
    let mut governing = protocol(true);
    if !support {
        governing["protocol"]["readerFeatures"] = json!([]);
    }
    // WHEN: the malformed property's own uncertainty is kept separate from protocol membership.
    let report = local(
        &format!("malformed_flag_{support}"),
        vec![(
            0,
            vec![governing, metadata(Some("not-a-boolean")), add(&[1])],
        )],
        0,
    );
    // THEN: uncertainty is a gap, and a definite missing reader feature is still a violation.
    expect(report, !support, true);
}

#[rstest]
fn ambiguous_activation_does_not_select_a_property_winner(#[values(false, true)] reversed: bool) {
    // GIVEN: the same decoded configuration key has both true and false source occurrences.
    let values = vec![
        protocol(true),
        metadata(Some("duplicate-marker")),
        add(&[1]),
    ];
    let replacement = if reversed {
        r#""delta.enableDeletionVectors":"true","delta.enableDeletionVectors":"false""#
    } else {
        r#""delta.enableDeletionVectors":"false","delta.enableDeletionVectors":"true""#
    };
    // WHEN: local inspection receives the original duplicate members in either order.
    let report = local_with(
        &format!("ambiguous_flag_{reversed}"),
        vec![(0, values)],
        0,
        |input| {
            input.replace(
                r#""delta.enableDeletionVectors":"duplicate-marker""#,
                replacement,
            )
        },
    );
    // THEN: unknown activation cannot become an invented violation or completed creation proof.
    expect(report, false, true);
}

#[test]
fn incomplete_history_cannot_classify_a_dv_as_new_or_retained() {
    // GIVEN: version one is absent, so it could have introduced the now-observed DV.
    let commits = vec![
        (0, vec![protocol(true), metadata(Some("false"))]),
        (2, vec![add(&[1])]),
    ];
    // WHEN: the selected commit references a DV with supported protocol but incomplete provenance.
    let report = local("missing_original_one", commits, 2);
    // THEN: creation classification stays blocked without alleging that existing DVs are illegal.
    expect(report, false, true);
}

#[rstest]
fn configuration_unavailable_frontends_retain_protocol_and_descriptor_checks(
    #[values("raw", "arrow")] backend: &str,
) {
    // GIVEN: the public frontend lacks a table URL, but reader support is independently absent.
    let mut governing = protocol(true);
    governing["protocol"]["readerFeatures"] = json!([]);
    let mut invalid = add(&[1]);
    invalid["add"]["deletionVector"]["sizeInBytes"] = json!(-1);
    let input = lines(&[governing, metadata(Some("not-a-boolean")), invalid]);
    // WHEN: raw or canonical Arrow inspection sees the same independently usable contradictions.
    let report = if backend == "raw" {
        lint::inspect_commits(&[RawCommit::new(0, input.clone())], 0, &config()).unwrap()
    } else {
        let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&input))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &config())
    };
    assert_original_sources(&[(0, input)], &report);
    // THEN: unsupported configuration neither hides reader membership nor negative descriptor size.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.dv.fields" && f.kind == DiagnosticKind::Violation)
    );
    expect(report, true, true);
}

#[test]
fn known_governing_pm_does_not_close_missing_dv_provenance() {
    // GIVEN: version one is missing, but version two reestablishes valid whole-commit P&M.
    let commits = vec![
        (0, vec![protocol(true), metadata(Some("false"))]),
        (2, vec![protocol(true), metadata(Some("false")), add(&[1])]),
    ];
    // WHEN: configuration is usable while the missing commit could have introduced this DV.
    let report = local("missing_history_known_pm", commits, 2);
    // THEN: source-supported protocol checks cannot certify whether creation was enabled.
    expect(report, false, true);
}

#[test]
fn retained_identity_does_not_require_interpreting_malformed_creation_flag() {
    // GIVEN: a known descriptor is reused by a statistics-only update, without DV creation.
    let old = add(&[1]);
    let mut retained = old.clone();
    retained["add"]["dataChange"] = json!(false);
    let commits = vec![
        (0, vec![protocol(true), metadata(Some("true")), old]),
        (
            1,
            vec![
                metadata(Some("not-a-boolean")),
                json!({"commitInfo":{"operation":"COMPUTE STATS"}}),
                retained,
            ],
        ),
    ];
    // WHEN: the prior path and exact descriptor provide the independent historical witness.
    let report = local("retained_malformed_flag", commits, 1);
    // THEN: an unrelated unusable creation flag cannot make an established retained DV illegal.
    expect(report, false, false);
}

fn native_or_raw(input: &str, version: u64, native: bool) -> lint::Report {
    if !native {
        return lint::inspect_commits(&[RawCommit::new(version, input)], version, &config())
            .unwrap();
    }
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    lint::inspect_arrow(&batches, version, &config())
}

#[rstest]
fn native_and_raw_creation_use_only_the_qualified_before_phase(
    #[values(false, true)] native: bool,
    #[values(0, 3)] version: u64,
) {
    // GIVEN: valid same-commit P&M disables creation; only version zero has an empty known prefix.
    let input = lines(&[protocol(true), metadata(Some("false")), add(&[1])]);
    // WHEN: either original-evidence frontend runs the registered typed BEFORE assertion.
    let report = native_or_raw(&input, version, native);
    assert_original_sources(&[(version, input)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);
    // THEN: initial absence proves new creation, while a later source cannot prove its own history.
    assert_eq!(
        observed.has_violations(),
        version == 0,
        "{}",
        observed.to_text()
    );
    assert_eq!(
        observed.is_complete(),
        version == 0,
        "{}",
        observed.to_text()
    );
}

#[rstest]
#[case::percent_encoded("data%2Eparquet", "i")]
#[case::relative_dot("./data.parquet", "i")]
#[case::external_object("data.parquet", "p")]
fn unproved_file_identity_does_not_claim_dv_creation(
    #[case] path: &str,
    #[case] storage: &str,
    #[values(false, true)] enabled: bool,
) {
    // GIVEN: identity requires URI or external-object interpretation beyond the original key index.
    let mut selected = add(&[1]);
    selected["add"]["path"] = json!(path);
    selected["add"]["deletionVector"]["storageType"] = json!(storage);
    if storage == "p" {
        selected["add"]["deletionVector"]["pathOrInlineDv"] = json!("file:///unknown.dv");
    }
    let input = lines(&[
        protocol(true),
        metadata(Some(if enabled { "true" } else { "false" })),
        selected,
    ]);
    // WHEN: raw inspection avoids acquiring any bitmap or object to guess identity.
    let report = native_or_raw(&input, 0, false);
    assert_original_sources(&[(0, input)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);
    // THEN: true original bootstrap proves creation independently of URI equivalence.
    assert_eq!(
        observed.has_violations(),
        !enabled,
        "{}",
        observed.to_text()
    );
    assert!(observed.is_complete(), "{}", observed.to_text());
    assert!(
        !observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        "{}",
        observed.to_text()
    );
}

#[rstest]
fn unrelated_invalid_schema_does_not_gate_a_qualified_creation_flag(
    #[values(false, true)] enabled: bool,
) {
    // GIVEN: metadata's schema string is invalid, but its own creation property is qualified.
    let mut meta = metadata(Some(if enabled { "true" } else { "false" }));
    meta["metaData"]["schemaString"] = json!("not a schema document");
    let input = lines(&[protocol(true), meta, add(&[1])]);
    // WHEN: the narrow provider queries activation without full TableConfiguration construction.
    let report = native_or_raw(&input, 0, false);
    assert_original_sources(&[(0, input)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);
    // THEN: the known Boolean decides creation independently of the unusable schema.
    assert_eq!(
        observed.has_violations(),
        !enabled,
        "{}",
        observed.to_text()
    );
    assert!(observed.is_complete(), "{}", observed.to_text());
}

#[test]
fn ambiguous_historical_add_retains_all_witnesses_in_the_creation_gap() {
    // GIVEN: the preceding version contains two occurrences of the same original logical identity.
    let old = add(&[1]);
    let initial = lines(&[
        protocol(true),
        metadata(Some("true")),
        old.clone(),
        old.clone(),
    ]);
    let selected = lines(&[metadata(Some("false")), old]);
    let commits = [
        RawCommit::new(0, initial.clone()),
        RawCommit::new(1, selected.clone()),
    ];
    // WHEN: the existing index supplies its ambiguity barrier to the typed creation check.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    assert_original_sources(&[(0, initial), (1, selected)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);
    // THEN: both conflicting prior witnesses remain related, without asserting new creation.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    let gap = observed
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Blocked)
        .unwrap();
    let prior: BTreeSet<_> = gap
        .related
        .iter()
        .filter(|o| o.source.version == 0)
        .map(|o| o.source.first_line)
        .collect();
    assert_eq!(prior, BTreeSet::from([3, 4]), "{}", observed.to_text());
}

#[rstest]
fn known_activation_discharges_creation_without_classifying_history(
    #[values(false, true)] native: bool,
) {
    // GIVEN: creation is enabled, but a later original observation has no adjacent history.
    let input = lines(&[protocol(true), metadata(Some("true")), add(&[1])]);
    // WHEN: the creation assertion checks a requirement satisfied by either possible history.
    let report = native_or_raw(&input, 3, native);
    assert_original_sources(&[(3, input)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);
    // THEN: activation proves permission without claiming that the missing history is known.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    assert!(observed.is_complete(), "{}", observed.to_text());
}

#[rstest]
#[case::percent_encoded("data%2Eparquet")]
#[case::relative_dot("./data.parquet")]
fn historical_uri_alias_does_not_prove_new_dv_creation(#[case] historical_path: &str) {
    // GIVEN: an enabled original add uses a spelling requiring unsupported URI interpretation.
    let mut old = add(&[1]);
    old["add"]["path"] = json!(historical_path);
    let initial = lines(&[protocol(true), metadata(Some("true")), old]);
    let selected = lines(&[metadata(Some("false")), add(&[1])]);
    let commits = [
        RawCommit::new(0, initial.clone()),
        RawCommit::new(1, selected.clone()),
    ];

    // WHEN: raw inspection sees a safe current spelling without interpreting either as a path.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    assert_original_sources(&[(0, initial), (1, selected)], &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);

    // THEN: the literal miss is uncertain and retains the actual historical path witness.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    let gap = observed
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Blocked)
        .unwrap();
    assert!(
        gap.primary.iter().chain(gap.related.iter()).any(|o| {
            o.source.version == 0
                && o.source.first_line == 3
                && observed.sources().iter().any(|s| {
                    s.id == o.source && String::from_utf8_lossy(&s.bytes).contains(historical_path)
                })
        }),
        "{}",
        observed.to_text()
    );
    assert!(!observed.is_complete(), "{}", observed.to_text());
}

#[rstest]
#[case::percent_encoded("data%2Eparquet")]
#[case::relative_dot("./data.parquet")]
fn historical_uri_alias_permission_preserves_independent_proofs(
    #[case] historical_path: &str,
    #[values("active", "removed", "restore")] history: &str,
    #[values("false", "malformed", "true")] flag: &str,
) {
    // GIVEN: a qualified original add has an unsupported spelling, even after its removal.
    let mut old = add(&[1]);
    old["add"]["path"] = json!(historical_path);
    let initial = lines(&[protocol(true), metadata(Some("true")), old.clone()]);
    let mut inputs = vec![(0, initial)];
    if history != "active" {
        inputs.push((1, lines(&[remove(&old)])));
    }
    let target = if history == "active" { 1 } else { 2 };
    let mut selected = vec![metadata(Some(flag)), add(&[1])];
    if history == "restore" {
        selected.push(json!({"commitInfo":{"operation":"RESTORE",
            "operationParameters":{"version":"0"}}}));
    }
    inputs.push((target, lines(&selected)));
    let commits: Vec<_> = inputs
        .iter()
        .map(|(v, s)| RawCommit::new(*v, s.as_str()))
        .collect();

    // WHEN: original raw commits supply history without filesystem or URI normalization.
    let report = lint::inspect_commits(&commits, target, &config()).unwrap();
    assert_original_sources(&inputs, &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);

    // THEN: true activation needs no identity proof; other flags preserve the prior path witness.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    assert_eq!(
        observed.is_complete(),
        flag == "true",
        "{}",
        observed.to_text()
    );
    if flag == "true" {
        assert!(observed.findings().is_empty(), "{}", observed.to_text());
    } else {
        let gap = observed
            .findings()
            .iter()
            .find(|f| f.kind == DiagnosticKind::Blocked)
            .unwrap();
        assert!(
            gap.primary.iter().chain(gap.related.iter()).any(|o| {
                o.source.version == 0
                    && o.source.first_line == 3
                    && observed.sources().iter().any(|s| {
                        s.id == o.source
                            && String::from_utf8_lossy(&s.bytes).contains(historical_path)
                    })
            }),
            "{}",
            observed.to_text()
        );
    }
}

#[rstest]
#[case::new_without_alias("other.parquet", "false", false, true)]
#[case::known_reuse("data.parquet", "malformed", false, false)]
#[case::known_reuse_beside_alias("data.parquet", "malformed", true, false)]
#[case::known_reuse_false_beside_alias("data.parquet", "false", true, false)]
fn historical_alias_barrier_does_not_block_independent_positive_or_negative_proofs(
    #[case] historical_path: &str,
    #[case] flag: &str,
    #[case] include_alias: bool,
    #[case] violation: bool,
) {
    // GIVEN: an exact reusable identity or an unrelated safe path precedes the selected add.
    let mut old = add(&[1]);
    old["add"]["path"] = json!(historical_path);
    let mut initial = vec![protocol(true), metadata(Some("true")), old];
    if include_alias {
        let mut alias = add(&[1]);
        alias["add"]["path"] = json!("data%2Eparquet");
        initial.push(alias);
    }
    let inputs = vec![
        (0, lines(&initial)),
        (1, lines(&[metadata(Some(flag)), add(&[1])])),
    ];
    let commits: Vec<_> = inputs
        .iter()
        .map(|(v, s)| RawCommit::new(*v, s.as_str()))
        .collect();

    // WHEN: original-commit inspection queries the shared BEFORE identity analysis.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    assert_original_sources(&inputs, &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);

    // THEN: exact reuse needs no flag; closed safe history still proves a distinct new DV.
    assert_eq!(
        observed.has_violations(),
        violation,
        "{}",
        observed.to_text()
    );
    assert!(observed.is_complete(), "{}", observed.to_text());
    assert!(
        !observed
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn historical_alias_gap_retains_each_unsupported_path_witness() {
    // GIVEN: two earlier adds require distinct unsupported URI interpretations.
    let mut percent = add(&[1]);
    percent["add"]["path"] = json!("data%2Eparquet");
    let mut dot = add(&[1]);
    dot["add"]["path"] = json!("./data.parquet");
    let inputs = vec![
        (
            0,
            lines(&[protocol(true), metadata(Some("true")), percent, dot]),
        ),
        (1, lines(&[metadata(Some("false")), add(&[1])])),
    ];
    let commits: Vec<_> = inputs
        .iter()
        .map(|(v, s)| RawCommit::new(*v, s.as_str()))
        .collect();

    // WHEN: a literal negative lookup cannot discharge unsupported historical spellings.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    assert_original_sources(&inputs, &report);
    let observed = common::RuleObservations::new(report, &[CREATION]);

    // THEN: both real path leaves remain actionable in the local identity gap.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    let gap = observed
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Blocked)
        .unwrap();
    let prior: BTreeSet<_> = gap
        .primary
        .iter()
        .chain(gap.related.iter())
        .filter(|o| o.source.version == 0)
        .map(|o| o.source.first_line)
        .collect();
    assert_eq!(prior, BTreeSet::from([3, 4]), "{}", observed.to_text());
}
