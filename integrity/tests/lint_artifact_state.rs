use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

fn state_table() -> TempDir {
    let table = tempfile::tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    table
}

fn write_state_actions(table: &TempDir, name: &str, actions: &[Value]) {
    let bytes = actions
        .iter()
        .map(|action| format!("{action}\n"))
        .collect::<String>();
    fs::write(table.path().join("_delta_log").join(name), bytes).unwrap();
}

fn state_pm() -> Vec<Value> {
    vec![
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}}),
        json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
            "format":{"provider":"parquet","options":{}},
            "schemaString":"{\"type\":\"struct\",\"fields\":[]}",
            "partitionColumns":[],"configuration":{}}}),
    ]
}

fn state_add(path: &str, size: i64) -> Value {
    json!({"add":{"path":path,"size":size,"modificationTime":1,
        "partitionValues":{},"dataChange":true}})
}

fn state_checkpoint(table: &TempDir, version: u64, actions: &[Value]) {
    let mut rows = vec![json!({"checkpointMetadata":{"version":version,
        "tags":{}}})];
    rows.extend_from_slice(actions);
    write_state_actions(
        table,
        &format!("{version:020}.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        &rows,
    );
}

#[rstest]
#[case::missing(vec![], true)]
#[case::exact(vec![state_add("a.parquet", 10)], false)]
fn checkpoint_live_adds_match_independent_originals(
    #[case] checkpoint_files: Vec<Value>,
    #[case] violation: bool,
) {
    // GIVEN: original version zero contains one live file, independently of the checkpoint.
    let table = state_table();
    let mut original = state_pm();
    original.push(state_add("a.parquet", 10));
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = state_pm();
    checkpoint.extend(checkpoint_files);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: production local inspection reads the original log and checkpoint.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: file-set equality depends on original commits, not checkpoint counts or its own CRC.
    let found = report.findings().iter().any(|finding| {
        finding.rule == "checkpoint.state.adds" && finding.kind == DiagnosticKind::Violation
    });
    assert_eq!(found, violation, "{}", report.to_text());
}

#[rstest]
#[case::substituted(vec![state_add("b.parquet", 10)], true)]
#[case::compensating_duplicate(vec![state_add("a.parquet", 10), state_add("a.parquet", 10)], true)]
#[case::exact(vec![state_add("a.parquet", 10), state_add("b.parquet", 10)], false)]
fn checkpoint_exact_add_set_catches_equal_count_substitutions(
    #[case] checkpoint_files: Vec<Value>,
    #[case] violation: bool,
) {
    // GIVEN: two equal-size originals make row counts and total bytes insufficient proof.
    let table = state_table();
    let mut original = state_pm();
    original.extend([state_add("a.parquet", 10), state_add("b.parquet", 10)]);
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = state_pm();
    checkpoint.extend(checkpoint_files);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: the production path compares checkpoint rows with independently replayed keys.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: omission cannot be compensated by a duplicate or same-size replacement.
    assert_eq!(
        state_violation(&report, "adds"),
        violation,
        "{}",
        report.to_text()
    );
}

fn state_violation(report: &lint::Report, family: &str) -> bool {
    report.findings().iter().any(|finding| {
        finding.rule == format!("checkpoint.state.{family}")
            && finding.kind == DiagnosticKind::Violation
    })
}

fn state_remove(path: &str, timestamp: i64) -> Value {
    json!({"remove":{"path":path,"deletionTimestamp":timestamp,"dataChange":true}})
}

#[rstest]
#[case::new_remove(vec![state_remove("a.parquet",20)],false)]
#[case::invented(vec![state_remove("never.parquet",20)],true)]
#[case::stale_payload(vec![state_remove("a.parquet",10)],false)]
#[case::expiry_subset(vec![],false)]
fn checkpoint_removes_are_justified_by_original_history(
    #[case] checkpoint_removes: Vec<Value>,
    #[case] violation: bool,
) {
    // GIVEN: a new remove after an earlier checkpoint must be included in the history index.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_add("a.parquet", 10));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    state_checkpoint(&table, 0, &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[state_remove("a.parquet", 20)],
    );
    let mut checkpoint = state_pm();
    checkpoint.extend(checkpoint_removes);
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: inspection traverses both checkpoint versions and the intervening original commit.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: invented identities fail even with unknown expiry; legitimate subsets remain allowed.
    assert_eq!(
        state_violation(&report, "removes"),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!state_violation(&report, "adds"), "{}", report.to_text());
}

#[rstest]
#[case::expired_remove(false)]
#[case::retained_cancelled_remove(true)]
fn cancelled_remove_never_resurrects_after_readd(#[case] retain_remove: bool) {
    // GIVEN: original add, remove, and re-add leave a live file and no applicable tombstone.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_add("a.parquet", 10));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[state_remove("a.parquet", 20)],
    );
    write_state_actions(
        &table,
        "00000000000000000002.json",
        &[state_add("a.parquet", 30)],
    );
    let mut checkpoint = state_pm();
    checkpoint.push(state_add("a.parquet", 30));
    if retain_remove {
        checkpoint.push(state_remove("a.parquet", 20));
    }
    state_checkpoint(&table, 2, &checkpoint);
    // WHEN: state is evaluated at the checkpoint's own version.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    // THEN: re-add cancellation is applied before considering tombstone expiry.
    assert_eq!(
        state_violation(&report, "removes"),
        retain_remove,
        "{}",
        report.to_text()
    );
    assert!(!state_violation(&report, "adds"), "{}", report.to_text());
}

#[test]
fn historical_checkpoint_is_not_compared_with_selected_future_state() {
    // GIVEN: checkpoint zero contains A while the selected later commit replaces it with B.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_add("a.parquet", 10));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    state_checkpoint(&table, 0, &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[state_remove("a.parquet", 20), state_add("b.parquet", 30)],
    );
    let mut later = state_pm();
    later.extend([state_remove("a.parquet", 20), state_add("b.parquet", 30)]);
    state_checkpoint(&table, 1, &later);
    // WHEN: both artifact versions are visited under a later selected version.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: each original checkpoint has the correct independent state at its own instant.
    assert!(!state_violation(&report, "adds"), "{}", report.to_text());
    assert!(!state_violation(&report, "removes"), "{}", report.to_text());
}

#[rstest]
#[case::size("add","size",json!(11),true)]
#[case::creation_time("add","modificationTime",json!(9),true)]
#[case::checkpoint_datachange("add","dataChange",json!(false),false)]
#[case::remove_time("remove","deletionTimestamp",json!(9),true)]
#[case::remove_omitted_size("remove", "size", Value::Null, false)]
fn checkpoint_compares_retained_member_facts_with_allowed_projection(
    #[case] action_name: &str,
    #[case] field: &str,
    #[case] replacement: Value,
    #[case] violation: bool,
) {
    // GIVEN: independent file actions and a checkpoint mutation of exactly one member.
    let table = state_table();
    let mut initial = state_pm();
    let original = if action_name == "add" {
        state_add("a.parquet", 10)
    } else {
        state_remove("a.parquet", 20)
    };
    initial.push(original.clone());
    write_state_actions(&table, "00000000000000000000.json", &initial);
    let mut checkpoint = state_pm();
    let mut changed = original;
    changed[action_name][field] = replacement;
    checkpoint.push(changed);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: the artifact compares typed payload facts, independently of file-set equality.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: immutable changes fail while dataChange reset and optional remove omissions are legal.
    assert_eq!(
        state_violation(&report, "payload"),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::protocol("protocol","minWriterVersion",json!(2),"protocol")]
#[case::metadata("metaData","id",json!("different-table"),"metadata")]
fn checkpoint_uses_governing_pm_at_its_original_version(
    #[case] action: &str,
    #[case] field: &str,
    #[case] replacement: Value,
    #[case] family: &str,
) {
    // GIVEN: checkpoint state contradicts original governing P&M while a future commit changes it.
    let table = state_table();
    let original = state_pm();
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = original.clone();
    let member = checkpoint
        .iter_mut()
        .find(|row| row.get(action).is_some())
        .unwrap();
    member[action][field] = replacement;
    state_checkpoint(&table, 0, &checkpoint);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[json!({"commitInfo":{}})],
    );
    // WHEN: a selected future target also inspects the older artifact.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: original version-zero witnesses justify a located consistency violation.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == format!("checkpoint.state.{family}")
                && finding.kind == DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 0);
    assert!(
        finding
            .related
            .iter()
            .any(|origin| origin.source.source.ends_with("00000000000000000000.json"))
    );
}

fn state_domain(name: &str, configuration: &str, removed: bool) -> Value {
    json!({"domainMetadata":{"domain":name,"configuration":configuration,"removed":removed}})
}

#[rstest]
#[case::latest(vec![state_domain("user.domain","two",false)],false)]
#[case::stale(vec![state_domain("user.domain","one",false)],true)]
#[case::missing(vec![],true)]
#[case::invented(vec![state_domain("unknown","one",false)],true)]
fn checkpoint_domains_match_latest_original_keyed_state(
    #[case] domains: Vec<Value>,
    #[case] violation: bool,
) {
    // GIVEN: two original updates to one opaque domain and a separately authored checkpoint.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_domain("user.domain", "one", false));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[state_domain("user.domain", "two", false)],
    );
    let mut checkpoint = state_pm();
    checkpoint.extend(domains);
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: the original cursor advances keyed domain state once.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: opaque configuration equality uses the latest original witness, without parsing it.
    assert_eq!(
        state_violation(&report, "domains"),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::removed_omitted(false)]
#[case::resurrection(true)]
fn checkpoint_excludes_domain_tombstone_and_older_live_value(#[case] resurrect: bool) {
    // GIVEN: a domain tombstone supersedes an earlier live opaque value.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_domain("user.domain", "one", false));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[state_domain("user.domain", "", true)],
    );
    let mut checkpoint = state_pm();
    if resurrect {
        checkpoint.push(state_domain("user.domain", "one", false));
    }
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: checkpoint domain retention is compared with independent originals.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: filtering the tombstone cannot make the preceding live value reappear.
    assert_eq!(
        state_violation(&report, "domains"),
        resurrect,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::latest(Some(2), false)]
#[case::stale(Some(1), true)]
#[case::missing(None, true)]
fn checkpoint_transactions_use_latest_action_not_maximum_version(
    #[case] retained: Option<i64>,
    #[case] violation: bool,
) {
    // GIVEN: application-defined transaction versions are reconciled by latest action.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(json!({"txn":{"appId":"app","version":1,"lastUpdated":100}}));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[json!({"txn":{"appId":"app","version":2,"lastUpdated":100}})],
    );
    let mut checkpoint = state_pm();
    if let Some(version) = retained {
        checkpoint.push(json!({"txn":{"appId":"app","version":version,"lastUpdated":100}}));
    }
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: transaction state is assessed with retention disabled by absent table property.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: missing/stale transactions fail; the current transaction is preserved exactly.
    assert_eq!(
        state_violation(&report, "transactions"),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::before_earliest(1, 0, 2)]
#[case::middle_gap(0, 1, 2)]
#[case::trailing_gap(0, 2, 3)]
fn checkpoint_without_original_version_never_uses_empty_or_old_expected_state(
    #[case] first: u64,
    #[case] artifact_version: u64,
    #[case] selected: u64,
) {
    // GIVEN: a checkpoint lies before originals or inside a gap in otherwise readable history.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_add("a.parquet", 10));
    write_state_actions(&table, &format!("{first:020}.json"), &initial);
    write_state_actions(
        &table,
        &format!("{selected:020}.json"),
        &[json!({"commitInfo":{}})],
    );
    let mut checkpoint = state_pm();
    checkpoint.push(state_add("other.parquet", 10));
    state_checkpoint(&table, artifact_version, &checkpoint);
    // WHEN: the single replay cursor cannot establish state at that exact artifact version.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), selected, &Config::default()).unwrap();
    // THEN: independent structure remains visible, but no stale or empty state proves corruption.
    assert!(!state_violation(&report, "adds"), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "checkpoint.state.adds"
                && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::known_missing_add("add", false, true)]
#[case::unknown_extra_add("add", true, false)]
#[case::known_cancelled_remove("remove", true, true)]
fn local_file_facts_survive_missing_earlier_history(
    #[case] retained: &str,
    #[case] include_row: bool,
    #[case] violation: bool,
) {
    // GIVEN: a complete later original commit independently establishes a local file identity.
    let table = state_table();
    write_state_actions(
        &table,
        "00000000000000000002.json",
        &[state_add("known.parquet", 10)],
    );
    let mut checkpoint = state_pm();
    if include_row {
        checkpoint.push(state_add("known.parquet", 10));
        checkpoint.push(if retained == "add" {
            state_add("unknown.parquet", 10)
        } else {
            state_remove("known.parquet", 20)
        });
    }
    state_checkpoint(&table, 2, &checkpoint);
    // WHEN: history before version two is unavailable.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    // THEN: known local contradictions fail while negative facts about unobserved keys remain gaps.
    assert_eq!(
        state_violation(&report, if retained == "add" { "adds" } else { "removes" }),
        violation,
        "{}",
        report.to_text()
    );
}

#[test]
fn checkpoint_payload_preserves_contradiction_and_gap_in_different_map_members() {
    // GIVEN: one checkpoint metadata provider is wrong and an independent option key is repeated.
    let table = state_table();
    let mut original = state_pm();
    original[1]["metaData"]["format"]["options"] = json!({"a":"one"});
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = original.clone();
    checkpoint[1]["metaData"]["format"]["provider"] = json!("csv");
    state_checkpoint(&table, 0, &checkpoint);
    let path = table.path().join(
        "_delta_log/00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json",
    );
    let bytes = fs::read_to_string(&path)
        .unwrap()
        .replace("\"a\":\"one\"", "\"a\":\"one\",\"a\":\"two\"");
    fs::write(path, bytes).unwrap();
    // WHEN: typed state comparison visits all usable members without choosing a duplicate value.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the observed provider contradiction and the unproved option equality both survive.
    assert!(state_violation(&report, "metadata"), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "checkpoint.state.metadata"
                && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::file("add", "path", "a.parquet", "adds")]
#[case::domain("domainMetadata", "domain", "user.domain", "domains")]
#[case::transaction("txn", "appId", "app", "transactions")]
fn ambiguous_checkpoint_identity_cannot_prove_missing_expected_member(
    #[case] name: &str,
    #[case] key: &str,
    #[case] value: &str,
    #[case] family: &str,
) {
    // GIVEN: a checkpoint retains an action whose original identity key occurs twice.
    let table = state_table();
    let mut original = state_pm();
    let action = match name {
        "add" => state_add(value, 10),
        "domainMetadata" => state_domain(value, "one", false),
        _ => json!({"txn":{"appId":value,"version":1}}),
    };
    original.push(action);
    write_state_actions(&table, "00000000000000000000.json", &original);
    state_checkpoint(&table, 0, &original);
    let path = table.path().join(
        "_delta_log/00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json",
    );
    let text = fs::read_to_string(&path).unwrap();
    let field = format!("\"{key}\":\"{value}\"");
    fs::write(path, text.replace(&field, &format!("{field},{field}"))).unwrap();
    // WHEN: the source qualifier refuses to choose an identity from duplicate values.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the dependent membership assertion is blocked rather than falsely proving absence.
    assert!(!state_violation(&report, family), "{}", report.to_text());
    assert!(
        report.findings().iter().any(|finding| finding.rule
            == format!("checkpoint.state.{family}")
            && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::no_retention(false, true)]
#[case::unknown_materialization_cutoff(true, false)]
fn missing_checkpoint_transaction_distinguishes_retention_applicability(
    #[case] retention: bool,
    #[case] violation: bool,
) {
    // GIVEN: an otherwise qualified transaction is absent from the checkpoint.
    let table = state_table();
    let mut original = state_pm();
    if retention {
        original[1]["metaData"]["configuration"] =
            json!({"delta.setTransactionRetentionDuration":"interval 1 day"});
    }
    original.push(json!({"txn":{"appId":"app","version":1,"lastUpdated":100}}));
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = state_pm();
    checkpoint[1] = original[1].clone();
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: no artifact materialization clock is invented from storage mtime or audit time.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: no-expiry omission is a contradiction; applicable unknown expiry is a precise gap.
    assert_eq!(
        state_violation(&report, "transactions"),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "checkpoint.state.transactions"
                && finding.kind == DiagnosticKind::Blocked),
        retention,
        "{}",
        report.to_text()
    );
}

#[test]
fn checkpoint_transaction_versions_are_application_defined_and_can_decrease() {
    // GIVEN: the latest application transaction version is lower than its preceding value.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(json!({"txn":{"appId":"app","version":9}}));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    let latest = json!({"txn":{"appId":"app","version":3}});
    write_state_actions(
        &table,
        "00000000000000000001.json",
        std::slice::from_ref(&latest),
    );
    let mut checkpoint = state_pm();
    checkpoint.push(latest);
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: replay reconciles transaction keys in commit order.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: no maximum-version or monotonicity rule replaces the actual latest action.
    assert!(
        !state_violation(&report, "transactions"),
        "{}",
        report.to_text()
    );
}

fn state_crc(table: &TempDir, version: u64, size: i64, files: i64) -> Value {
    let pm = state_pm();
    let crc = json!({"tableSizeBytes":size,"numFiles":files,
        "numMetadata":1,"numProtocol":1,"metadata":pm[1]["metaData"],"protocol":pm[0]["protocol"]});
    write_state_actions(
        table,
        &format!("{version:020}.crc"),
        std::slice::from_ref(&crc),
    );
    crc
}

fn state_rule(report: &lint::Report, id: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|finding| finding.rule == id && finding.kind == kind)
}

#[test]
fn independent_numeric_summaries_match_literal_file_and_dv_populations() {
    // GIVEN: two original files total forty bytes, with exactly two deletions in one DV.
    let table = state_table();
    let mut original = state_pm();
    let mut dv = state_add("a.parquet", 10);
    dv["add"]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"inline",
        "sizeInBytes":1,"cardinality":2});
    original.extend([dv, state_add("b.parquet", 30)]);
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut crc = state_crc(&table, 0, 40, 2);
    crc["numDeletionVectorsOpt"] = json!(1);
    crc["numDeletedRecordsOpt"] = json!(2);
    crc["fileSizeHistogram"] =
        json!({"sortedBinBoundaries":[0,20],"fileCounts":[1,1],"totalBytes":[10,30]});
    crc["deletedRecordCountsHistogramOpt"] = json!({"deletedRecordCounts":[1,1,0,0,0,0,0,0,0,0]});
    write_state_actions(&table, "00000000000000000000.crc", &[crc]);
    // WHEN: actual local inspection compares CRC claims to a once-computed independent summary.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: known literal count, byte, arbitrary-size-bin and fixed-DV-bin facts agree exactly.
    for id in ["crc.state", "crc.histogram"] {
        assert!(
            !state_rule(&report, id, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        assert!(
            !state_rule(&report, id, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            report.coverage().iter().any(|entry| entry.rule == id),
            "{}",
            report.to_text()
        );
    }
}

#[test]
fn independent_numeric_overflow_blocks_size_without_losing_known_file_count() {
    // GIVEN: three independently live signed-Long file sizes overflow their checked u64 total.
    let table = state_table();
    let mut original = state_pm();
    original.extend([
        state_add("a.parquet", i64::MAX),
        state_add("b.parquet", i64::MAX),
        state_add("c.parquet", i64::MAX),
    ]);
    write_state_actions(&table, "00000000000000000000.json", &original);
    state_crc(&table, 0, 0, 3);
    // WHEN: the CRC claims an arbitrary zero size and the independently known file count of three.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: arithmetic does not wrap or certify zero, and the independent count still evaluates.
    assert!(
        !state_rule(&report, "crc.state", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "crc.state"
                && finding.kind == DiagnosticKind::Blocked
                && matches!(&finding.subject,lint::Subject::ActionField{path,..}
            if path==&[lint::PathSegment::Key("tableSizeBytes".into())])),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == "crc.state"
                && entry.disposition == lint::Disposition::Evaluated
                && matches!(&entry.subject,lint::Subject::ActionField{path,..}
            if path==&[lint::PathSegment::Key("numFiles".into())])),
        "{}",
        report.to_text()
    );
}

#[test]
fn negative_dv_cardinality_does_not_hide_independent_dv_count() {
    // GIVEN: the original has one observed DV whose cardinality cannot supply an unsigned count.
    let table = state_table();
    let mut original = state_pm();
    let mut add = state_add("a.parquet", 10);
    add["add"]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"inline",
        "sizeInBytes":1,"cardinality":-1});
    original.push(add);
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut crc = state_crc(&table, 0, 10, 1);
    crc["numDeletionVectorsOpt"] = json!(1);
    crc["numDeletedRecordsOpt"] = json!(0);
    write_state_actions(&table, "00000000000000000000.crc", &[crc]);
    // WHEN: independent summary facts qualify count and cardinality separately.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the DV count evaluates while the unavailable cardinality does not silently become zero.
    assert!(
        !state_rule(&report, "crc.state", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    for (field, disposition) in [
        ("numDeletionVectorsOpt", lint::Disposition::Evaluated),
        ("numDeletedRecordsOpt", lint::Disposition::Blocked),
    ] {
        assert!(
            report
                .coverage()
                .iter()
                .any(|entry| entry.rule == "crc.state"
                    && entry.disposition == disposition
                    && matches!(&entry.subject,lint::Subject::ActionField{path,..}
                if path==&[lint::PathSegment::Key(field.into())])),
            "{}",
            report.to_text()
        );
    }
}

fn write_state_parquet(table: &TempDir, version: u64, actions: &[Value]) {
    write_state_parquet_file(table, &format!("{version:020}.checkpoint.parquet"), actions);
}

fn write_state_parquet_file(table: &TempDir, filename: &str, actions: &[Value]) {
    let schema: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let schema = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| {
                matches!(
                    field.name().as_str(),
                    "protocol" | "metaData" | "add" | "remove" | "txn" | "domainMetadata"
                )
            })
            .cloned()
            .collect::<Vec<_>>(),
    ));
    let data = actions
        .iter()
        .map(|action| format!("{action}\n"))
        .collect::<String>();
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(data))
        .unwrap();
    let path = table.path().join("_delta_log").join(filename);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
}

#[rstest]
#[case::valid(false)]
#[case::lost_live_file(true)]
fn parquet_checkpoint_state_uses_same_independent_cursor(#[case] missing: bool) {
    // GIVEN: a real Parquet checkpoint and independent original JSON actions.
    let table = state_table();
    let mut original = state_pm();
    original.push(state_add("a.parquet", 10));
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = state_pm();
    if !missing {
        checkpoint.push(state_add("a.parquet", 10));
    }
    write_state_parquet(&table, 0, &checkpoint);
    // WHEN: production acquisition and native parquet-rs decoding feed the state comparison.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: file membership uses original history for both the valid and corrupted container.
    assert_eq!(
        state_violation(&report, "adds"),
        missing,
        "{}",
        report.to_text()
    );
    if missing {
        let finding = report
            .findings()
            .iter()
            .find(|finding| {
                finding.rule == "checkpoint.state.adds" && finding.kind == DiagnosticKind::Violation
            })
            .unwrap();
        assert!(finding.primary.as_ref().unwrap().span.is_none());
        assert!(
            finding
                .primary
                .as_ref()
                .unwrap()
                .source
                .source
                .ends_with(".parquet")
        );
    }
}

fn state_dv_action(name: &str, descriptor: &str) -> Value {
    let mut action = if name == "add" {
        state_add("same.parquet", 10)
    } else {
        state_remove("same.parquet", 20)
    };
    action[name]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":descriptor,
        "sizeInBytes":1,"cardinality":1});
    action
}

#[rstest]
#[case::different_dv_retained("old", false)]
#[case::same_dv_cancelled("new", true)]
fn checkpoint_remove_identity_keeps_path_and_dv_separate(
    #[case] retained_descriptor: &str,
    #[case] violation: bool,
) {
    // GIVEN: replacing a file DV retains a remove for the old identity and an add for the new one.
    let table = state_table();
    let mut initial = state_pm();
    initial.push(state_dv_action("add", "old"));
    write_state_actions(&table, "00000000000000000000.json", &initial);
    write_state_actions(
        &table,
        "00000000000000000001.json",
        &[
            state_dv_action("remove", "old"),
            state_dv_action("add", "new"),
        ],
    );
    let mut checkpoint = state_pm();
    checkpoint.extend([
        state_dv_action("remove", retained_descriptor),
        state_dv_action("add", "new"),
    ]);
    state_checkpoint(&table, 1, &checkpoint);
    // WHEN: membership is checked by the established serialized path/DV identity.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: the old-DV tombstone is justified while a tombstone for the newly live DV is not.
    assert_eq!(
        state_violation(&report, "removes"),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!state_violation(&report, "adds"), "{}", report.to_text());
}

#[rstest]
#[case::file("add", "adds")]
#[case::domain("domainMetadata", "domains")]
#[case::transaction("txn", "transactions")]
fn duplicate_checkpoint_state_actions_retain_both_original_witnesses(
    #[case] name: &str,
    #[case] family: &str,
) {
    // GIVEN: two identical original checkpoint rows represent one retained state key.
    let table = state_table();
    let action = match name {
        "add" => state_add("a.parquet", 10),
        "domainMetadata" => state_domain("user.domain", "one", false),
        _ => json!({"txn":{"appId":"app","version":1}}),
    };
    let mut original = state_pm();
    original.push(action.clone());
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = original.clone();
    checkpoint.push(action);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: multiplicity is checked before reducing checkpoint observations to keyed state.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the duplicate diagnostic owns both distinct source rows after temporary inputs drop.
    drop(table);
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == format!("checkpoint.state.{family}")
                && finding.kind == DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    let primary = finding.primary.as_ref().unwrap();
    assert!(
        finding
            .related
            .iter()
            .any(|origin| origin.source.source == primary.source.source
                && origin.source.first_line != primary.source.first_line),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::domain("domainMetadata","domains","configuration",json!("wrong"))]
#[case::transaction("txn","transactions","version",json!(9))]
#[case::protocol("protocol","protocol","minWriterVersion",json!(2))]
fn every_duplicate_checkpoint_action_keeps_independent_payload_contradictions(
    #[case] name: &str,
    #[case] family: &str,
    #[case] field: &str,
    #[case] wrong: Value,
) {
    // GIVEN: a correct first checkpoint action and an independently wrong later duplicate.
    let table = state_table();
    let mut original = state_pm();
    let action = match name {
        "domainMetadata" => state_domain("user.domain", "one", false),
        "txn" => json!({"txn":{"appId":"app","version":1}}),
        _ => original[0].clone(),
    };
    if name != "protocol" {
        original.push(action.clone());
    }
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut checkpoint = original.clone();
    let mut duplicate = action;
    duplicate[name][field] = wrong;
    checkpoint.push(duplicate);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: state comparison preserves each observed candidate instead of selecting the first.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: duplicate cardinality cannot hide the second action's supported member contradiction.
    assert!(
        report.findings().iter().any(|finding| finding.rule
            == format!("checkpoint.state.{family}")
            && finding.kind == DiagnosticKind::Violation
            && finding.observed == format!("{name}.{field} differs")),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::same_key_null(false)]
#[case::lost_key_with_null(true)]
fn checkpoint_partition_map_null_value_does_not_mean_key_absent(#[case] omit_key: bool) {
    // GIVEN: a nullable partition has an observed null value under the actual partition key.
    let table = state_table();
    let mut pm = state_pm();
    pm[1]["metaData"]["schemaString"] = json!(
        r#"{"type":"struct","fields":[{"name":"p","type":"string","nullable":true,"metadata":{}}]}"#
    );
    pm[1]["metaData"]["partitionColumns"] = json!(["p"]);
    let mut add = state_add("a.parquet", 10);
    add["add"]["partitionValues"] = json!({"p":null});
    let mut original = pm.clone();
    original.push(add.clone());
    write_state_actions(&table, "00000000000000000000.json", &original);
    if omit_key {
        add["add"]["partitionValues"] = json!({});
    }
    let mut checkpoint = pm;
    checkpoint.push(add);
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: typed comparison distinguishes Map membership from optional Struct null padding.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: retaining null is legal, while dropping its observed key changes the retained fact.
    assert_eq!(
        state_violation(&report, "payload"),
        omit_key,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::domain_unreadable("domainMetadata", "domains", false, false)]
#[case::transaction_unreadable("txn", "transactions", false, false)]
#[case::forbidden_domain("domainMetadata", "domains", true, false)]
#[case::forbidden_transaction("txn", "transactions", true, false)]
#[case::wrong_root_domain("domainMetadata", "domains", true, true)]
#[case::wrong_root_transaction("txn", "transactions", true, true)]
fn missing_root_nonfile_state_is_independent_of_file_sidecar_population(
    #[case] name: &str,
    #[case] family: &str,
    #[case] forbidden_payload: bool,
    #[case] root_wrong_payload: bool,
) {
    // GIVEN: a complete root omits or contradicts keyed state beside an unrelated file sidecar.
    let table = state_table();
    let mut original = state_pm();
    let action = if name == "txn" {
        json!({"txn":{"appId":"app","version":1}})
    } else {
        state_domain("user.domain", "one", false)
    };
    original.push(action.clone());
    write_state_actions(&table, "00000000000000000000.json", &original);
    let mut root_action = action.clone();
    let field = if name == "txn" {
        "version"
    } else {
        "configuration"
    };
    root_action[name][field] = if name == "txn" {
        json!(9)
    } else {
        json!("wrong")
    };
    let sidecar = "nonfile.parquet";
    if forbidden_payload {
        write_state_parquet_file(&table, &format!("_sidecars/{sidecar}"), &[action]);
    }
    let size = fs::metadata(table.path().join("_delta_log/_sidecars").join(sidecar))
        .map(|m| m.len())
        .unwrap_or(1);
    let mut checkpoint = state_pm();
    if root_wrong_payload {
        checkpoint.push(root_action);
    }
    checkpoint.push(json!({"sidecar":{"path":sidecar,
        "sizeInBytes":size,"modificationTime":1}}));
    state_checkpoint(&table, 0, &checkpoint);
    // WHEN: the sidecar is unreadable or illegally contains the root's omitted non-file action.
    let result = lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default());
    let report = if forbidden_payload {
        result.unwrap()
    } else {
        let failure = result.unwrap_err();
        assert_eq!(failure.partial_report().exit_code(), 2);
        failure.partial_report().clone()
    };
    // THEN: only root actions satisfy required live non-file state; file gaps cannot hide omission.
    assert!(state_violation(&report, family), "{}", report.to_text());
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == format!("checkpoint.state.{family}")
                && entry.subject == lint::Subject::Commit
                && entry.enumeration_closed),
        "{}",
        report.to_text()
    );
    if root_wrong_payload {
        assert!(
            report.findings().iter().any(|finding| finding.rule
                == format!("checkpoint.state.{family}")
                && finding.observed == format!("{name}.{field} differs")),
            "{}",
            report.to_text()
        );
    }
}
