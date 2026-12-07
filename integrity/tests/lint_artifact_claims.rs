pub mod common;

use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use delta_kernel::schema::StructType;
use parquet::arrow::ArrowWriter;

use delta_integrity::lint::{self, Config, DiagnosticKind, Severity};
use rstest::rstest;
use tempfile::tempdir;

#[rstest]
#[case::wrong_type(r#"{"version":"0","size":0}"#)]
#[case::missing_size(r#"{"version":0}"#)]
#[case::duplicate(r#"{"version":0,"version":0,"size":0}"#)]
#[case::trailing(r#"{"version":0,"size":0} {}"#)]
fn hint_source_fields_are_checked_from_original_bytes(#[case] hint: &str) {
    // GIVEN: a valid bootstrap commit and an original malformed hint.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("_last_checkpoint"), hint).unwrap();
    // WHEN: the public storage-backed inspector acquires the table.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: it retains a located hint violation and the exact source bytes.
    assert!(
        report.findings().iter().any(|finding| {
            finding.rule == "checkpoint.hint.fields"
                && finding.kind == DiagnosticKind::Violation
                && finding
                    .primary
                    .as_ref()
                    .is_some_and(|location| location.source.source.ends_with("_last_checkpoint"))
        }),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == hint.as_bytes())
    );
}

#[rstest]
#[case::ordinary(false, Severity::Warning)]
#[case::promoted(true, Severity::Error)]
fn optional_crc_omission_is_advice_only(#[case] promote: bool, #[case] severity: Severity) {
    // GIVEN: all required CRC fields are present, with optional claims omitted.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join("00000000000000000000.crc"),
        r#"{
        "tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1,
        "metadata":{"id":"table"},"protocol":{"minReaderVersion":1,"minWriterVersion":2}
    }"#,
    )
    .unwrap();
    // WHEN: optional evidence is inspected with global warning promotion configured.
    let config = Config {
        warnings_as_errors: promote,
        ..Config::default()
    };
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &config).unwrap();
    // THEN: missing optional fields produce recommendation advice, never an error-level gap.
    let optional: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "crc.optional")
        .collect();
    assert!(!optional.is_empty(), "{}", report.to_text());
    assert!(
        optional
            .iter()
            .all(|f| f.kind == DiagnosticKind::Advice && f.severity == severity)
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| { f.rule == "crc.fields" && f.kind == DiagnosticKind::Blocked }),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::published("6a92d155a59bf2eecbd4b4ec7fd1f875", false)]
#[case::wrong("00000000000000000000000000000000", true)]
fn hint_checksum_uses_the_published_nested_integer_vector(
    #[case] checksum: &str,
    #[case] invalid: bool,
) {
    // GIVEN: the protocol's nested-map/array/URL-encoding known vector.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let hint = format!(
        r#"{{"k0":"'v 0'","checksum":"{checksum}","k1":{{"k2":2,
        "k3":["v3",[1,2],{{"k4":"v4","k5":["v5","v6","v7"]}}]}}}}"#
    );
    fs::write(log.join("_last_checkpoint"), &hint).unwrap();
    // WHEN: public inspection checks the checksum independently of required hint fields.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the independently published digest agrees, while a changed digest contradicts it.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == "checkpoint.hint.checksum")
        .collect();
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|coverage| coverage.rule == "checkpoint.hint.checksum")
    );
}

#[rstest]
#[case::valid(0, false)]
#[case::wrong_count(2, true)]
fn crc_counts_compare_with_original_commit_state(#[case] files: u64, #[case] invalid: bool) {
    // GIVEN: empty independent table state and a CRC with a claimed live file count.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join("00000000000000000000.crc"),
        format!(
            r#"{{
        "tableSizeBytes":0,"numFiles":{files},"numMetadata":1,"numProtocol":1,
        "metadata":{{"id":"table"}},
        "protocol":{{"minReaderVersion":1,"minWriterVersion":2}}
    }}"#
        ),
    )
    .unwrap();
    // WHEN: the public inspector independently replays originals at the CRC's own version.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: a wrong count contradicts the original state, rather than validating itself.
    assert_eq!(
        report.findings().iter().any(|f| f.rule == "crc.state"
            && f.kind == DiagnosticKind::Violation
            && f.primary.as_ref().is_some_and(|p| {
                p.path.iter().any(|segment| {
                    matches!(segment,
                lint::PathSegment::Key(key) if key == "numFiles")
                })
            })),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(report.coverage().iter().any(|c| c.rule == "crc.state"));
}

#[rstest]
#[case::wrong_num_protocol(r#""numProtocol":0"#)]
#[case::wrong_metadata_type(r#""metadata":null"#)]
#[case::histogram_boundaries(
    r#""fileSizeHistogram":{"sortedBinBoundaries":[1],"fileCounts":[0],"totalBytes":[0]}"#
)]
#[case::histogram_length(
    r#""fileSizeHistogram":{"sortedBinBoundaries":[0,10],"fileCounts":[0],"totalBytes":[0,0]}"#
)]
#[case::deleted_length(r#""deletedRecordCountsHistogramOpt":{"deletedRecordCounts":[0]}"#)]
fn crc_source_rejects_observed_wrong_fields(#[case] claim: &str) {
    // GIVEN: a CRC contains an independently malformed claim.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let crc = format!(
        r#"{{"tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1,
        "metadata":{{"id":"table"}},
        "protocol":{{"minReaderVersion":1,"minWriterVersion":2}},{claim}}}"#
    );
    fs::write(log.join("00000000000000000000.crc"), crc).unwrap();
    // WHEN: the public inspector reads the original CRC source.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the malformed field is a located source violation.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::ordinary(r#"{"version":0,"size":3}"#, false)]
#[case::amt(
    r#"{"amtCheckpoint":{"manifestCommitVersion":0},"version":0,"size":-1}"#,
    true
)]
fn amt_hint_does_not_inherit_classic_requirements(#[case] hint: &str, #[case] amt: bool) {
    // GIVEN: the hint identifies a supported classic shape or explicitly excluded AMT shape.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("_last_checkpoint"), hint).unwrap();
    // WHEN: public inspection examines the hint's applicable representation.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: AMT is scoped out, without fabricated negative classic-size violations.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.hint.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    if amt {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.hint.reference"
                    && f.kind == DiagnosticKind::Blocked
                    && f.observed.contains("AMT")),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::valid("valid", false)]
#[case::bytes("bytes", true)]
#[case::files("files", true)]
#[case::deletions("deletions", true)]
#[case::vectors("vectors", true)]
#[case::file_bins("file_bins", true)]
#[case::deleted_bins("deleted_bins", true)]
#[case::missing_add("missing_add", true)]
#[case::extra_add("extra_add", true)]
#[case::duplicate_add("duplicate_add", true)]
#[case::wrong_add_size("wrong_add_size", true)]
#[case::missing_txn("missing_txn", true)]
#[case::wrong_domain("wrong_domain", true)]
fn crc_claims_use_independent_files_domains_and_transactions(
    #[case] mutation: &str,
    #[case] invalid: bool,
) {
    // GIVEN: original commits independently establish three live files and keyed table state.
    let (commit, mut crc) = claims_fixture();
    match mutation {
        "bytes" => crc["tableSizeBytes"] = 111.into(),
        "files" => crc["numFiles"] = 4.into(),
        "deletions" => crc["numDeletedRecordsOpt"] = 1002.into(),
        "vectors" => crc["numDeletionVectorsOpt"] = 3.into(),
        "file_bins" => crc["fileSizeHistogram"]["fileCounts"] = serde_json::json!([0, 2, 1]),
        "deleted_bins" => {
            crc["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] =
                serde_json::json!([1, 1, 0, 1, 0, 0, 0, 0, 0, 0])
        }
        "missing_add" => {
            crc["allFiles"].as_array_mut().unwrap().remove(0);
        }
        "extra_add" => {
            let mut add = crc["allFiles"][0].clone();
            add["path"] = "invented".into();
            crc["allFiles"].as_array_mut().unwrap().push(add);
        }
        "duplicate_add" => {
            let add = crc["allFiles"][0].clone();
            crc["allFiles"].as_array_mut().unwrap().push(add);
        }
        "wrong_add_size" => crc["allFiles"][0]["size"] = 9.into(),
        "missing_txn" => crc["setTransactions"] = serde_json::json!([]),
        "wrong_domain" => crc["domainMetadata"][0]["configuration"] = "wrong".into(),
        _ => {}
    }
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), commit).unwrap();
    fs::write(log.join("00000000000000000000.crc"), crc.to_string()).unwrap();
    // WHEN: the public inspector compares this CRC with a single independent replay.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: known contradictions survive while the exact population passes all comparisons.
    let compared: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| ["crc.state", "crc.histogram", "crc.collections"].contains(&f.rule.as_str()))
        .collect();
    assert_eq!(
        compared.iter().any(|f| f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !compared.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

fn claims_fixture() -> (String, serde_json::Value) {
    let base = std::str::from_utf8(common::VALID_COMMIT).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(base.lines().nth(1).unwrap()).unwrap();
    let protocol = serde_json::json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["deletionVectors"],
        "writerFeatures":["deletionVectors","domainMetadata"]});
    let adds = serde_json::json!([
        {"path":"zero","partitionValues":{},"size":0,"modificationTime":0,"dataChange":true},
        {"path":"ten","partitionValues":{},"size":10,"modificationTime":0,"dataChange":true,
         "deletionVector":{"storageType":"i","pathOrInlineDv":"abc",
            "sizeInBytes":1,"cardinality":1}},
        {"path":"hundred","partitionValues":{},"size":100,"modificationTime":0,"dataChange":true,
         "deletionVector":{"storageType":"i","pathOrInlineDv":"def",
            "sizeInBytes":1,"cardinality":1000}}
    ]);
    let txn = serde_json::json!({"appId":"app","version":3,"lastUpdated":0});
    let domain = serde_json::json!({"domain":"user","configuration":"ok","removed":false});
    let mut commit = format!(
        "{}\n{}\n{}\n{}\n{}\n",
        serde_json::json!({"protocol":protocol}),
        metadata,
        serde_json::json!({"commitInfo":{"txnId":"original"}}),
        serde_json::json!({"txn":txn}),
        serde_json::json!({"domainMetadata":domain})
    );
    for add in adds.as_array().unwrap() {
        commit.push_str(&serde_json::json!({"add":add}).to_string());
        commit.push('\n');
    }
    let crc = serde_json::json!({"tableSizeBytes":110,"numFiles":3,"numMetadata":1,"numProtocol":1,
        "metadata":metadata["metaData"],"protocol":protocol,"txnId":"original",
        "allFiles":adds,"setTransactions":[txn],"domainMetadata":[domain],
        "fileSizeHistogram":{"sortedBinBoundaries":[0,10,100],"fileCounts":[1,1,1],
            "totalBytes":[0,10,100]},
        "numDeletionVectorsOpt":2,"numDeletedRecordsOpt":1001,
        "deletedRecordCountsHistogramOpt":{"deletedRecordCounts":[1,1,0,0,1,0,0,0,0,0]}});
    (commit, crc)
}

#[rstest]
#[case::valid("valid", false)]
#[case::row_count("row_count", true)]
#[case::bytes("bytes", true)]
#[case::adds("adds", true)]
#[case::root_bytes("root_bytes", true)]
#[case::embedded_header("embedded_header", true)]
fn hint_claims_compare_the_exact_referenced_checkpoint(
    #[case] mutation: &str,
    #[case] invalid: bool,
) {
    // GIVEN: a complete inline-only V2 root with an exact hint and a supplied header subset.
    let metadata: serde_json::Value = serde_json::from_str(
        std::str::from_utf8(common::VALID_COMMIT)
            .unwrap()
            .lines()
            .nth(1)
            .unwrap(),
    )
    .unwrap();
    let protocol = serde_json::json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}});
    let root = format!(
        "{}\n{}\n{}\n",
        protocol,
        metadata,
        serde_json::json!({"checkpointMetadata":{"version":0}})
    );
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(
        log.join("00000000000000000000.json"),
        format!("{protocol}\n{metadata}\n"),
    )
    .unwrap();
    let name = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";
    fs::write(log.join(name), &root).unwrap();
    let mut hint = serde_json::json!({"version":0,"size":3,"sizeInBytes":root.len(),
        "numOfAddFiles":0,"v2Checkpoint":{"path":name,"sizeInBytes":root.len(),
        "nonFileActions":[{"checkpointMetadata":{"version":0}}],"sidecarFiles":[]}});
    match mutation {
        "row_count" => hint["size"] = 4.into(),
        "bytes" => hint["sizeInBytes"] = 1.into(),
        "adds" => hint["numOfAddFiles"] = 1.into(),
        "root_bytes" => hint["v2Checkpoint"]["sizeInBytes"] = 1.into(),
        "embedded_header" => {
            hint["v2Checkpoint"]["nonFileActions"][0]["checkpointMetadata"]["version"] = 1.into()
        }
        _ => {}
    }
    fs::write(log.join("_last_checkpoint"), hint.to_string()).unwrap();
    // WHEN: the public inspector measures the exact named root independently of the hint.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: every supported present claim is compared, including embedded action members.
    let reference: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.hint.reference")
        .collect();
    assert_eq!(
        reference
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !reference.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::unknown_add("allFiles", "path")]
#[case::unknown_txn("setTransactions", "appId")]
#[case::unknown_domain("domainMetadata", "domain")]
fn unbound_crc_member_cannot_prove_omitted_identity(#[case] collection: &str, #[case] key: &str) {
    // GIVEN: a collection retains its population but one member's identity is unusable.
    let (commit, mut crc) = claims_fixture();
    crc[collection][0][key] = serde_json::Value::Null;
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), commit).unwrap();
    fs::write(log.join("00000000000000000000.crc"), crc.to_string()).unwrap();
    // WHEN: the public inspector compares qualified individual members and completeness.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the source shape is wrong and membership is blocked; an omitted identity is unproved.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.fields" && f.kind == DiagnosticKind::Violation)
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.collections" && f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        !report.findings().iter().any(|f| f.rule == "crc.collections"
            && f.kind == DiagnosticKind::Violation
            && f.observed.starts_with("missing")),
        "{}",
        report.to_text()
    );
}

#[test]
fn absent_crc_collections_stay_absent_when_another_action_reader_rejects() {
    // GIVEN: required malformed protocol evidence and independently absent optional collections.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join("00000000000000000000.crc"),
        r#"{"tableSizeBytes":0,"numFiles":0,
        "numMetadata":1,"numProtocol":1,"metadata":{},"protocol":{"minReaderVersion":"bad"}}"#,
    )
    .unwrap();
    // WHEN: the standard action reader rejects the malformed field.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: optional absence produces advice rather than invented collection gaps.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.collections"),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::empty(r#"{}"#, "d41d8cd98f00b204e9800998ecf8427e")]
#[case::unicode(r#"{"foo":"a€+"}"#, "f77026758e1fa100a933b27333f1430f")]
#[case::literals(r#"{"c":null,"a":true,"b":false}"#, "389756c128ff340388357c6f0cfb96a5")]
#[case::empty_containers(r#"{"a":{},"b":[],"x":1}"#, "ea1abf6c61a6a273732c0c3c575efd45")]
#[case::nested_checksum(r#"{"obj":{"checksum":"x"}}"#, "493cd192c40df312b8d06eeb9e5c3cec")]
fn supported_hint_md5_vectors_preserve_exact_leaf_contract(
    #[case] payload: &str,
    #[case] checksum: &str,
) {
    // GIVEN: independent literal preimages hashed by a standard MD5 implementation.
    let mut hint: serde_json::Value = serde_json::from_str(payload).unwrap();
    hint["checksum"] = checksum.to_uppercase().into();
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("_last_checkpoint"), hint.to_string()).unwrap();
    // WHEN: public inspection canonicalizes the original hint.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: Unicode, nested checksum keys, empty containers and literal kinds agree.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.hint.checksum"),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::exponent("1e0")]
#[case::negative_zero("-0")]
#[case::decimal("0.100000000000000005")]
#[case::beyond_signed_long("9223372036854775808")]
fn unverified_numeric_md5_edges_are_local_gaps(#[case] number: &str) {
    // GIVEN: a supported hint with an unknown extension carrying an unresolved numeric spelling.
    let hint = format!(
        r#"{{"version":0,"size":0,"extra":{number},"checksum":"00000000000000000000000000000000"}}"#
    );
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("_last_checkpoint"), hint).unwrap();
    // WHEN: public inspection reaches checksum comparison.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the unverified formatter is a named gap rather than a normalized digest contradiction.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.hint.checksum")
        .collect();
    assert!(
        findings
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked && f.observed.contains("numeric MD5"))
    );
    assert!(!findings.iter().any(|f| f.kind == DiagnosticKind::Violation));
}

#[rstest]
#[case::domain_tombstone(false)]
#[case::transaction_expiry(true)]
fn crc_missing_members_respect_tombstones_and_unknown_expiry(#[case] retention: bool) {
    // GIVEN: a known domain tombstone, or an enabled transaction-retention cutoff without a clock.
    let (mut commit, mut crc) = claims_fixture();
    let next = if retention {
        let mut metadata = crc["metadata"].clone();
        metadata["configuration"]["delta.setTransactionRetentionDuration"] =
            "interval 1 day".into();
        crc["metadata"] = metadata.clone();
        crc["setTransactions"] = serde_json::json!([]);
        format!(
            "{}\n{}\n",
            serde_json::json!({"metaData":metadata}),
            serde_json::json!({"commitInfo":{"txnId":"original"}})
        )
    } else {
        crc["domainMetadata"] = serde_json::json!([]);
        format!(
            "{}\n{}\n",
            serde_json::json!({"domainMetadata":{
            "domain":"user","configuration":"","removed":true}}),
            serde_json::json!({"commitInfo":{"txnId":"original"}})
        )
    };
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), &mut commit).unwrap();
    fs::write(log.join("00000000000000000001.json"), next).unwrap();
    fs::write(log.join("00000000000000000001.crc"), crc.to_string()).unwrap();
    // WHEN: the CRC is compared at version one using the original ordered replay.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: tombstones are absent from live collections; unresolved transaction expiry blocks
    // omission proof.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "crc.collections")
        .collect();
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        retention,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::before_first(1, 0)]
#[case::middle_gap(2, 1)]
#[case::trailing_gap(0, 1)]
fn crc_never_compares_with_an_earlier_or_default_state(
    #[case] target: u64,
    #[case] crc_version: u64,
) {
    // GIVEN: the CRC's own original commit is absent, although another target commit is available.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    if target == 2 {
        fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    }
    fs::write(log.join(format!("{target:020}.json")), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join(format!("{crc_version:020}.crc")),
        r#"{"tableSizeBytes":99,"numFiles":99,
        "numMetadata":1,"numProtocol":1,"metadata":{},"protocol":{},"allFiles":[]}"#,
    )
    .unwrap();
    // WHEN: public inspection evaluates the historical CRC artifact without treating it as a
    // commit.
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        target.max(crc_version),
        &Config::default(),
    )
    .unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: absent original version evidence cannot manufacture a CRC count or membership
    // contradiction.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| ["crc.state", "crc.collections"].contains(&f.rule.as_str()))
        .collect();
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::canonical("canonical", false)]
#[case::alias("alias", false)]
#[case::equal_both("equal", false)]
#[case::conflicting_both("conflicting", true)]
#[case::malformed_alias("malformed", false)]
fn legacy_crc_histogram_alias_preserves_all_claims(#[case] mode: &str, #[case] ambiguous: bool) {
    // GIVEN: canonical and legacy histogram spellings from the verified compatibility contract.
    let (commit, mut crc) = claims_fixture();
    let histogram = crc["fileSizeHistogram"].clone();
    if mode != "canonical" {
        crc["histogramOpt"] = histogram;
    }
    if mode == "alias" {
        crc.as_object_mut().unwrap().remove("fileSizeHistogram");
    }
    if mode == "conflicting" {
        crc["histogramOpt"]["fileCounts"] = serde_json::json!([0, 2, 1]);
    }
    if mode == "malformed" {
        crc["histogramOpt"] = serde_json::json!({"fileCounts":"bad"});
    }
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), commit).unwrap();
    fs::write(log.join("00000000000000000000.crc"), crc.to_string()).unwrap();
    // WHEN: preparation qualifies both spellings before semantic comparison.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: neither spelling vanishes; disagreement blocks and malformed claims retain source
    // violations.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.optional" && f.observed.contains("fileSizeHistogram")),
        "{}",
        report.to_text()
    );
    if mode == "malformed" {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "crc.fields" && f.kind == DiagnosticKind::Violation)
        );
    } else {
        assert_eq!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "crc.histogram" && f.kind == DiagnosticKind::Blocked),
            ambiguous,
            "{}",
            report.to_text()
        );
        assert!(
            !report
                .findings()
                .iter()
                .any(|f| f.rule == "crc.histogram" && f.kind == DiagnosticKind::Violation)
        );
    }
}

#[rstest]
#[case::matching(false)]
#[case::wrong_type(true)]
fn hint_schema_compares_with_the_actual_parquet_root(#[case] invalid: bool) {
    // GIVEN: a native Parquet checkpoint with a separately supplied logical schema claim.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let root = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .filter(|line| !line.contains("commitInfo"))
        .collect::<Vec<_>>()
        .join("\n");
    let path = log.join("00000000000000000000.checkpoint.parquet");
    let schema = write_claims_parquet(&path, &root);
    let mut schema = serde_json::to_value(schema).unwrap();
    if invalid {
        schema["fields"][0]["type"] = "string".into();
    }
    fs::write(
        log.join("_last_checkpoint"),
        serde_json::json!({"version":0,"size":2,
        "checkpointSchema":schema})
        .to_string(),
    )
    .unwrap();
    // WHEN: public inspection reads the root footer independently of the hint.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the original root schema, including nested types, controls the comparison.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.hint.reference")
        .collect();
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::exact(false)]
#[case::sidecars_only_count(true)]
fn hint_totals_include_root_and_all_sidecar_rows(#[case] invalid: bool) {
    // GIVEN: a V2 sidecar-only layout with two live adds, four root rows and native sidecar bytes.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir_all(log.join("_sidecars")).unwrap();
    let metadata = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .nth(1)
        .unwrap();
    let protocol = concat!(
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["v2Checkpoint"],"#,
        r#""writerFeatures":["v2Checkpoint"]}}"#,
    );
    let adds = concat!(
        "{\"add\":{\"path\":\"a\",\"partitionValues\":{},\"size\":10,",
        "\"modificationTime\":0,\"dataChange\":false}}\n",
        "{\"add\":{\"path\":\"b\",\"partitionValues\":{},\"size\":20,",
        "\"modificationTime\":0,\"dataChange\":false}}\n"
    );
    write_claims_parquet(&log.join("_sidecars/files.parquet"), adds);
    let bytes = fs::metadata(log.join("_sidecars/files.parquet"))
        .unwrap()
        .len();
    fs::write(
        log.join("00000000000000000000.json"),
        format!("{protocol}\n{metadata}\n{adds}"),
    )
    .unwrap();
    let root = format!(
        "{}\n{protocol}\n{metadata}\n{}\n",
        serde_json::json!({"checkpointMetadata":{"version":0}}),
        serde_json::json!({"sidecar":{"path":"files.parquet","sizeInBytes":bytes,
            "modificationTime":0}})
    );
    let name = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";
    fs::write(log.join(name), &root).unwrap();
    fs::write(
        log.join("_last_checkpoint"),
        serde_json::json!({"version":0,"size":if invalid {2} else {6},
        "numOfAddFiles":2,"sizeInBytes":root.len() as u64+bytes,
        "v2Checkpoint":{"path":name,"sizeInBytes":root.len(),"sidecarFiles":[{
            "path":"files.parquet","sizeInBytes":bytes,"modificationTime":0}]}})
        .to_string(),
    )
    .unwrap();
    // WHEN: public inspection measures every component of that exact instance.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: sidecar count alone cannot substitute for the complete root-plus-sidecars population.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.hint.reference")
        .collect();
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

fn write_claims_parquet(path: &std::path::Path, json: &str) -> StructType {
    let schema: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let schema = Arc::new(schema);
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(json))
        .unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), schema.clone(), None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
    schema.try_into_kernel().unwrap()
}

#[rstest]
#[case::ordinary(false, 0)]
#[case::promoted(true, 1)]
fn crc_optional_advice_preserves_public_cli_promotion(#[case] promote: bool, #[case] exit: i32) {
    // GIVEN: valid empty state with a complete required CRC and no optional claims.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let base = std::str::from_utf8(common::VALID_COMMIT).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(base.lines().nth(1).unwrap()).unwrap();
    fs::write(
        log.join("00000000000000000000.crc"),
        serde_json::json!({"tableSizeBytes":0,
        "numFiles":0,"numMetadata":1,"numProtocol":1,"metadata":metadata["metaData"],
        "protocol":{"minReaderVersion":1,"minWriterVersion":2}})
        .to_string(),
    )
    .unwrap();
    // WHEN: the real CLI applies its global warning promotion flag.
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args(["--version", "0", "--format", "json"])
        .arg(if promote {
            "--warnings-as-errors"
        } else {
            "--no-warnings-as-errors"
        })
        .output()
        .unwrap();
    // THEN: optional absence stays advice while the documented process exit follows promotion.
    assert_eq!(
        output.status.code(),
        Some(exit),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let optional: Vec<_> = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["rule"] == "crc.optional")
        .collect();
    assert!(!optional.is_empty());
    assert!(optional.iter().all(|finding| finding["kind"] == "advice"));
}

#[test]
fn raw_commit_inspection_has_no_absent_crc_directory_evidence() {
    // GIVEN: original commits supplied without any directory listing.
    let commits = [lint::RawCommit::new(0, common::VALID_COMMIT)];
    // WHEN: the public raw-history inspector checks the supplied commit.
    let report = lint::inspect_commits(&commits, 0, &Config::default()).unwrap();
    // THEN: it never invents an absent CRC artifact.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "crc.optional"),
        "{}",
        report.to_text()
    );
}
