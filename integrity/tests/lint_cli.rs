pub mod common;

use std::fs;
use std::process::{Command, Output};

use rstest::rstest;
use serde_json::Value;
use tempfile::TempDir;
use url::Url;

fn table(commit: &[u8]) -> TempDir {
    let table = tempfile::Builder::new()
        .prefix("delta cli ")
        .tempdir()
        .unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), commit).unwrap();
    table
}

fn command(path: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_delta-integrity"));
    command.arg(path).args(["--version", "0"]);
    command
}

fn json_report(output: &Output, exit: i32) -> Value {
    assert_eq!(
        output.status.code(),
        Some(exit),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

fn assert_crc_absence_advice(report: &Value, promote: bool) {
    let findings: Vec<_> = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["rule"] == "crc.optional")
        .collect();
    assert_eq!(findings.len(), 1);
    let advice = findings[0];
    assert_eq!(advice["kind"], "advice");
    assert_eq!(advice["basis"], "recommendation");
    assert_eq!(
        advice["severity"],
        if promote { "error" } else { "warning" }
    );
    assert_eq!(advice["target"], 0);
    assert!(advice["primary"].is_null());
    assert!(
        advice["observed"]
            .as_str()
            .unwrap()
            .contains("no CRC artifact")
    );
}

#[test]
fn valid_local_table_runs_the_complete_metadata_pipeline() {
    // GIVEN: valid metadata and provenance are present, with no selected-version CRC file.
    let table = table(common::VALID_COMMIT);
    // WHEN: the CLI runs its default metadata pipeline and warning promotion.
    let output = command(table.path())
        .args(["--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 1);
    // THEN: optional CRC advice fails the run without making checking incomplete or invalid.
    assert_eq!(report["outcome"], "lint_failure");
    assert_eq!(report["execution"]["status"], "finished");
    assert_eq!(report["scope"]["evidence_enumeration_closed"], true);
    assert!(report["coverage"].as_array().unwrap().iter().all(|entry| {
        entry["enumeration_closed"] == true
            && (entry["disposition"] == "evaluated" || entry["disposition"] == "inapplicable")
    }));
    assert_eq!(report["schema_version"], 2);
    assert_eq!(
        report["config"],
        serde_json::json!({
            "metadata":true,"content":false,"warnings_as_errors":true
        })
    );
    assert_eq!(report["scope"]["resolved_targets"], serde_json::json!([0]));
    assert_crc_absence_advice(&report, true);
    assert_eq!(report["findings"].as_array().unwrap().len(), 1);
    assert!(
        report["coverage"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["rule"] == "metadata.schema.serialization")
    );
    assert!(report.get("policy").is_none());
}

#[test]
fn invalid_original_protocol_retains_its_location_and_source_bytes() {
    let bytes =
        b"{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":2}}\n{\"commitInfo\":{}}\n";
    let table = table(bytes);
    let output = command(table.path())
        .args(["--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 1);
    let finding = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|finding| {
            finding["rule"] == "metadata.protocol.version" && finding["kind"] == "violation"
        })
        .unwrap();
    assert_eq!(finding["observed"], "0");
    assert_eq!(finding["primary"]["source"]["first_line"], 1);
    assert!(
        report["sources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|source| source["bytes"]
                == serde_json::json!(bytes.split_inclusive(|byte| *byte == b'\n').next().unwrap()))
    );
}

#[rstest]
fn optional_provenance_has_fixed_warning_severity(#[values(false, true)] promote: bool) {
    // GIVEN: a valid table lacks optional commit provenance and a selected-version CRC.
    let bytes = common::VALID_COMMIT
        .strip_suffix(b"{\"commitInfo\":{}}\n")
        .unwrap();
    let table = table(bytes);
    // WHEN: global warning promotion is explicitly enabled or disabled.
    let output = command(table.path())
        .args([
            "--format",
            "json",
            if promote {
                "--warnings-as-errors"
            } else {
                "--no-warnings-as-errors"
            },
        ])
        .output()
        .unwrap();
    let report = json_report(&output, i32::from(promote));
    // THEN: each recommendation retains its kind and basis while both severities follow promotion.
    let findings: Vec<_> = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["rule"] == "log.commitInfo.presence")
        .collect();
    assert_eq!(findings.len(), 1);
    let provenance = findings[0];
    assert_eq!(provenance["kind"], "advice");
    assert_eq!(provenance["basis"], "recommendation");
    assert_eq!(
        provenance["severity"],
        if promote { "error" } else { "warning" }
    );
    assert!(provenance.get("configured_level").is_none());
    assert_crc_absence_advice(&report, promote);
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .all(|finding| {
                finding["rule"] == "log.commitInfo.presence" || finding["rule"] == "crc.optional"
            })
    );
}

#[rstest]
#[case(&[], true, false, 1)]
#[case(&["--content"], true, true, 1)]
#[case(&["--no-metadata", "--content"], false, true, 1)]
fn cli_selects_only_whole_checking_groups(
    #[case] arguments: &[&str],
    #[case] metadata: bool,
    #[case] content: bool,
    #[case] exit: i32,
) {
    let table = table(common::VALID_COMMIT);
    let output = command(table.path())
        .args(arguments)
        .args(["--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, exit);
    assert_eq!(report["config"]["metadata"], metadata);
    assert_eq!(report["config"]["content"], content);
    assert_crc_absence_advice(&report, true);
    assert_eq!(
        report["coverage"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["rule"].as_str().unwrap().starts_with("metadata.")),
        metadata
    );
    assert_eq!(
        report["coverage"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["rule"].as_str().unwrap().starts_with("content.")),
        content
    );
}

#[test]
fn disabled_groups_skip_missing_paths_and_leave_the_target_unresolved() {
    let output = command("https://invalid.example/table/?x#fragment")
        .args(["--no-metadata", "--no-content", "--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 0);
    assert!(
        report["scope"]["resolved_targets"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(report["scope"]["evidence_enumeration_closed"], false);
    assert!(report["findings"].as_array().unwrap().is_empty());
    assert!(report["coverage"].as_array().unwrap().is_empty());
    assert_eq!(
        report["exclusions"].as_array().unwrap().len(),
        delta_integrity::lint::inventory().len()
    );
}

#[test]
fn file_urls_use_the_same_configuration_and_owned_report() {
    let table = table(common::VALID_COMMIT);
    let url = Url::from_directory_path(table.path()).unwrap();
    let output = command(url.as_str())
        .args(["--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 1);
    assert_eq!(report["scope"]["resolved_targets"], serde_json::json!([0]));
    assert_crc_absence_advice(&report, true);
}

#[test]
fn help_describes_fixed_severities_and_only_supported_configuration() {
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg("--help")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let help = String::from_utf8(output.stdout).unwrap();
    for term in [
        "fixed catalog severity",
        "--metadata",
        "--content",
        "--version",
        "--no-warnings-as-errors",
        "Disabling both groups",
    ] {
        assert!(help.contains(term), "{help}");
    }
    for removed in ["--group", "--lint", "--config", "TOML", "all-Allow"] {
        assert!(!help.contains(removed), "{help}");
    }
}

#[rstest]
#[case(&[])]
#[case(&["--version", "latest"])]
#[case(&["--version", "0", "--group", "metadata=allow"])]
#[case(&["--version", "0", "--lint", "metadata.protocol.fields=warn"])]
#[case(&["--version", "0", "--config", "policy.toml"])]
#[case(&["--version", "0", "--metadata", "--no-metadata"])]
#[case(&["--version", "0", "--content", "--no-content"])]
#[case(&["--version", "0", "--warnings-as-errors", "--no-warnings-as-errors"])]
fn invalid_or_removed_cli_settings_fail_before_table_access(#[case] args: &[&str]) {
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg("https://invalid.example/missing")
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

#[rstest]
fn missing_paths_and_selected_versions_are_operational_failures(
    #[values(false, true)] missing_path: bool,
) {
    let table = table(common::VALID_COMMIT);
    let path = if missing_path {
        table.path().join("missing")
    } else {
        table.path().to_path_buf()
    };
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(path)
        .args(["--version", "1", "--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 2);
    assert_eq!(report["outcome"], "operational_failure");
    assert!(
        report["scope"]["resolved_targets"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn text_defaults_to_located_findings_on_stdout() {
    let table = table(b"{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":2}}\n");
    let output = command(table.path()).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    assert!(output.stdout.starts_with(b"error["));
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("metadata.protocol.version")
    );
}

#[test]
fn unsupported_error_semantics_remain_blocked_without_warning_promotion() {
    let bytes = String::from_utf8(common::VALID_COMMIT.to_vec())
        .unwrap()
        .replacen(
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}",
            concat!(
                "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,",
                "\"writerFeatures\":[\"futureFeature\"]}}"
            ),
            1,
        );
    let table = table(bytes.as_bytes());
    let output = command(table.path())
        .args(["--no-warnings-as-errors", "--format", "json"])
        .output()
        .unwrap();
    let report = json_report(&output, 1);
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["rule"] == "metadata.feature.unknown"
                && finding["kind"] == "blocked"
                && finding["severity"] == "error")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn stdout_failure_exits_two_instead_of_reporting_success() {
    let directory = tempfile::tempdir().unwrap();
    let sink = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = command(directory.path().join("missing"))
        .args(["--no-metadata", "--no-content"])
        .stdout(sink)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("error:"));
}
