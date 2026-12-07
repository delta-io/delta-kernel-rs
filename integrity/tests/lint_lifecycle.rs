use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::json;

#[test]
fn cli_reports_the_original_orphan_remove() {
    // GIVEN: a local table removes a path that has never been added.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), add("a")).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        r#"{"remove":{"path":"b","dataChange":true}}"#,
    )
    .unwrap();
    // WHEN: the real CLI inspects the selected version.
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args([
            "--content",
            "--no-metadata",
            "--version",
            "1",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    // THEN: the owned diagnostic identifies the original removal, not a synthetic state.
    assert_eq!(output.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "content.file.identity" && f["kind"] == "violation"),
        "{report}"
    );
}

#[rstest]
#[case("add", "add", true)]
#[case("remove", "remove", true)]
#[case("add", "remove", false)]
fn one_action_of_each_type_per_path(
    #[case] first: &str,
    #[case] second: &str,
    #[case] invalid: bool,
) {
    let action = |name| {
        if name == "add" {
            add("a")
        } else {
            r#"{"remove":{"path":"a","dataChange":true}}"#.to_string()
        }
    };
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            format!("{}\n{}", action(first), action(second)),
        )],
        0,
        &config(),
    )
    .unwrap();
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(true, false)]
#[case(false, true)]
fn a_tombstone_is_not_an_add_witness(#[case] original_add: bool, #[case] invalid: bool) {
    // GIVEN: either an original add or only an unsupported historical tombstone.
    let removal = r#"{"remove":{"path":"a","dataChange":true}}"#;
    let initial = if original_add {
        add("a")
    } else {
        r#"{"commitInfo":{}}"#.to_owned()
    };
    // WHEN: the selected version repeats a tombstone for the same logical identity.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, initial),
            RawCommit::new(1, removal),
            RawCommit::new(2, removal),
        ],
        2,
        &config(),
    )
    .unwrap();
    // THEN: historical ADD evidence suffices, while REMOVE alone cannot manufacture it.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn duplicates_in_one_alternative_source_remain_visible() {
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, add("a")),
            RawCommit::new(0, format!("{}\n{}", add("a"), add("a"))),
        ],
        0,
        &config(),
    )
    .unwrap();
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false)]
#[case(true)]
fn unknown_history_never_proves_an_orphan_remove(#[case] with_known_witness: bool) {
    let mut commits = vec![RawCommit::new(0, add("a"))];
    if with_known_witness {
        commits.push(RawCommit::new(2, add("a")));
    }
    let selected = if with_known_witness { 3 } else { 2 };
    commits.push(RawCommit::new(
        selected,
        r#"{"remove":{"path":"a","dataChange":true}}"#,
    ));
    let report = lint::inspect_commits(&commits, selected, &config()).unwrap();
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Blocked),
        !with_known_witness,
        "{}",
        report.to_text()
    );
}

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn add(path: &str) -> String {
    format!(
        concat!(
            r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":10,"#,
            r#""modificationTime":1,"dataChange":true}}}}"#
        ),
        path = path
    )
}

#[rstest]
#[case("a", false)]
#[case("b", true)]
fn remove_needs_the_preceding_logical_file_identity(#[case] path: &str, #[case] invalid: bool) {
    // GIVEN: a complete history has exactly one live logical file.
    let original = add("a");
    let removal = format!(r#"{{"remove":{{"path":"{path}","dataChange":true}}}}"#);
    // WHEN: the selected commit removes either that identity or an absent one.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, original),
            RawCommit::new(1, removal.clone()),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: absence is a contradiction, while the legal removal closes its obligation.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == "content.file.identity")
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
#[case("add")]
#[case("remove")]
fn uniqueness_is_by_path_even_across_dv_identities(#[case] name: &str) {
    // GIVEN: two actions of one type use a common path and different deletion vectors.
    let action = |dv: &str| {
        let mut value: serde_json::Value = serde_json::from_str(&add("a")).unwrap();
        let mut payload = value["add"].take();
        payload["deletionVector"] = serde_json::json!({"storageType":"p", "pathOrInlineDv":dv,
            "offset":1, "sizeInBytes":8, "cardinality":1});
        serde_json::json!({name:payload}).to_string()
    };
    let bytes = format!(
        "{}\n{}",
        action("file:///one.bin"),
        action("file:///two.bin")
    );
    // WHEN: checking the actual source with both original occurrences.
    let report = lint::inspect_commits(&[RawCommit::new(0, bytes.clone())], 0, &config()).unwrap();
    // THEN: both witnesses survive in the path-level contradiction.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.primary.as_ref().unwrap().source.first_line, 2);
    assert!(
        finding
            .related
            .iter()
            .any(|location| location.source.first_line == 1)
    );
    for source in report.sources() {
        let offset = source.id.byte_offset;
        assert_eq!(
            source.bytes,
            bytes.as_bytes()[offset..offset + source.bytes.len()]
        );
    }
}

#[test]
fn alternative_singletons_do_not_fabricate_a_duplicate() {
    // GIVEN: each alternative source contains exactly one add for a common path.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, add("a")), RawCommit::new(0, add("a"))],
        0,
        &config(),
    )
    .unwrap();
    // THEN: the open cohort is a gap, never a cross-source duplicate.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn cross_version_metadata_updates_are_not_duplicate_actions() {
    // GIVEN: metadata updates reuse a path in successive commits, as allowed by the protocol.
    let mut updated: serde_json::Value = serde_json::from_str(&add("a")).unwrap();
    updated["add"]["tags"] = serde_json::json!({"writer":"updated"});
    updated["add"]["stats"] = serde_json::json!({"numRecords":2}).to_string().into();
    // WHEN: inspecting the update rather than merging all history into one cohort.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, add("a")),
            RawCommit::new(1, updated.to_string()),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: no duplicate is invented across versions.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.unique"
                && matches!(f.kind, DiagnosticKind::Blocked | DiagnosticKind::Violation)),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false)]
#[case(true)]
fn dv_tombstones_without_an_add_need_auxiliary_producer_proof(#[case] matching_add: bool) {
    // GIVEN: a DV tombstone with or without a matching historical ADD identity.
    let dv = serde_json::json!({"storageType":"p","pathOrInlineDv":"file:///dv",
        "offset":1,"sizeInBytes":8,"cardinality":1});
    let mut first: serde_json::Value = serde_json::from_str(&add("a")).unwrap();
    first["add"]["deletionVector"] = dv.clone();
    let first = if matching_add {
        first.to_string()
    } else {
        add("other")
    };
    let removal = serde_json::json!({"remove":{"path":"a","dataChange":false,
        "deletionVector":dv}})
    .to_string();
    // WHEN: no source-qualified auxiliary command is available to justify an orphan identity.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, first), RawCommit::new(1, removal)],
        1,
        &config(),
    )
    .unwrap();
    // THEN: a real ADD suffices; CRC arithmetic alone cannot establish tombstone validity.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Blocked),
        !matching_add,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(0)]
#[case(3)]
fn native_duplicate_paths_do_not_require_original_json(#[case] version: u64) {
    let schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let input = format!("{}\n{}", add("a"), add("a"));
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let report = lint::inspect_arrow(&batches, version, &config());
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert!(finding.primary.as_ref().unwrap().span.is_none());
    assert!(
        finding
            .related
            .iter()
            .all(|location| location.span.is_none())
    );
}

#[rstest]
#[case::original_target(0, false)]
#[case::removed_at_target_after_intervening_readd(1, true)]
#[case::current_qualified_target(2, false)]
fn restore_after_readd_preserves_the_original_closed_lifespan(
    #[case] target: u64,
    #[case] gap: bool,
) {
    // GIVEN: the original file is absent at v1, then re-added before a schema change.
    let metadata = |name: &str, dtype: &str| {
        json!({"metaData":{"id":"table","format":{"provider":"parquet","options":{}},
            "schemaString":json!({"type":"struct","fields":[
                {"name":name,"type":dtype,"nullable":true,"metadata":{}}]}).to_string(),
            "partitionColumns":[],"configuration":{}}})
    };
    let file = |stats: &str| {
        json!({"add":{"path":"a.parquet","size":10,"modificationTime":1,
            "dataChange":true,"partitionValues":{},"stats":stats}})
    };
    let original = format!(
        "{}\n{}\n{}",
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        metadata("p", "decimal(10,4)"),
        file(r#"{"numRecords":2,"minValues":{"p":1.2300}}"#),
    );
    let readd = file(r#"{ "minValues":{"p":123e-2},"numRecords":2 }"#);
    let selected = format!(
        "{}\n{}\n{readd}",
        json!({"commitInfo":{"operation":"RESTORE",
            "operationParameters":{"version":target.to_string()}}}),
        metadata("q", "long"),
    );
    // WHEN: the restore resolves its statistics schema through that exact historical target.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, original),
            RawCommit::new(1, r#"{"remove":{"path":"a.parquet","dataChange":true}}"#),
            RawCommit::new(2, readd.to_string()),
            RawCommit::new(3, selected),
        ],
        3,
        &config(),
    )
    .unwrap();
    // THEN: the absent target keeps a gap; both qualified live targets retain their schema.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "content.stats.schema"
                && finding.kind == DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text(),
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "content.stats.schema"
                && finding.kind == DiagnosticKind::Violation)
    );
}
