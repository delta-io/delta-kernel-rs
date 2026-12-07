use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use delta_integrity::lint::{
    self, Config, DiagnosticKind, Disposition, Execution, PathSegment, RawCommit,
};
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use rstest::rstest;
use serde_json::json;
use url::Url;

#[test]
fn valid_metadata_history_passes_without_normal_snapshot_loading() {
    let report = lint::inspect_commits(&[initial()], 0, &Config::default()).unwrap();
    assert_eq!(report.execution(), &Execution::Finished);
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.version" && c.disposition == Disposition::Evaluated
    }));
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.schema.serialization" && c.disposition == Disposition::Evaluated
    }));
}

#[rstest]
#[case::missing_initial(vec![RawCommit::new(1, "{\"commitInfo\":{}}")], 1, false)]
#[case::missing_selected(vec![initial()], 1, true)]
#[case::missing_all(vec![], 0, true)]
fn unavailable_history_cannot_produce_a_complete_inspection(
    #[case] commits: Vec<RawCommit>,
    #[case] version: u64,
    #[case] operational: bool,
) {
    let result = lint::inspect_commits(&commits, version, &Config::default());
    if operational {
        let failure = result.unwrap_err();
        let report = failure.partial_report();
        assert_eq!(report.exit_code(), 2);
        assert!(report.scope().resolved_targets.is_empty());
        assert_eq!(report.scope().selected_version, version);
        assert!(matches!(report.execution(), Execution::Failed(errors)
            if errors.iter().any(|error| error.operation == "selected target")));
    } else {
        let report = result.unwrap();
        assert!(!report.is_complete());
        assert!(
            report
                .findings()
                .iter()
                .any(|d| { d.rule == "LOG.BASELINE" && d.kind == DiagnosticKind::Blocked }),
            "{}",
            report.to_text()
        );
        assert_eq!(report.scope().resolved_targets, vec![version]);
    }
}

#[test]
fn missing_selected_commit_cannot_be_hidden() {
    let failure = lint::inspect_commits(&[], 0, &Config::default()).unwrap_err();
    assert_eq!(failure.partial_report().exit_code(), 2);
    assert!(failure.partial_report().scope().resolved_targets.is_empty());
}

#[rstest]
#[case::malformed("{\"add\":", "LOG.JSON", DiagnosticKind::Violation)]
#[case::multiple_actions("{\"add\":{},\"remove\":{}}", "LOG.ACTION", DiagnosticKind::Violation)]
#[case::null_action("{\"protocol\":null}", "LOG.ACTION", DiagnosticKind::Violation)]
#[case::duplicate_top_key(
    "{\"protocol\":{},\"protocol\":{}}",
    "LOG.DUPLICATE_KEY",
    DiagnosticKind::Blocked
)]
#[case::duplicate_nested_key(
    "{\"commitInfo\":{\"operation\":\"WRITE\",\"operation\":\"DELETE\"}}",
    "LOG.DUPLICATE_KEY",
    DiagnosticKind::Blocked
)]
fn ambiguous_and_malformed_raw_actions_are_located(
    #[case] raw: &str,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let report =
        lint::inspect_commits(&[initial(), RawCommit::new(1, raw)], 1, &Config::default()).unwrap();
    let diagnostic = report
        .findings()
        .iter()
        .find(|diagnostic| diagnostic.rule == rule && diagnostic.kind == kind)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(diagnostic.target, 1);
    let origin = diagnostic.primary.as_ref().unwrap();
    assert_eq!(origin.source.version, 1);
    assert_eq!(origin.source.source, "00000000000000000001.json");
    assert_eq!(origin.source.first_line, 1);
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == raw.as_bytes())
    );
}

#[test]
fn only_selected_commit_is_fully_validated() {
    // GIVEN: malformed historical protocol fields are replaced before the selected version.
    let commits = [
        RawCommit::new(0, "{\"protocol\":{\"minReaderVersion\":\"bad\"}}"),
        RawCommit::new(1, initial().bytes),
    ];
    // WHEN: preceding values only establish prerequisite state.
    let report = lint::inspect_commits(&commits, 1, &Config::default()).unwrap();
    // THEN: the replacement protocol is evaluated without a historical field violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.fields" && c.disposition == Disposition::Evaluated
    }));
    assert_eq!(report.scope().resolved_targets, vec![1]);
}

#[test]
fn missing_history_never_hides_selected_corruption() {
    let raw = "{\"protocol\":null}";
    let report = lint::inspect_commits(&[RawCommit::new(1, raw)], 1, &Config::default()).unwrap();
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.ACTION" && d.kind == DiagnosticKind::Violation }),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.BASELINE" && d.kind == DiagnosticKind::Blocked })
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == raw.as_bytes())
    );
}

#[test]
fn actual_preceding_parse_failure_retains_the_original_bytes() {
    // GIVEN: malformed preceding input remains separate from a valid selected replacement.
    let preceding = RawCommit::new(0, "bad JSON");
    let selected = RawCommit::new(1, initial().bytes);
    // WHEN: the malformed input is first a prerequisite, then selected in its own inspection.
    let report =
        lint::inspect_commits(&[preceding.clone(), selected], 1, &Config::default()).unwrap();
    let corrupt = lint::inspect_commits(&[preceding], 0, &Config::default()).unwrap();
    // THEN: an unavailable baseline is distinct from selected syntax corruption.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.BASELINE" && d.kind == DiagnosticKind::Blocked })
    );
    assert!(
        corrupt
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.JSON" && d.kind == DiagnosticKind::Violation })
    );
    for report in [&report, &corrupt] {
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.bytes == b"bad JSON")
        );
    }
}
#[test]
fn equivalent_root_url_spellings_preserve_available_log_evidence() {
    // GIVEN: storage canonicalizes the unreserved escape in the caller's root URL.
    let executor = Arc::new(MemoryExecutor {
        files: BTreeMap::from([(
            "file:///table/_delta_log/00000000000000000000.json".into(),
            initial().bytes.into(),
        )]),
        reads: Mutex::new(Vec::new()),
    });
    let engine = PlanBasedEngine::new(None, executor);
    // WHEN: acquisition receives a differently spelled but equivalent listed file URL.
    let report = lint::inspect_table(
        &engine,
        &Url::parse("file:///t%61ble/").unwrap(),
        0,
        &Config::default(),
    )
    .unwrap();
    // THEN: the actual commit is inspected without a false missing-history finding.
    assert_eq!(report.scope().resolved_targets, vec![0]);
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.version" && c.disposition == Disposition::Evaluated
    }));
}

#[test]
fn historical_utf8_failure_retains_a_baseline_gap_and_selected_syntax_violation() {
    // GIVEN: the selected commit is valid but the preceding bytes cannot be decoded.
    let executor = Arc::new(MemoryExecutor {
        files: BTreeMap::from([
            (
                "file:///table/_delta_log/00000000000000000000.json".into(),
                Bytes::from_static(&[0xff]),
            ),
            (
                "file:///table/_delta_log/00000000000000000001.json".into(),
                initial().bytes.into(),
            ),
        ]),
        reads: Mutex::new(Vec::new()),
    });
    let engine = PlanBasedEngine::new(None, executor);
    // WHEN: the same acquired bytes are inspected as preceding and selected input.
    let config = Config::default();
    let root = Url::parse("file:///table/").unwrap();
    let report = lint::inspect_table(&engine, &root, 1, &config).unwrap();
    let corrupt = lint::inspect_table(&engine, &root, 0, &config).unwrap();
    // THEN: baseline uncertainty retains invalid bytes; selecting them exposes syntax corruption.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.BASELINE" && d.kind == DiagnosticKind::Blocked }),
        "{}",
        report.to_text()
    );
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        corrupt
            .findings()
            .iter()
            .any(|d| { d.rule == "LOG.JSON" && d.kind == DiagnosticKind::Violation }),
        "{}",
        corrupt.to_text()
    );
    for report in [&report, &corrupt] {
        assert!(report.sources().iter().any(|source| source.bytes == [0xff]));
    }
}

#[test]
fn engine_inspection_uses_only_declarative_io_and_preserves_raw_evidence() {
    // GIVEN: only a declarative executor is available; every imperative handler panics.
    let executor = Arc::new(MemoryExecutor {
        files: BTreeMap::from([
            (
                "file:///table/_delta_log/00000000000000000000.json".into(),
                initial().bytes.into(),
            ),
            (
                "file:///table/_delta_log/00000000000000000000.checkpoint.parquet".into(),
                Bytes::from_static(b"not needed"),
            ),
            (
                "file:///table/_delta_log/_staged_commits/00000000000000000000.json".into(),
                Bytes::from_static(b"not a published commit"),
            ),
            (
                "file:///table/data.parquet".into(),
                Bytes::from_static(b"never read"),
            ),
        ]),
        reads: Mutex::new(Vec::new()),
    });
    let engine = PlanBasedEngine::new(None, executor.clone());
    // WHEN: metadata is inspected through declarative file listing and byte-read operations.
    let report = lint::inspect_table(
        &engine,
        &Url::parse("file:///table/").unwrap(),
        0,
        &Config::default(),
    )
    .unwrap();
    // THEN: the checkpoint's original corrupt bytes are read and rejected independently.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "checkpoint.container" && d.kind == DiagnosticKind::Violation }),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == b"not needed")
    );
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.version" && c.disposition == Disposition::Evaluated
    }));
    let reads = executor.reads.lock().unwrap();
    assert_eq!(reads.len(), 2);
    assert!(reads.contains(&"file:///table/_delta_log/00000000000000000000.json".into()));
    assert!(
        reads.contains(&"file:///table/_delta_log/00000000000000000000.checkpoint.parquet".into())
    );
}

#[rstest]
#[case("file:///table")]
#[case("file:///table/?query=1")]
#[case("file:///table/#fragment")]
fn invalid_root_is_rejected_before_engine_access(#[case] root: &str) {
    let engine = PlanBasedEngine::new(None, Arc::new(NoPlanAccess));
    let failure = lint::inspect_table(&engine, &Url::parse(root).unwrap(), 0, &Config::default())
        .unwrap_err();
    assert_eq!(failure.partial_report().exit_code(), 2);
    assert!(
        matches!(failure.partial_report().execution(), Execution::Failed(errors)
        if errors.iter().any(|error| error.operation == "root"))
    );
}

#[rstest]
#[case(ExecutorFailure::ListingRequest)]
#[case(ExecutorFailure::ListingStream)]
#[case(ExecutorFailure::ListingShape)]
#[case(ExecutorFailure::ReadRequest)]
#[case(ExecutorFailure::ReadStream)]
#[case(ExecutorFailure::ReadShape)]
#[case(ExecutorFailure::NoBytes)]
#[case(ExecutorFailure::ExtraBytes)]
fn executor_failures_and_wrong_results_remain_operational(#[case] fault: ExecutorFailure) {
    // GIVEN: the original executor fails at one request, lazy-stream or result-shape boundary.
    let engine = PlanBasedEngine::new(None, Arc::new(FailingExecutor(fault)));
    // WHEN: the pinned target requires that evidence.
    let failure = lint::inspect_table(
        &engine,
        &Url::parse("file:///table/").unwrap(),
        0,
        &Config::default(),
    )
    .unwrap_err();
    // THEN: the finalized partial report retains an operational failure instead of a rule gap.
    let report = failure.partial_report();
    assert_eq!(report.exit_code(), 2);
    let Execution::Failed(errors) = report.execution() else {
        panic!("{report:#?}")
    };
    assert!(!errors.is_empty());
}

#[test]
fn later_commits_are_ignored_and_results_are_deterministic() {
    let config = Config {
        content: true,
        ..Default::default()
    };
    let commits = [RawCommit::new(2, "bad future JSON"), initial()];
    let first = lint::inspect_commits(&commits, 0, &config).unwrap();
    let second = lint::inspect_commits(&commits, 0, &config).unwrap();
    assert_eq!(first.to_json().unwrap(), second.to_json().unwrap());
    assert_eq!(first.scope().resolved_targets, vec![0]);
    assert!(!first.has_violations(), "{}", first.to_text());
    assert!(first.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.version" && c.disposition == Disposition::Evaluated
    }));
    assert!(!first.sources().iter().any(|source| source.id.version == 2));
}

#[test]
fn metadata_group_keeps_content_exclusions_explicit() {
    let report = lint::inspect_commits(&[initial()], 0, &Config::default()).unwrap();
    assert!(!report.config().content);
    assert!(
        report
            .exclusions()
            .iter()
            .any(|entry| entry.rule == "content.stats.required")
    );
    assert!(report.coverage().iter().any(|c| {
        c.rule == "metadata.protocol.version" && c.disposition == Disposition::Evaluated
    }));
}

#[test]
fn provenance_promises_examine_selected_writer_output() {
    let selected = initial();
    let report =
        lint::inspect_commits(std::slice::from_ref(&selected), 0, &Config::default()).unwrap();
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "log.commitInfo.presence" && d.kind == DiagnosticKind::Advice })
    );
    assert!(report.coverage().iter().any(|c| {
        c.rule == "log.commitInfo.presence" && c.disposition == Disposition::Evaluated
    }));
    let actions: Vec<serde_json::Value> = std::str::from_utf8(&selected.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        !actions
            .iter()
            .any(|action| action.get("commitInfo").is_some())
    );
}
#[test]
fn unknown_actions_still_count_for_commit_info_position() {
    // GIVEN: forward-compatible unknown actions precede ICT provenance in the original commit.
    let mut actions: Vec<serde_json::Value> = std::str::from_utf8(&initial().bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    actions[0] = json!({"protocol":{"minReaderVersion":1,
                "minWriterVersion":7,
                "writerFeatures":["inCommitTimestamp"]}});
    actions[1]["metaData"]["configuration"] = json!({"delta.enableInCommitTimestamps":"true"});
    let raw = format!(
        "{}\n{}\n{}\n{}",
        json!({"futureAction":{}}),
        json!({"commitInfo":{"inCommitTimestamp":10}}),
        actions[0],
        actions[1]
    );
    // WHEN: the selected commit is inspected without projecting out unrecognized action rows.
    let report = lint::inspect_commits(&[RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: ICT commitInfo is not first, even though the preceding action has unknown semantics.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.commitInfo"
                && finding.kind == DiagnosticKind::Violation
                && (finding.expected.contains("first") || finding.observed.contains("first"))),
        "{:#?}",
        report.findings()
    );
}

#[rstest]
#[case::missing_path(json!({"add":{"size":1}}))]
#[case::wrong_domain_removal(json!({"domainMetadata":{"domain":"user",
                    "removed":"false",
                    "configuration":"opaque"}}))]
#[case::malformed_dv_identity(json!({"add":{"path":"old.parquet",
                    "deletionVector":{"storageType":"u"}}}))]
fn malformed_preceding_identity_cannot_disappear_during_replay(#[case] action: serde_json::Value) {
    // GIVEN: the original historical action remains byte-for-byte in version zero.
    let mut first = initial();
    let original_line = format!("{action}\n");
    first.bytes.extend_from_slice(original_line.as_bytes());
    let commits = [first, RawCommit::new(1, "{\"commitInfo\":{}}")];
    // WHEN: metadata-only inspection pins the later commit.
    let report = lint::inspect_commits(&commits, 1, &Config::default()).unwrap();
    // THEN: the syntax/history foundation is checked and the old evidence remains owned.
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| { c.rule == "LOG.BASELINE" && c.disposition == Disposition::Evaluated })
    );
    assert_eq!(report.scope().resolved_targets, vec![1]);
    if action.get("domainMetadata").is_some() {
        assert!(report.sources().iter().any(|source| {
            source.id.version == 0
                && source.id.first_line == 3
                && source.bytes == original_line.as_bytes()
        }));
        // A malformed domain flag is a located metadata contradiction and opens domain population.
        assert!(
            report.findings().iter().any(|d| {
                d.rule == "metadata.domain.fields"
                    && d.kind == DiagnosticKind::Violation
                    && d.primary.as_ref().is_some_and(|origin| {
                        origin.source.version == 0
                            && origin.source.first_line == 3
                            && origin.path
                                == vec![
                                    PathSegment::Key("domainMetadata".into()),
                                    PathSegment::Key("removed".into()),
                                ]
                    })
            }),
            "{}",
            report.to_text()
        );
        assert!(report.findings().iter().any(|d| {
            d.rule == "metadata.domain.dependency"
                && d.kind == DiagnosticKind::Blocked
                && d.observed.contains("domain state enumeration")
                && !d.causes.is_empty()
        }));
    } else {
        // Metadata selection excludes file guarantees; enable content over the SAME inputs.
        assert!(
            report
                .exclusions()
                .iter()
                .any(|e| e.rule == "content.file.physical")
        );
        let content = lint::inspect_commits(
            &commits,
            1,
            &Config {
                content: true,
                ..Default::default()
            },
        )
        .unwrap();
        // Unknown file membership is not an empty file population or a successful file check.
        assert!(
            content.findings().iter().any(|d| {
                d.rule == "content.file.physical"
                    && d.kind == DiagnosticKind::Blocked
                    && d.observed == "selected file-reference enumeration is incomplete"
            }),
            "{}",
            content.to_text()
        );
        assert!(content.coverage().iter().any(|c| {
            c.rule == "content.file.physical" && c.disposition == Disposition::Blocked
        }));
        // Select the SAME corrupt original to test its source contract and referenced bytes.
        let corrupt = lint::inspect_commits(
            &commits,
            0,
            &Config {
                content: true,
                ..Default::default()
            },
        )
        .unwrap();
        let field = if action["add"].get("path").is_none() {
            "path"
        } else {
            "deletionVector"
        };
        assert!(
            corrupt.findings().iter().any(|d| {
                d.rule == "LOG.STRUCTURE"
                    && d.kind == DiagnosticKind::Violation
                    && d.primary.as_ref().is_some_and(|origin| {
                        origin.source.version == 0
                            && origin.source.first_line == 3
                            && if field == "path" {
                                d.observed == "field \"path\" absent"
                                    && origin.path == vec![PathSegment::Key("add".into())]
                            } else {
                                origin.path.starts_with(&[
                                    PathSegment::Key("add".into()),
                                    PathSegment::Key(field.into()),
                                ])
                            }
                    })
            }),
            "{}",
            corrupt.to_text()
        );
        assert!(corrupt.sources().iter().any(|source| {
            source.id.version == 0
                && source.id.first_line == 3
                && source.bytes == original_line.as_bytes()
        }));
        for inspected in [&report, &content, &corrupt] {
            referenced_sources(inspected, &commits);
        }
    }
}

#[test]
fn legal_preceding_add_remove_pair_retains_original_history() {
    // GIVEN: a real prior Add precedes a permitted same-identity Add/Remove pair.
    let mut first = initial();
    let add = json!({"add":{"path":"a.parquet",
                "size":1,
                "partitionValues":{},
                "modificationTime":0,
                "dataChange":true}});
    first.bytes.extend_from_slice(format!("{add}\n").as_bytes());
    let conflict = format!(
        "{add}\n{}",
        json!({"remove":{"path":"a.parquet","dataChange":true}})
    );
    // WHEN: a later commit uses that history as its preceding state.
    let commits = [
        first,
        RawCommit::new(1, conflict),
        RawCommit::new(2, "{\"commitInfo\":{}}"),
    ];
    let report = lint::inspect_commits(&commits, 2, &Config::default()).unwrap();
    // THEN: the old blanket conflict does not invalidate the assessed foundation or lose evidence.
    assert!(!report.has_violations(), "{}", report.to_text());
    for rule in ["LOG.HISTORY", "LOG.BASELINE"] {
        assert!(
            report
                .coverage()
                .iter()
                .any(|c| { c.rule == rule && c.disposition == Disposition::Evaluated })
        );
    }
    assert_eq!(report.scope().resolved_targets, vec![2]);
    referenced_sources(&report, &commits);
}

#[rstest]
#[case::valid_observed_size(1, false)]
#[case::negative_observed_size(-1, true)]
fn missing_baseline_is_unknown_but_observed_contradictions_still_fail(
    #[case] size: i64,
    #[case] expect_violation: bool,
) {
    // GIVEN: the selected add is available, but its protocol and preceding metadata are not.
    let commit = RawCommit::new(
        3,
        json!({"add":{
            "path":"data.parquet","partitionValues":{},"size":size,
            "modificationTime":0,"dataChange":true
        }})
        .to_string(),
    );
    let options = Config {
        content: true,
        ..Default::default()
    };
    // WHEN: independent checks run despite the incomplete baseline.
    let report = lint::inspect_commits(&[commit], 3, &options).unwrap();
    // THEN: unknown prior state is not corruption, while a negative observed byte count is.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked)
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Violation),
        expect_violation,
        "{:#?}",
        report.findings()
    );
    assert!(
        report.coverage().iter().any(|c| {
            c.rule == "content.action.ranges" && c.disposition == Disposition::Evaluated
        })
    );
}

#[rstest]
#[case::oss_checkpoint([
    include_str!(concat!(
        "../../kernel/tests/data/with_checkpoint_no_last_checkpoint/_delta_log/",
             "00000000000000000000.json")),
    include_str!(concat!(
        "../../kernel/tests/data/with_checkpoint_no_last_checkpoint/_delta_log/",
             "00000000000000000001.json")),
], &[])]
#[case::dbr_deletion_vector([
    include_str!(concat!("../../kernel/tests/data/table-with-dv-small/_delta_log/",
             "00000000000000000000.json")),
    include_str!(concat!("../../kernel/tests/data/table-with-dv-small/_delta_log/",
             "00000000000000000001.json")),
], &["metadata.id"])]
#[case::oss_statistics([
    include_str!("../../kernel/tests/data/parsed-stats/_delta_log/00000000000000000000.json"),
    include_str!("../../kernel/tests/data/parsed-stats/_delta_log/00000000000000000001.json"),
], &[])]
fn writer_fixtures_have_only_documented_synthetic_violations(
    #[case] json: [&str; 2],
    #[case] expected: &[&str],
) {
    // GIVEN: existing writer fixtures include legacy protocols and DBR deletion-vector replacement.
    let commits = [RawCommit::new(0, json[0]), RawCommit::new(1, json[1])];
    let options = Config {
        content: true,
        ..Default::default()
    };
    // WHEN: the selected commit and surviving file metadata are checked from original JSON.
    let report = lint::inspect_commits(&commits, 1, &options).unwrap();
    // THEN: the DV fixture's synthetic "testId" is invalid; its file-transition pattern stays
    // valid.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(
        violations
            .iter()
            .map(|finding| finding.rule.as_str())
            .collect::<Vec<_>>(),
        expected,
        "{violations:#?}"
    );
}

fn initial() -> RawCommit {
    let protocol = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}});
    let schema = json!({"type":"struct",
            "fields":[{"name":"id",
                    "type":"long",
                    "nullable":true,
                    "metadata":{}}]});
    let metadata = json!({"metaData":{
        "id":"00000000-0000-0000-0000-000000000001",
        "format":{"provider":"parquet","options":{}},
        "schemaString":schema.to_string(),"partitionColumns":[],"configuration":{}
    }});
    RawCommit::new(0, format!("{protocol}\n{metadata}\n"))
}

struct MemoryExecutor {
    files: BTreeMap<String, Bytes>,
    reads: Mutex<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExecutorFailure {
    ListingRequest,
    ListingStream,
    ListingShape,
    ReadRequest,
    ReadStream,
    ReadShape,
    NoBytes,
    ExtraBytes,
}

struct FailingExecutor(ExecutorFailure);

impl PlanExecutor for FailingExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        let failure = || KernelError::generic("executor acquisition failure");
        match operation {
            Operation::IoOperation(IoOperation::FileListing { .. }) => match self.0 {
                ExecutorFailure::ListingRequest => Err(failure()),
                ExecutorFailure::ListingShape => Ok(PlanResult::Unit),
                _ => {
                    let meta = FileMeta::new(
                        Url::parse("file:///table/_delta_log/00000000000000000000.json").unwrap(),
                        0,
                        0,
                    );
                    let mut result = vec![Ok(meta)];
                    if self.0 == ExecutorFailure::ListingStream {
                        result.push(Err(failure()));
                    }
                    Ok(PlanResult::FileMeta(Box::new(result.into_iter())))
                }
            },
            Operation::IoOperation(IoOperation::ReadBytes { .. }) => match self.0 {
                ExecutorFailure::ReadRequest => Err(failure()),
                ExecutorFailure::ReadShape => Ok(PlanResult::Unit),
                _ => {
                    let mut result = vec![Ok(Bytes::from(initial().bytes))];
                    match self.0 {
                        ExecutorFailure::ReadStream => result.push(Err(failure())),
                        ExecutorFailure::ExtraBytes => result.push(Ok(Bytes::new())),
                        ExecutorFailure::NoBytes => result.clear(),
                        _ => {}
                    }
                    Ok(PlanResult::Bytes(Box::new(result.into_iter())))
                }
            },
            _ => panic!("inspection must only execute read-only log I/O operations"),
        }
    }
}

impl PlanExecutor for MemoryExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::IoOnly
    }

    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, end }) => {
                assert!(end.is_none());
                let files = self
                    .files
                    .iter()
                    .filter(|(key, _)| {
                        Url::parse(key)
                            .unwrap()
                            .to_file_path()
                            .unwrap()
                            .starts_with(url.to_file_path().unwrap())
                    })
                    .map(|(key, value)| {
                        Ok(FileMeta::new(
                            Url::parse(key).unwrap(),
                            0,
                            value.len() as u64,
                        ))
                    })
                    .collect::<Vec<_>>();
                Ok(PlanResult::FileMeta(Box::new(files.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                let result = files
                    .into_iter()
                    .map(|(url, range)| {
                        assert!(range.is_none());
                        self.reads.lock().unwrap().push(url.to_string());
                        self.files
                            .get(url.as_str())
                            .cloned()
                            .ok_or_else(|| KernelError::file_not_found(url.as_str()))
                    })
                    .collect::<Vec<_>>();
                Ok(PlanResult::Bytes(Box::new(result.into_iter())))
            }
            _ => panic!("inspection must only list log files and read their original bytes"),
        }
    }
}

struct NoPlanAccess;

impl PlanExecutor for NoPlanAccess {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        panic!("invalid table roots must be rejected before executor access")
    }

    fn execute_op(&self, _: Operation) -> KernelResult<PlanResult> {
        panic!("invalid table roots must be rejected before executor access")
    }
}

fn referenced_sources(report: &lint::Report, commits: &[RawCommit]) {
    for source in report.sources() {
        let input = commits
            .iter()
            .find(|commit| commit.version == source.id.version && commit.source == source.id.source)
            .unwrap();
        let start = source.id.byte_offset;
        assert_eq!(source.bytes, input.bytes[start..start + source.bytes.len()]);
    }
    for origin in report
        .findings()
        .iter()
        .flat_map(|d| d.primary.iter().chain(&d.related))
        .chain(report.causes().iter().flat_map(|cause| &cause.origins))
    {
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        );
    }
}
