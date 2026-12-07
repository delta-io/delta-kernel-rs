pub mod common;
use std::collections::BTreeSet;
use std::fs;
use std::sync::{Arc, Mutex};

use delta_integrity::lint::{self, Config};
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use rstest::rstest;
use tempfile::tempdir;
use url::Url;

const PARTIAL_METADATA: &[u8] = b"{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n\
    {\"metaData\":{\"id\":\"table\"}}\n\
    {\"commitInfo\":{\"operation\":\"CREATE TABLE\"}}\n";
const INVALID: &[u8] = b"{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":2}}\n\
    {\"commitInfo\":{\"operation\":\"CREATE TABLE\"}}\n";

const VALID: &[u8] = common::VALID_COMMIT;

fn config() -> Config {
    Config::default()
}

#[test]
fn production_local_inspection_reads_original_commit_bytes() {
    // GIVEN: a local table has valid original commit bytes and no selected-version CRC.
    let table = tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        VALID,
    )
    .unwrap();
    // WHEN: the production entry point inspects the explicit selected version.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &config()).unwrap();
    // THEN: checking is complete, while optional CRC advice is promoted to lint failure.
    assert!(!report.is_success());
    assert!(report.is_complete());
    assert!(!report.has_violations());
    assert_eq!(report.exit_code(), 1);
    assert_eq!(report.findings().len(), 1);
    let advice = &report.findings()[0];
    assert_eq!(advice.rule, "crc.optional");
    assert_eq!(advice.kind, lint::DiagnosticKind::Advice);
    assert_eq!(advice.basis, lint::Basis::Recommendation);
    assert_eq!(advice.severity, lint::Severity::Error);
    assert_eq!(advice.target, 0);
    assert!(advice.primary.is_none());
    assert_eq!(
        lint::inventory()
            .iter()
            .find(|rule| rule.id == "crc.optional")
            .unwrap()
            .severity,
        lint::Severity::Warning
    );

    // WHEN: the same bytes are supplied without directory-listing evidence.
    let raw = lint::inspect_commits(&[lint::RawCommit::new(0, VALID)], 0, &config()).unwrap();
    // THEN: raw commits establish no CRC absence and finish without advice.
    assert!(raw.is_success(), "{}", raw.to_text());
    assert!(raw.is_complete());
    assert!(raw.findings().is_empty());
    assert_eq!(raw.exit_code(), 0);
}

#[rstest]
#[case::path(false)]
#[case::file_url(true)]
fn production_local_inspection_retains_invalid_original_evidence(#[case] file_url: bool) {
    // GIVEN: a table path contains URL-reserved characters and an invalid original protocol.
    let parent = tempdir().unwrap();
    let table = parent.path().join("table # percent% space");
    fs::create_dir_all(table.join("_delta_log")).unwrap();
    fs::write(table.join("_delta_log/00000000000000000000.json"), INVALID).unwrap();
    let input = if file_url {
        Url::from_directory_path(&table).unwrap().to_string()
    } else {
        table.to_str().unwrap().into()
    };
    // WHEN: production inspection reads the selected version.
    let report = lint::inspect_local(&input, 0, &config()).unwrap();
    drop(parent);
    // THEN: the owned report retains a located contradiction and exact original source bytes.
    assert_eq!(report.exit_code(), 1);
    assert!(report.has_violations());
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.protocol.version"
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.source.first_line == 1)
    }));
    assert!(report.sources().iter().any(|source| {
        source.bytes == b"{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":2}}\n"
    }));
}

#[test]
fn production_local_inspection_never_falls_back_from_a_missing_selected_version() {
    // GIVEN: version zero exists, while the explicitly requested version one does not.
    let table = tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        VALID,
    )
    .unwrap();
    // WHEN: the caller pins the missing target.
    let failure = lint::inspect_local(table.path().to_str().unwrap(), 1, &config()).unwrap_err();
    // THEN: acquisition fails operationally without treating the readable witness as its target.
    let partial = failure.partial_report();
    assert_eq!(partial.exit_code(), 2);
    assert!(partial.scope().resolved_targets.is_empty());
    assert_eq!(partial.scope().selected_version, 1);
}

#[rstest]
#[case::remote("https://example.com/table/")]
#[case::remote_file("file://remote-host/table/")]
#[case::query("file:///table/?config=unexpected")]
#[case::fragment("file:///table/#unexpected")]
fn production_local_inspection_rejects_nonlocal_or_qualified_urls(#[case] input: &str) {
    let failure = lint::inspect_local(input, 0, &config()).unwrap_err();
    assert_eq!(failure.partial_report().exit_code(), 2);
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    ListingShape,
    ListingExecution,
    ListingStream,
    ReadShape,
    ReadExecution,
    ReadStream,
    ReadTrailingError,
    ReadTrailingErrors,
    ReadExtra,
    ReadEmpty,
}

struct EvidenceExecutor {
    entries: Vec<FileMeta>,
    fault: Fault,
    reads: Mutex<Vec<Url>>,
}

impl EvidenceExecutor {
    fn new(names: &[&str], fault: Fault) -> Self {
        let root = Url::parse("memory:///table/_delta_log/").unwrap();
        Self {
            entries: names
                .iter()
                .map(|name| FileMeta::new(root.join(name).unwrap(), 7, 0))
                .collect(),
            fault,
            reads: Mutex::new(Vec::new()),
        }
    }
}

impl PlanExecutor for EvidenceExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }

    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, end }) => {
                assert_eq!(url.as_str(), "memory:///table/_delta_log/");
                assert!(end.is_none());
                if matches!(self.fault, Fault::ListingShape) {
                    return Ok(PlanResult::Unit);
                }
                if matches!(self.fault, Fault::ListingExecution) {
                    return Err(KernelError::generic("listing execution failed"));
                }
                let mut entries: Vec<_> = self.entries.iter().cloned().map(Ok).collect();
                if matches!(self.fault, Fault::ListingStream) {
                    entries.insert(1, Err(KernelError::generic("lazy listing failed")));
                }
                Ok(PlanResult::FileMeta(Box::new(entries.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                assert_eq!(files.len(), 1);
                let (url, range) = &files[0];
                assert!(range.is_none());
                self.reads.lock().unwrap().push(url.clone());
                let data = if url.path().ends_with("00000000000000000001.json") {
                    INVALID
                } else {
                    VALID
                };
                let stream = match self.fault {
                    Fault::ReadShape => return Ok(PlanResult::Unit),
                    Fault::ReadExecution => {
                        return Err(KernelError::generic("read execution failed"));
                    }
                    Fault::ReadStream => vec![Err(KernelError::generic("lazy read failed"))],
                    Fault::ReadTrailingError => vec![
                        Ok(data.into()),
                        Err(KernelError::generic("late read failed")),
                    ],
                    Fault::ReadTrailingErrors => vec![
                        Ok(data.into()),
                        Err(KernelError::generic("z")),
                        Err(KernelError::generic("a")),
                        Err(KernelError::generic("a")),
                    ],
                    Fault::ReadExtra => vec![Ok(data.into()), Ok(data.into())],
                    Fault::ReadEmpty => Vec::new(),
                    _ => vec![Ok(data.into())],
                };
                Ok(PlanResult::Bytes(Box::new(stream.into_iter())))
            }
            other => panic!("unexpected operation: {other:?}"),
        }
    }
}

fn inspect_executor(
    executor: &Arc<EvidenceExecutor>,
    target: u64,
) -> Result<lint::Report, lint::InspectionFailure> {
    let engine = PlanBasedEngine::new(None, executor.clone());
    lint::inspect_table(
        &engine,
        &Url::parse("memory:///table/").unwrap(),
        target,
        &config(),
    )
}

#[test]
fn declarative_acquisition_reads_commits_and_supported_metadata_through_the_pinned_target_once() {
    // GIVEN: unordered history, duplicate listing entries, artifacts, and out-of-scope files.
    let executor = Arc::new(EvidenceExecutor::new(
        &[
            "00000000000000000002.json",
            "00000000000000000001.json",
            "00000000000000000000.json",
            "00000000000000000000.json",
            "00000000000000000000.crc",
            "00000000000000000000.checkpoint.parquet",
            "_sidecars/part.parquet",
            "../data.parquet",
            "../_delta_log_neighbor/00000000000000000000.json",
            "00000000000000000000.json?other=object",
            "nested/00000000000000000000.json",
        ],
        Fault::None,
    ));
    // WHEN: the declarative public seam inspects version one with panicking legacy handlers.
    let report = inspect_executor(&executor, 1).unwrap();
    // THEN: commits stay ordered and deduplicated; only supported metadata artifacts add reads.
    let mut reads: Vec<_> = executor
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(Url::as_str)
        .map(str::to_owned)
        .collect();
    assert_eq!(
        reads
            .iter()
            .filter(|url| url.ends_with(".json"))
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "memory:///table/_delta_log/00000000000000000000.json",
            "memory:///table/_delta_log/00000000000000000001.json",
        ]
    );
    reads.sort_unstable();
    assert_eq!(
        reads,
        [
            "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
            "memory:///table/_delta_log/00000000000000000000.crc",
            "memory:///table/_delta_log/00000000000000000000.json",
            "memory:///table/_delta_log/00000000000000000001.json",
        ]
    );
    assert_eq!(report.scope().resolved_targets, vec![1]);
    assert_eq!(report.scope().prerequisite_versions, vec![0]);
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.protocol.version"
            && finding.kind == lint::DiagnosticKind::Violation
            && finding.primary.as_ref().is_some_and(|origin| {
                origin.source.version == 1
                    && origin.source.source
                        == "memory:///table/_delta_log/00000000000000000001.json"
            })
    }));
}

#[rstest]
#[case::listing_shape(Fault::ListingShape)]
#[case::listing_execution(Fault::ListingExecution)]
#[case::read_shape(Fault::ReadShape)]
#[case::read_execution(Fault::ReadExecution)]
#[case::lazy_read(Fault::ReadStream)]
#[case::no_bytes(Fault::ReadEmpty)]
fn declarative_acquisition_failures_remain_operational(#[case] fault: Fault) {
    // GIVEN: an executor fails its operation, result shape, or lazy byte-result contract.
    let executor = Arc::new(EvidenceExecutor::new(&["00000000000000000000.json"], fault));
    // WHEN: the selected target cannot be acquired completely.
    let failure = inspect_executor(&executor, 0).unwrap_err();
    // THEN: configuration cannot suppress acquisition failure or fabricate a resolved target.
    assert_eq!(failure.partial_report().exit_code(), 2);
    let lint::Execution::Failed(errors) = failure.partial_report().execution() else {
        panic!("acquisition failure must retain its operational errors");
    };
    assert!(!errors.is_empty());
}

#[rstest]
#[case::listing_error(Fault::ListingStream)]
#[case::trailing_read_error(Fault::ReadTrailingError)]
#[case::extra_read_result(Fault::ReadExtra)]
fn partial_reports_preserve_useful_evidence_after_lazy_or_shape_failure(#[case] fault: Fault) {
    // GIVEN: valid original target bytes are available despite a separate stream contract failure.
    let executor = Arc::new(EvidenceExecutor::new(&["00000000000000000001.json"], fault));
    // WHEN: useful original evidence is followed by an operational failure.
    let failure = inspect_executor(&executor, 1).unwrap_err();
    drop(executor);
    // THEN: located contradictions and their source bytes survive in the owned partial report.
    let partial = failure.partial_report();
    assert_eq!(partial.exit_code(), 2);
    assert_eq!(partial.scope().resolved_targets, vec![1]);
    assert_eq!(
        partial.scope().evidence_enumeration_closed,
        !matches!(fault, Fault::ListingStream)
    );
    assert!(partial.has_violations());
    assert!(
        partial
            .sources()
            .iter()
            .any(|source| source.bytes.starts_with(b"{\"protocol\""))
    );
    assert!(partial.to_text().contains("metadata.protocol.version"));
    assert!(partial.to_json().unwrap().contains("operational_failure"));
}

#[test]
fn trailing_read_errors_match_the_final_partial_report_after_sorting_and_deduplication() {
    // GIVEN: useful corrupt bytes precede unsorted duplicate errors from the same read stream.
    let executor = Arc::new(EvidenceExecutor::new(
        &["00000000000000000001.json"],
        Fault::ReadTrailingErrors,
    ));
    // WHEN: public acquisition returns its owned operational partial report after inputs drop.
    let failure = inspect_executor(&executor, 1).unwrap_err();
    drop(executor);
    let lint::InspectionFailure::Operational { errors, partial } = failure;
    // THEN: both interfaces expose the same normalized errors and keep the prior real finding.
    assert_eq!(partial.exit_code(), 2);
    let finding = partial
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "metadata.protocol.version"
                && finding.kind == lint::DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", partial.to_text()));
    let origin = finding.primary.as_ref().unwrap();
    assert!(partial.sources().iter().any(|source| {
        source.id == origin.source
            && source.bytes == b"{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":2}}\n"
    }));
    let expected = ["a", "z"]
        .map(|message| lint::ExecutionError {
            operation: "read".into(),
            source: Some("memory:///table/_delta_log/00000000000000000001.json".into()),
            message: KernelError::generic(message).to_string(),
        })
        .to_vec();
    assert_eq!(
        partial.execution(),
        &lint::Execution::Failed(expected.clone())
    );
    assert_eq!(errors, expected);
}

#[test]
fn disabled_groups_local_inspection_returns_before_path_validation() {
    // GIVEN: both checking groups are disabled and the path would otherwise be rejected.
    let config = Config {
        metadata: false,
        content: false,
        ..Default::default()
    };
    // WHEN: production inspection receives an intentionally unresolvable remote input.
    let report =
        lint::inspect_local("https://invalid.example/table/?x#fragment", 9, &config).unwrap();
    // THEN: the no-op succeeds without resolving a target or performing any check.
    assert!(report.is_success());
    assert!(report.scope().resolved_targets.is_empty());
    assert!(report.coverage().is_empty());
    assert!(!report.exclusions().is_empty());
}

#[test]
fn acquisition_reads_supported_historical_artifacts_and_retains_their_original_evidence() {
    // GIVEN: historical CRCs and checkpoints coexist with future artifacts and a selected target.
    let executor = Arc::new(EvidenceExecutor::new(
        &[
            "00000000000000000000.crc",
            "00000000000000000000.checkpoint.parquet",
            "00000000000000000001.crc",
            "00000000000000000002.crc",
            "00000000000000000000.00000000000000000001.compacted.json",
            "_last_checkpoint",
            "00000000000000000001.json",
        ],
        Fault::None,
    ));
    let engine = PlanBasedEngine::new(None, executor.clone());
    // WHEN: the artifact obligation is enabled at the selected version one.
    let report = lint::inspect_table(
        &engine,
        &Url::parse("memory:///table/").unwrap(),
        1,
        &config(),
    )
    .unwrap();
    // THEN: multiple checks retain each artifact's identity without losing historical CRCs.
    let artifacts: BTreeSet<_> = report
        .coverage()
        .iter()
        .filter_map(|coverage| {
            if let lint::Subject::Artifact(source) = &coverage.subject {
                Some(source.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        artifacts.into_iter().collect::<Vec<_>>(),
        [
            "memory:///table/_delta_log/00000000000000000000.00000000000000000001.compacted.json",
            "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
            "memory:///table/_delta_log/00000000000000000000.crc",
            "memory:///table/_delta_log/00000000000000000001.crc",
            "memory:///table/_delta_log/_last_checkpoint",
        ]
    );
    let mut reads: Vec<_> = executor
        .reads
        .lock()
        .unwrap()
        .iter()
        .map(Url::as_str)
        .map(str::to_owned)
        .collect();
    reads.sort_unstable();
    assert_eq!(
        reads,
        [
            "memory:///table/_delta_log/00000000000000000000.00000000000000000001.compacted.json",
            "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
            "memory:///table/_delta_log/00000000000000000000.crc",
            "memory:///table/_delta_log/00000000000000000001.crc",
            "memory:///table/_delta_log/00000000000000000001.json",
            "memory:///table/_delta_log/_last_checkpoint",
        ]
    );
    assert_eq!(report.scope().resolved_targets, vec![1]);
    for (source, version, rule) in [
        (
            "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
            0,
            "checkpoint.container",
        ),
        (
            "memory:///table/_delta_log/00000000000000000000.crc",
            0,
            "crc.fields",
        ),
        (
            "memory:///table/_delta_log/00000000000000000001.crc",
            1,
            "crc.fields",
        ),
        (
            "memory:///table/_delta_log/_last_checkpoint",
            0,
            "checkpoint.hint.fields",
        ),
    ] {
        assert!(report.sources().iter().any(|original| {
            original.id.source == source
                && original.id.version == version
                && original.bytes == VALID
        }));
        assert!(report.findings().iter().any(|finding| {
            finding.target == 1
                && finding.rule == rule
                && finding.kind == lint::DiagnosticKind::Violation
                && finding.primary.as_ref().is_some_and(|origin| {
                    origin.source.source == source && origin.source.version == version
                })
        }));
    }
    assert!(report.sources().iter().any(|source| {
        source.id.source
            == "memory:///table/_delta_log/00000000000000000000.00000000000000000001.compacted.json"
            && source.bytes == VALID
    }));
}

#[cfg(unix)]
#[test]
fn production_local_inspection_rejects_a_symlink_as_the_listing_root() {
    // GIVEN: the log directory is a symlink to evidence outside the requested table.
    let table = tempdir().unwrap();
    let external_log = tempdir().unwrap();
    fs::write(external_log.path().join("00000000000000000000.json"), VALID).unwrap();
    std::os::unix::fs::symlink(external_log.path(), table.path().join("_delta_log")).unwrap();
    // WHEN: production acquisition attempts to enumerate the table log.
    let failure = lint::inspect_local(table.path().to_str().unwrap(), 0, &config()).unwrap_err();
    // THEN: the executor refuses directory-symlink traversal and resolves no selected target.
    assert_eq!(failure.partial_report().exit_code(), 2);
    assert!(failure.partial_report().scope().resolved_targets.is_empty());
}

struct NoPlanAccess;

impl PlanExecutor for NoPlanAccess {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        panic!("unexpected executor capability lookup")
    }

    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        panic!("unexpected operation: {operation:?}")
    }
}

#[test]
fn disabled_groups_skips_executor_capabilities_and_io_and_retains_unresolved_requested_scope() {
    // GIVEN: executor capabilities and operations panic, and the URL is not a directory.
    let engine = PlanBasedEngine::new(None, Arc::new(NoPlanAccess));
    let config = Config {
        metadata: false,
        content: false,
        ..Default::default()
    };
    // WHEN: neither checking group requests any checks.
    let report = lint::inspect_table(
        &engine,
        &Url::parse("memory:///not-a-directory").unwrap(),
        42,
        &config,
    )
    .unwrap();
    // THEN: success retains the request and exclusions, with no capability or discovery claim.
    assert_eq!(report.exit_code(), 0);
    assert!(report.coverage().is_empty());
    assert!(!report.exclusions().is_empty());
    assert_eq!(report.scope().selected_version, 42);
    assert!(report.scope().resolved_targets.is_empty());
    assert!(!report.scope().evidence_enumeration_closed);
    assert!(!report.is_complete());
}

#[test]
fn equivalent_artifact_listings_keep_distinct_stable_cause_ids_and_original_evidence() {
    // GIVEN: the same two artifacts and original commit arrive in opposite listing orders.
    let names = [
        "00000000000000000000.crc",
        "00000000000000000000.checkpoint.parquet",
        "00000000000000000000.json",
    ];
    let mut reports = Vec::new();
    for entries in [names.to_vec(), names.into_iter().rev().collect()] {
        let executor = Arc::new(EvidenceExecutor::new(&entries, Fault::None));
        let engine = PlanBasedEngine::new(None, executor.clone());
        // WHEN: declarative acquisition inspects the same original commits and artifacts.
        let report = lint::inspect_table(
            &engine,
            &Url::parse("memory:///table/").unwrap(),
            0,
            &config(),
        )
        .unwrap();
        let mut reads = executor
            .reads
            .lock()
            .unwrap()
            .iter()
            .map(Url::as_str)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        drop(engine);
        drop(executor);
        // THEN: artifact failures keep independent causes and owned evidence across listing orders.
        reads.sort_unstable();
        assert_eq!(
            reads,
            [
                "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
                "memory:///table/_delta_log/00000000000000000000.crc",
                "memory:///table/_delta_log/00000000000000000000.json",
            ]
        );
        let mut artifact_causes = Vec::new();
        for (source, rule) in [
            (
                "memory:///table/_delta_log/00000000000000000000.checkpoint.parquet",
                "checkpoint.container",
            ),
            (
                "memory:///table/_delta_log/00000000000000000000.crc",
                "crc.fields",
            ),
        ] {
            let findings: Vec<_> = report
                .findings()
                .iter()
                .filter(|finding| {
                    finding.primary.as_ref().is_some_and(|origin| {
                        origin.source.source == source && origin.source.version == 0
                    })
                })
                .collect();
            assert!(findings.iter().any(|finding| {
                finding.rule == rule && finding.kind == lint::DiagnosticKind::Violation
            }));
            let causes: BTreeSet<_> = findings
                .iter()
                .flat_map(|finding| &finding.causes)
                .collect();
            assert!(!causes.is_empty());
            for id in &causes {
                let cause = report
                    .causes()
                    .iter()
                    .find(|cause| &cause.id == *id)
                    .unwrap();
                assert!(!cause.id.contains("memory:"));
                assert!(cause.origins.iter().any(|origin| {
                    origin.source.source == source && origin.source.version == 0
                }));
            }
            artifact_causes.push(causes);
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|original| { original.id.source == source && original.bytes == VALID })
            );
        }
        assert!(artifact_causes[0].is_disjoint(&artifact_causes[1]));
        for source in report.sources() {
            assert_eq!(source.id.version, 0);
            if source.id.source == "memory:///table/_delta_log/00000000000000000000.json" {
                let start = source.id.byte_offset;
                assert_eq!(source.bytes, VALID[start..start + source.bytes.len()]);
            } else {
                assert!(reads.contains(&source.id.source));
                assert_eq!(source.id.byte_offset, 0);
                assert_eq!(source.bytes, VALID);
            }
        }
        reports.push(report.to_json().unwrap());
    }
    assert_eq!(reports[0], reports[1]);
}

#[test]
fn partial_metadata_is_not_hidden_by_removed_lint_overrides() {
    let table = tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        PARTIAL_METADATA,
    )
    .unwrap();
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    assert!(!report.is_success());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "metadata.fields")
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes.starts_with(b"{\"metaData\""))
    );
}
