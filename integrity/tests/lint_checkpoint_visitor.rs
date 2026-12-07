pub mod common;

use std::collections::BTreeMap;
use std::fs;
use std::sync::{Arc, Mutex};

use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use std::io::Cursor;
use std::process::Command;
use url::Url;

use delta_kernel::arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field};
use delta_kernel::arrow::json::{ReaderBuilder, reader::infer_json_schema};
use parquet::arrow::ArrowWriter;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use tempfile::tempdir;

const ROOT: &str = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";

#[rstest]
#[case::valid(r#"{"checkpointMetadata":{"version":0}}"#, false)]
#[case::mismatch(r#"{"checkpointMetadata":{"version":1}}"#, true)]
#[case::bad_tags(r#"{"checkpointMetadata":{"version":1,"tags":[]}}"#, true)]
#[case::bad_tags_matching(r#"{"checkpointMetadata":{"version":0,"tags":[]}}"#, false)]
#[case::null_version(r#"{"checkpointMetadata":{"version":null,"tags":[]}}"#, true)]
#[case::missing_version(r#"{"checkpointMetadata":{"tags":[]}}"#, true)]
#[case::string_version(r#"{"checkpointMetadata":{"version":"1","tags":[]}}"#, true)]
#[case::fractional_version(r#"{"checkpointMetadata":{"version":1.5,"tags":[]}}"#, true)]
#[case::duplicate_version(r#"{"checkpointMetadata":{"version":0,"version":1,"tags":[]}}"#, false)]
#[case::duplicate_header(
    r#"{"checkpointMetadata":{"version":0},"checkpointMetadata":{"version":1}}"#,
    false
)]
fn checkpoint_header_version_is_independent_of_other_fields(
    #[case] header: &str,
    #[case] invalid: bool,
) {
    // GIVEN: an original checkpoint whose own version needs neither configuration nor replay.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let original = format!("{header}\n");
    fs::write(log.join(ROOT), &original).unwrap();

    // WHEN: the production artifact acquisition and checkpoint checks inspect the whole instance.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();

    // THEN: unrelated malformed tags do not erase a qualified filename/version contradiction.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(
        violations.len(),
        usize::from(invalid),
        "{}",
        report.to_text()
    );
    for finding in violations {
        let primary = finding.primary.as_ref().unwrap();
        assert!(primary.source.source.ends_with(ROOT));
        let owned = report
            .sources()
            .iter()
            .find(|s| s.id == primary.source)
            .unwrap();
        assert!(
            original
                .as_bytes()
                .windows(owned.bytes.len())
                .any(|b| b == owned.bytes)
        );
    }
}

#[test]
fn every_independent_header_keeps_its_original_row() {
    // GIVEN: two distinct original rows contradict the same filename independently.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let original = concat!(
        "{\"checkpointMetadata\":{\"version\":1}}\n",
        "{\"checkpointMetadata\":{\"version\":2,\"tags\":[]}}\n",
    );
    fs::write(log.join(ROOT), original).unwrap();
    // WHEN: both independent headers are inspected, despite the separate cardinality violation.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    drop(table);
    // THEN: both version contradictions retain distinct rows and owned original source bytes.
    let primary: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
        .map(|f| f.primary.as_ref().unwrap())
        .collect();
    assert_eq!(primary.len(), 2, "{}", report.to_text());
    assert_eq!(
        primary
            .iter()
            .map(|p| p.source.first_line)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(
        primary
            .iter()
            .all(|p| report.sources().iter().any(|s| s.id == p.source))
    );
}

#[rstest]
fn checkpoint_version_does_not_require_original_history_or_configuration(
    #[values(false, true)] missing_history: bool,
    #[values(false, true)] content: bool,
) {
    // GIVEN: the actual root is version zero, independently of unavailable governing evidence.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let selected = u64::from(missing_history);
    fs::write(
        log.join(format!("{selected:020}.json")),
        b"{\"metaData\":{\"id\":null}}\n",
    )
    .unwrap();
    fs::write(
        log.join(ROOT),
        b"{\"checkpointMetadata\":{\"version\":1}}\n",
    )
    .unwrap();
    let config = Config {
        content,
        ..Config::default()
    };
    // WHEN: artifact joins observe missing history or unconstructible configuration.
    let report = lint::inspect_local(table.path().to_str().unwrap(), selected, &config).unwrap();
    // THEN: the header's own contradiction is still established at its actual artifact version.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.target, selected);
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 0);
}

#[rstest]
fn parquet_header_version_uses_native_declared_type(#[values(false, true)] wrong_type: bool) {
    // GIVEN: an original binary header with a real declared Int64 or incompatible Int32 field.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let (kind, values): (_, ArrayRef) = if wrong_type {
        (DataType::Int32, Arc::new(Int32Array::from(vec![1])))
    } else {
        (DataType::Int64, Arc::new(Int64Array::from(vec![1])))
    };
    let header = StructArray::from(vec![(Arc::new(Field::new("version", kind, false)), values)]);
    let batch =
        RecordBatch::try_from_iter(vec![("checkpointMetadata", Arc::new(header) as ArrayRef)])
            .unwrap();
    let file = fs::File::create(log.join(ROOT.replace(".json", ".parquet"))).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    // WHEN: the actual checkpoint decoder inspects native declarations before typed projection.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: a native canonical version contradicts the filename; bad declarations stay data issues.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(
        findings.len(),
        usize::from(!wrong_type),
        "{}",
        report.to_text()
    );
    if wrong_type {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.schema" && f.kind == DiagnosticKind::Violation)
        );
    }
    for f in findings {
        let p = f.primary.as_ref().unwrap();
        assert_eq!(p.source.first_line, 0);
        assert!(p.span.is_none());
        assert!(report.sources().iter().any(|s| s.id == p.source));
    }
}

#[test]
fn original_raw_or_native_commit_does_not_become_a_checkpoint_root() {
    // GIVEN: commit input contains a checkpoint-shaped action but has no observed checkpoint file.
    let input = b"{\"checkpointMetadata\":{\"version\":9}}\n";
    let (schema, _) = infer_json_schema(Cursor::new(input), None).unwrap();
    let batches: Vec<_> = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // WHEN: public raw and native original-commit seams inspect the same action.
    let raw =
        lint::inspect_commits(&[lint::RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    let native = lint::inspect_arrow(&batches, 0, &Config::default());
    // THEN: neither manufactures a filename/version association or initializes checkpoint history.
    for report in [raw, native] {
        assert!(
            !report
                .findings()
                .iter()
                .any(|f| { f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation }),
            "{}",
            report.to_text()
        );
    }
}

#[test]
fn checkpoint_version_cli_keeps_malformed_sibling_and_original_evidence() {
    // GIVEN: the public CLI will read the actual malformed header bytes from a local table.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join(ROOT),
        b"{\"checkpointMetadata\":{\"version\":1,\"tags\":[]}}\n",
    )
    .unwrap();
    // WHEN: the real executable renders an owned JSON report.
    let result = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args(["--version", "0", "--format", "json"])
        .output()
        .unwrap();
    // THEN: a data/header violation is retained without becoming an operational/definition failure.
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stderr.is_empty());
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| { f["rule"] == "checkpoint.version" && f["kind"] == "violation" }),
        "{}",
        String::from_utf8_lossy(&result.stdout)
    );
}

struct ArtifactExecutor {
    reads: Mutex<Vec<String>>,
    late: bool,
    reverse: bool,
}
impl PlanExecutor for ArtifactExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, .. }) => {
                let mut files: Vec<_> = ["00000000000000000000.json", ROOT]
                    .into_iter()
                    .map(|name| Ok(FileMeta::new(url.join(name).unwrap(), 0, 0)))
                    .collect();
                if self.reverse {
                    files.reverse();
                }
                Ok(PlanResult::FileMeta(Box::new(files.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                assert_eq!(files.len(), 1);
                let (url, _) = &files[0];
                self.reads.lock().unwrap().push(url.to_string());
                let header = url.path().ends_with(ROOT);
                let data = if header {
                    b"{\"checkpointMetadata\":{\"version\":1,\"tags\":[]}}\n".as_slice()
                } else {
                    common::VALID_COMMIT
                };
                let mut results = vec![Ok(data.to_vec().into())];
                if header && self.late {
                    results.push(Err(KernelError::generic("late header read")));
                }
                Ok(PlanResult::Bytes(Box::new(results.into_iter())))
            }
            other => panic!("unexpected operation {other:?}"),
        }
    }
}

#[rstest]
fn checkpoint_preparation_shares_reads_and_preserves_partial_reports(
    #[values(false, true)] late: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: a declarative source returns the same checkpoint in either acquisition order.
    let executor = Arc::new(ArtifactExecutor {
        reads: Mutex::default(),
        late,
        reverse,
    });
    let engine = PlanBasedEngine::new(None, executor.clone());
    // WHEN: the whole artifact is prepared once, including a possible trailing I/O failure.
    let result = lint::inspect_table(
        &engine,
        &Url::parse("memory:///table/").unwrap(),
        0,
        &Config::default(),
    );
    assert_eq!(result.is_err(), late);
    let report = result.unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: one read per original object supplies independent source and version checks.
    let reads = executor.reads.lock().unwrap();
    let counts = reads.iter().fold(BTreeMap::new(), |mut counts, url| {
        *counts.entry(url).or_insert(0) += 1;
        counts
    });
    assert_eq!(counts.len(), 2);
    assert!(counts.values().all(|n| *n == 1));
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.schema")
    );
    if late {
        assert_eq!(report.exit_code(), 2);
    }
}

#[test]
fn sidecar_header_does_not_become_a_root_header() {
    // GIVEN: a valid root version references a sidecar containing a forbidden header action.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir_all(log.join("_sidecars")).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let header = StructArray::from(vec![(
        Arc::new(Field::new("version", DataType::Int64, false)),
        Arc::new(Int64Array::from(vec![9])) as ArrayRef,
    )]);
    let batch =
        RecordBatch::try_from_iter(vec![("checkpointMetadata", Arc::new(header) as ArrayRef)])
            .unwrap();
    let sidecar = log.join("_sidecars/part.parquet");
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&sidecar).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let root = format!(
        concat!(
            "{{\"checkpointMetadata\":{{\"version\":0}}}}\n",
            "{{\"sidecar\":{{\"path\":\"part.parquet\",",
            "\"sizeInBytes\":{},\"modificationTime\":0}}}}\n",
        ),
        fs::metadata(&sidecar).unwrap().len(),
    );
    fs::write(log.join(ROOT), root).unwrap();
    // WHEN: the complete checkpoint instance is observed without turning sidecars into roots.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the forbidden sidecar record is diagnosed, with no fabricated root version mismatch.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.sidecar" && f.kind == DiagnosticKind::Violation)
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
    );
}

#[rstest]
#[case::mismatch_then_match([1, 0])]
#[case::match_then_mismatch([0, 1])]
#[case::both_match([0, 0])]
#[case::both_mismatch([1, 2])]
fn duplicate_native_roots_never_select_a_cached_version(
    #[case] versions: [i64; 2],
    #[values(false, true)] independent: bool,
) {
    // GIVEN: two physical same-named columns share the producer's original occurrence subject.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let headers: Vec<_> = versions
        .into_iter()
        .map(|version| {
            let header = StructArray::from(vec![(
                Arc::new(Field::new("version", DataType::Int64, false)),
                Arc::new(Int64Array::from(vec![version])) as ArrayRef,
            )]);
            ("checkpointMetadata", Arc::new(header) as ArrayRef)
        })
        .collect();
    let batch = RecordBatch::try_from_iter(headers).unwrap();
    let name = ROOT.replace(".json", ".parquet");
    let file = log.join(&name);
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&file).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let bytes = fs::read(&file).unwrap();
    if independent {
        fs::write(
            log.join(ROOT),
            b"{\"checkpointMetadata\":{\"version\":9}}\n",
        )
        .unwrap();
    }
    // WHEN: both physical column orders are decoded, with an independent instance as a control.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    drop(table);
    // THEN: collision cannot choose either value, and other original instances remain usable.
    let mismatches: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.version" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(
        mismatches.len(),
        usize::from(independent),
        "{}",
        report.to_text()
    );
    for finding in mismatches {
        assert!(
            finding
                .primary
                .as_ref()
                .unwrap()
                .source
                .source
                .ends_with(ROOT)
        );
    }
    assert!(
        report.findings().iter().any(|f| {
            f.rule == "checkpoint.version"
                && f.kind == DiagnosticKind::Blocked
                && f.primary.as_ref().is_some_and(|p| {
                    p.source.source.ends_with(&name)
                        && p.path.last() == Some(&lint::PathSegment::Key("version".into()))
                })
        }),
        "{}",
        report.to_text()
    );
    let ambiguous = report
        .findings()
        .iter()
        .find(|f| {
            f.rule == "checkpoint.version"
                && f.kind == DiagnosticKind::Blocked
                && f.observed == "checkpoint version occurrence identity is ambiguous"
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with(&name))
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert!(!ambiguous.primary.as_ref().unwrap().unique);
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with(&name) && s.bytes == bytes)
    );
    assert!(report.findings().iter().any(|f| {
        f.rule == "checkpoint.cardinality"
            && f.kind == DiagnosticKind::Violation
            && f.primary
                .as_ref()
                .is_some_and(|p| p.source.source.ends_with(&name))
    }));
}
