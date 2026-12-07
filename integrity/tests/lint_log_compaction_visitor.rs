pub mod common;

use std::collections::BTreeMap;
use std::fs;
use std::process::Command;
use std::sync::{Arc, Mutex};

use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use url::Url;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use tempfile::tempdir;

const RANGE: &str = "00000000000000000001.00000000000000000002.compacted.json";

fn add(size: i64) -> String {
    format!(
        concat!(
            r#"{{"add":{{"path":"a.parquet","partitionValues":{{}},"size":{size},"#,
            r#""modificationTime":0,"dataChange":true}}}}"#
        ),
        size = size
    )
}

#[rstest]
#[case::valid(7, false)]
#[case::corrupt(8, true)]
fn compaction_compares_independent_inclusive_range_effects(
    #[case] compacted_size: i64,
    #[case] invalid: bool,
) {
    // GIVEN: original range [1,2] contains an add; the compacted claim may change its size.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        format!("{}\n", add(7)),
    )
    .unwrap();
    fs::write(
        log.join("00000000000000000002.json"),
        "{\"commitInfo\":{}}\n",
    )
    .unwrap();
    let compacted = format!("{}\n", add(compacted_size));
    fs::write(log.join(RANGE), &compacted).unwrap();
    // WHEN: production acquisition dispatches the actual compacted-range typed root.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    drop(table);
    // THEN: the independent original add, not the compaction itself, determines the comparison.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(!findings.is_empty(), invalid, "{}", report.to_text());
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "compaction.effects"),
        "{}",
        report.to_text()
    );
    for finding in findings {
        let primary = finding.primary.as_ref().unwrap();
        assert!(primary.source.source.ends_with(RANGE));
        assert!(report.sources().iter().any(|s| s.id == primary.source));
    }
}

fn inspect_range(
    originals: &[Option<&str>],
    compacted: &str,
    start: u64,
    end: u64,
) -> lint::Report {
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    for (index, original) in originals.iter().enumerate() {
        if let Some(original) = original {
            fs::write(
                log.join(format!("{:020}.json", index + 1)),
                format!("{original}\n"),
            )
            .unwrap();
        }
    }
    fs::write(
        log.join(format!("{start:020}.{end:020}.compacted.json")),
        compacted,
    )
    .unwrap();
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        originals.len() as u64,
        &Config::default(),
    )
    .unwrap();
    for source in report.sources() {
        let path = Url::parse(&source.id.source)
            .unwrap()
            .to_file_path()
            .unwrap();
        let original = fs::read(path).unwrap();
        let start = source.id.byte_offset;
        assert_eq!(
            &original[start..start + source.bytes.len()],
            source.bytes.as_slice()
        );
    }
    for finding in report
        .findings()
        .iter()
        .filter(|finding| finding.rule.starts_with("compaction."))
    {
        if let Some(origin) = &finding.primary {
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|source| source.id == origin.source)
            );
        }
    }
    report
}
fn violation(report: &lint::Report) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Violation)
}
fn gap(report: &lint::Report) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Blocked)
}
const INFO: &str = r#"{"commitInfo":{}}"#;
const REMOVE: &str = r#"{"remove":{"path":"a.parquet","deletionTimestamp":100,"dataChange":true}}"#;

#[rstest]
#[case::remove(
    REMOVE,
    r#"{"remove":{"path":"a.parquet","deletionTimestamp":101,"dataChange":false}}"#
)]
#[case::protocol(
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
    r#"{"protocol":{"minReaderVersion":2,"minWriterVersion":2}}"#
)]
#[case::domain(
    r#"{"domainMetadata":{"domain":"app","configuration":"old","removed":false}}"#,
    r#"{"domainMetadata":{"domain":"app","configuration":"new","removed":false}}"#
)]
#[case::transaction(
    r#"{"txn":{"appId":"app","version":4}}"#,
    r#"{"txn":{"appId":"app","version":5}}"#
)]
fn every_range_family_preserves_the_qualified_winner(
    #[case] original: &str,
    #[case] corrupt: &str,
) {
    // GIVEN: one in-range winner, independent from both its preceding state and claimed
    // replacement.
    // WHEN: the range is replaced by either its real payload or a corrupted payload.
    let valid = inspect_range(&[Some(original), Some(INFO)], original, 1, 2);
    let invalid = inspect_range(&[Some(original), Some(INFO)], corrupt, 1, 2);
    // THEN: every supported key family checks the original payload and retains the corruption.
    assert!(!violation(&valid), "{}", valid.to_text());
    assert!(!gap(&valid), "{}", valid.to_text());
    assert!(violation(&invalid), "{}", invalid.to_text());
}

#[rstest]
#[case::canceled_within_range(false)]
#[case::cross_boundary(true)]
fn surviving_removal_is_required_even_with_no_live_files(#[case] cross_boundary: bool) {
    // GIVEN: ending live files are empty in either range, but removal effects must survive.
    let original_add = add(7);
    let history = [Some(original_add.as_str()), Some(REMOVE), Some(INFO)];
    let start = if cross_boundary { 2 } else { 1 };
    // WHEN: the replacement omits the surviving remove or correctly preserves it.
    let missing = inspect_range(&history, "", start, 3);
    let valid = inspect_range(&history, REMOVE, start, 3);
    // THEN: equality of ending live files cannot certify the corrupted replacement.
    assert!(violation(&missing), "{}", missing.to_text());
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
}

#[rstest]
#[case::add_last(false)]
#[case::remove_last(true)]
fn matching_same_commit_pair_uses_the_pinned_producer_source_order(#[case] remove_last: bool) {
    // GIVEN: the pinned producer appends the original sequence without sorting matching pairs.
    let original_add = add(7);
    let pair = if remove_last {
        format!("{original_add}\n{REMOVE}")
    } else {
        format!("{REMOVE}\n{original_add}")
    };
    let (winner, loser) = if remove_last {
        (REMOVE, original_add.as_str())
    } else {
        (original_add.as_str(), REMOVE)
    };
    // WHEN: a replacement selects either the last original event or its canceled counterpart.
    let valid = inspect_range(&[Some(&pair), Some(INFO)], winner, 1, 2);
    let invalid = inspect_range(&[Some(&pair), Some(INFO)], loser, 1, 2);
    // THEN: paired effects preserve ordering even though JSON rows are not synthetic commits.
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&invalid), "{}", invalid.to_text());
}

#[test]
fn latest_transaction_is_commit_order_not_maximum_application_version() {
    let earlier = r#"{"txn":{"appId":"app","version":99}}"#;
    let later = r#"{"txn":{"appId":"app","version":1}}"#;
    let valid = inspect_range(&[Some(earlier), Some(later)], later, 1, 2);
    let stale = inspect_range(&[Some(earlier), Some(later)], earlier, 1, 2);
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&stale), "{}", stale.to_text());
}

#[test]
fn domain_tombstone_must_suppress_a_value_outside_the_range() {
    let live = r#"{"domainMetadata":{"domain":"app","configuration":"old","removed":false}}"#;
    let removed = r#"{"domainMetadata":{"domain":"app","configuration":"old","removed":true}}"#;
    let valid = inspect_range(&[Some(live), Some(removed), Some(INFO)], removed, 2, 3);
    let omitted = inspect_range(&[Some(live), Some(removed), Some(INFO)], "", 2, 3);
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&omitted), "{}", omitted.to_text());
}

#[rstest]
#[case::before_winner(true)]
#[case::after_winner(false)]
fn history_gaps_keep_independent_positive_evidence_local(#[case] before_winner: bool) {
    // GIVEN: a missing original inside the range occurs either before or after the usable add.
    let original_add = add(7);
    let corrupt = add(8);
    let history = if before_winner {
        [None, Some(original_add.as_str()), Some(INFO)]
    } else {
        [Some(original_add.as_str()), None, Some(INFO)]
    };
    // WHEN: the replacement corrupts the otherwise usable add.
    let report = inspect_range(&history, &corrupt, 1, 3);
    // THEN: a later unknown event blocks that key; earlier gaps do not erase newer contradictions.
    assert_eq!(violation(&report), before_winner, "{}", report.to_text());
    assert!(gap(&report), "{}", report.to_text());
}

#[test]
fn range_before_events_are_not_expected_replacement_payload() {
    let original_add = add(7);
    let valid = inspect_range(&[Some(&original_add), Some(INFO), Some(INFO)], "", 2, 3);
    let snapshot = inspect_range(
        &[Some(&original_add), Some(INFO), Some(INFO)],
        &original_add,
        2,
        3,
    );
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&snapshot), "{}", snapshot.to_text());
}

#[rstest]
#[case::size(r#""size":7"#, "")]
#[case::extended(r#""extendedFileMetadata":true"#, r#""extendedFileMetadata":false"#)]
#[case::tags(r#""tags":{"keep":null}"#, r#""tags":{}"#)]
#[case::stats(r#""stats":"{\"numRecords\":3}""#, r#""stats":"{\"numRecords\":4}""#)]
fn compaction_preserves_remove_extras_instead_of_checkpoint_projection(
    #[case] original_field: &str,
    #[case] compacted_field: &str,
) {
    // GIVEN: the original remove contains metadata that compaction preserves but checkpoints may
    // omit.
    let base = r#""path":"a.parquet","deletionTimestamp":100,"dataChange":false"#;
    let original = format!(r#"{{"remove":{{{base},{original_field}}}}}"#);
    let corrupt = if compacted_field.is_empty() {
        format!(r#"{{"remove":{{{base}}}}}"#)
    } else {
        format!(r#"{{"remove":{{{base},{compacted_field}}}}}"#)
    };
    // WHEN: compaction retains the metadata or silently drops/changes it.
    let valid = inspect_range(&[Some(&original), Some(INFO)], &original, 1, 2);
    let invalid = inspect_range(&[Some(&original), Some(INFO)], &corrupt, 1, 2);
    // THEN: checkpoint-only projection allowances never conceal compaction corruption.
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&invalid), "{}", invalid.to_text());
    assert!(
        invalid
            .findings()
            .iter()
            .filter(|f| f.rule == "compaction.fields")
            .all(|f| f.kind != DiagnosticKind::Violation),
        "{}",
        invalid.to_text()
    );
}

#[test]
fn independent_compaction_self_checks_survive_missing_originals() {
    // GIVEN: original history is missing, but a size cannot be negative under any reconstruction.
    let report = inspect_range(&[None, Some(INFO)], &add(-1), 1, 2);
    // WHEN/THEN: the artifact itself supplies a contradiction while range comparison remains
    // blocked.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(gap(&report), "{}", report.to_text());
}

fn metadata(id: &str) -> String {
    format!(
        concat!(
            r#"{{"metaData":{{"id":"{id}","format":{{"provider":"parquet","options":{{}}}},"#,
            r#""schemaString":"{{\"type\":\"struct\",\"fields\":[]}}","#,
            r#""partitionColumns":[],"configuration":{{}}}}}}"#,
        ),
        id = id
    )
}

#[test]
fn metadata_winner_is_inclusive_and_independent_of_the_preceding_snapshot() {
    let first = metadata("first");
    let last = metadata("last");
    let valid = inspect_range(&[Some(&first), Some(&last)], &last, 1, 2);
    let stale = inspect_range(&[Some(&first), Some(&last)], &first, 1, 2);
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&stale), "{}", stale.to_text());
}

#[rstest]
fn checkpoint_or_crc_observation_does_not_supply_missing_original_events(
    #[values(false, true)] crc: bool,
) {
    // GIVEN: original version one is absent; an artifact at one claims an otherwise unseen file.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("00000000000000000002.json"), INFO).unwrap();
    let original_add = add(7);
    if crc {
        let payload = original_add
            .strip_prefix(r#"{"add":"#)
            .unwrap()
            .strip_suffix('}')
            .unwrap();
        fs::write(
            log.join("00000000000000000001.crc"),
            format!(r#"{{"allFiles":[{payload}]}}"#),
        )
        .unwrap();
    } else {
        fs::write(
            log.join("00000000000000000001.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
            format!("{{\"checkpointMetadata\":{{\"version\":1}}}}\n{original_add}\n"),
        )
        .unwrap();
    }
    fs::write(log.join(RANGE), add(8)).unwrap();
    // WHEN: the compaction is observed after the checkpoint/CRC in the same ordered driver.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    // THEN: an artifact's claims are never independent evidence for a missing original event.
    assert!(gap(&report) && !violation(&report), "{}", report.to_text());
}

#[rstest]
fn overlapping_compactions_are_independent_valid_range_observations(
    #[values(false, true)] corrupt: bool,
) {
    // GIVEN: [1,2] and [2,3] overlap but preserve different exact range effects.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("00000000000000000001.json"), add(7)).unwrap();
    fs::write(log.join("00000000000000000002.json"), REMOVE).unwrap();
    let next = add(9).replace("a.parquet", "b.parquet");
    fs::write(log.join("00000000000000000003.json"), &next).unwrap();
    fs::write(log.join(RANGE), if corrupt { INFO } else { REMOVE }).unwrap();
    fs::write(
        log.join("00000000000000000002.00000000000000000003.compacted.json"),
        format!("{REMOVE}\n{next}\n"),
    )
    .unwrap();
    // WHEN: both ranges are audited without consuming original commits twice.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 3, &Config::default()).unwrap();
    // THEN: overlap itself is legal; corruption in the first range stays attached to that artifact.
    assert_eq!(violation(&report), corrupt, "{}", report.to_text());
    if corrupt {
        assert!(
            report
                .findings()
                .iter()
                .filter(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Violation)
                .all(|f| f.primary.as_ref().unwrap().source.source.ends_with(RANGE))
        );
    } else {
        assert!(!gap(&report), "{}", report.to_text());
    }
}

#[rstest]
#[case::valid(1, 2)]
#[case::same(1, 1)]
#[case::reversed(2, 1)]
fn compaction_range_bounds_are_original_observations(#[case] start: u64, #[case] end: u64) {
    let report = inspect_range(&[Some(INFO), Some(INFO)], "", start, end);
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        start >= end,
        "{}",
        report.to_text()
    );
}

#[derive(Clone, Copy)]
enum ReadMode {
    Normal,
    Late,
    Denied,
    Empty,
    Multiple,
}
struct CompactionExecutor {
    reads: Mutex<Vec<String>>,
    mode: ReadMode,
    reverse: bool,
}
impl PlanExecutor for CompactionExecutor {
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, .. }) => {
                let mut files = [
                    "00000000000000000000.json",
                    "00000000000000000001.json",
                    "00000000000000000002.json",
                    RANGE,
                ]
                .into_iter()
                .map(|name| Ok(FileMeta::new(url.join(name).unwrap(), 0, 0)))
                .collect::<Vec<_>>();
                if self.reverse {
                    files.reverse();
                }
                Ok(PlanResult::FileMeta(Box::new(files.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                assert_eq!(files.len(), 1);
                let (url, _) = &files[0];
                self.reads.lock().unwrap().push(url.to_string());
                let compaction = url.path().ends_with(RANGE);
                if compaction && matches!(self.mode, ReadMode::Denied) {
                    return Err(KernelError::generic("permission denied"));
                }
                if compaction && matches!(self.mode, ReadMode::Empty) {
                    return Ok(PlanResult::Bytes(Box::new(std::iter::empty())));
                }
                let bytes = if url.path().ends_with("00000000000000000000.json") {
                    common::VALID_COMMIT.to_vec()
                } else if url.path().ends_with("00000000000000000001.json") {
                    add(7).into_bytes()
                } else if compaction {
                    add(8).into_bytes()
                } else {
                    INFO.as_bytes().to_vec()
                };
                let mut result = vec![Ok(bytes.into())];
                if compaction && matches!(self.mode, ReadMode::Late) {
                    result.push(Err(KernelError::generic("late compaction read")));
                }
                if compaction && matches!(self.mode, ReadMode::Multiple) {
                    result.push(Ok(add(9).into_bytes().into()));
                }
                Ok(PlanResult::Bytes(Box::new(result.into_iter())))
            }
            other => panic!("unexpected operation {other:?}"),
        }
    }
}

#[rstest]
#[case::normal(ReadMode::Normal, false)]
#[case::late(ReadMode::Late, true)]
#[case::denied(ReadMode::Denied, true)]
#[case::empty(ReadMode::Empty, true)]
#[case::multiple(ReadMode::Multiple, true)]
fn compaction_uses_one_declarative_read_and_keeps_partial_findings(
    #[case] mode: ReadMode,
    #[case] failed: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: one original range and one actual compaction, with possible read/result-stream
    // failure.
    let executor = Arc::new(CompactionExecutor {
        reads: Mutex::default(),
        mode,
        reverse,
    });
    let engine = PlanBasedEngine::new(None, executor.clone());
    // WHEN: the public production boundary acquires and audits the evidence once.
    let result = lint::inspect_table(
        &engine,
        &Url::parse("memory:///table/").unwrap(),
        2,
        &Config::default(),
    );
    assert_eq!(result.is_err(), failed);
    let report = result.unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: no I/O retry or synthetic event occurs; acquired corrupt bytes remain inspectable.
    let counts = executor
        .reads
        .lock()
        .unwrap()
        .iter()
        .fold(BTreeMap::new(), |mut counts, url| {
            *counts.entry(url.clone()).or_insert(0) += 1;
            counts
        });
    assert_eq!(counts.len(), 4);
    assert!(counts.values().all(|n| *n == 1));
    assert_eq!(report.exit_code(), if failed { 2 } else { 1 });
    assert_eq!(
        violation(&report),
        !matches!(mode, ReadMode::Denied | ReadMode::Empty),
        "{}",
        report.to_text()
    );
    for finding in report
        .findings()
        .iter()
        .filter(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Violation)
    {
        let primary = finding.primary.as_ref().unwrap();
        assert!(report.sources().iter().any(|s| s.id == primary.source));
    }
}

#[rstest]
fn compaction_cli_preserves_the_actual_range_source(#[values(false, true)] corrupt: bool) {
    // GIVEN: a real CLI input retains the exact original replacement bytes.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("00000000000000000001.json"), add(7)).unwrap();
    fs::write(log.join("00000000000000000002.json"), INFO).unwrap();
    fs::write(log.join(RANGE), add(if corrupt { 8 } else { 7 })).unwrap();
    // WHEN: the CLI observes the range through ordinary production acquisition.
    let result = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args([
            "--version",
            "2",
            "--format",
            "json",
            "--no-warnings-as-errors",
        ])
        .output()
        .unwrap();
    assert!(result.stderr.is_empty());
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    // THEN: one finished-root contradiction keeps its actual range/path and process exit.
    assert_eq!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "compaction.effects" && f["kind"] == "violation"),
        corrupt
    );
    assert_eq!(result.status.code(), Some(i32::from(corrupt)));
}

#[test]
fn repeated_feature_names_are_source_defects_without_original_history() {
    let repeated = concat!(
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFea"#,
        r#"tures":["deletionVectors","deletionVectors"],"writerFeatures":["d"#,
        r#"eletionVectors"]}}"#
    );
    let report = inspect_range(&[None, Some(INFO)], repeated, 1, 2);
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(gap(&report), "{}", report.to_text());
}

#[rstest]
#[case::duplicate_add(true)]
#[case::duplicate_txn(false)]
fn original_duplicate_keys_never_select_a_last_payload(#[case] files: bool) {
    // GIVEN: the same commit contains two distinct candidates for one reconciliation key.
    let (first, second) = if files {
        (add(7), add(8))
    } else {
        (
            r#"{"txn":{"appId":"app","version":7}}"#.into(),
            r#"{"txn":{"appId":"app","version":8}}"#.into(),
        )
    };
    let originals = format!("{first}\n{second}\n");
    // WHEN: either candidate is claimed by the artifact.
    for candidate in [&first, &second] {
        let report = inspect_range(&[Some(&originals), Some(INFO)], candidate, 1, 2);
        // THEN: source ambiguity keeps all witnesses and never manufactures a selected winner.
        assert!(!violation(&report) && gap(&report), "{}", report.to_text());
        let causes: Vec<_> = report
            .causes()
            .iter()
            .filter(|cause| cause.message.contains("original range winner"))
            .collect();
        assert!(
            causes.iter().any(|cause| cause.origins.len() >= 2),
            "{}",
            report.to_text()
        );
    }
}

#[test]
fn unknown_file_key_does_not_erase_an_independent_domain_contradiction() {
    // GIVEN: an unknown file key follows a known file and domain event.
    let domain = r#"{"domainMetadata":{"domain":"app","configuration":"old","removed":false}}"#;
    let original = format!("{}\n{domain}", add(7));
    let unknown = r#"{"remove":{"path":null,"dataChange":true}}"#;
    let compacted = format!("{}\n{}", add(8), domain.replace("old", "new"));
    // WHEN: both file and domain payloads are changed in the claimed range.
    let report = inspect_range(&[Some(&original), Some(unknown)], &compacted, 1, 2);
    // THEN: the domain contradiction keeps its own location beside the file-key gap.
    assert!(violation(&report) && gap(&report), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == "compaction.effects" && f.kind == DiagnosticKind::Violation)
            .all(|f| f
                .primary
                .as_ref()
                .unwrap()
                .path
                .iter()
                .any(|p| p == &lint::PathSegment::Key("domainMetadata".into()))),
        "{}",
        report.to_text()
    );
}

#[test]
fn unsupported_compacted_cdc_does_not_invent_an_eligibility_ban() {
    let cdc =
        r#"{"cdc":{"path":"changes.parquet","partitionValues":{},"size":1,"dataChange":false}}"#;
    let report = inspect_range(&[Some(cdc), Some(INFO)], cdc, 1, 2);
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::add(
    concat!(
        r#"{"add":{"path":"a.parquet","partitionValues":{},"size":null,"modi"#,
        r#"ficationTime":0,"dataChange":true}}"#,
    ),
    concat!(
        r#"{"add":{"path":"a.parquet","partitionValues":{},"size":7,"modific"#,
        r#"ationTime":0,"dataChange":false}}"#,
    ),
)]
#[case::domain(
    r#"{"domainMetadata":{"domain":"app","configuration":"v","removed":null}}"#,
    r#"{"domainMetadata":{"domain":"app","configuration":"v","removed":false}}"#
)]
#[case::protocol(
    r#"{"protocol":{"minReaderVersion":null,"minWriterVersion":2}}"#,
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#
)]
fn unusable_required_original_leaf_is_not_a_corrupt_artifact_oracle(
    #[case] original: &str,
    #[case] actual: &str,
) {
    // GIVEN: an original required value is NULL, so it cannot independently establish the value.
    // WHEN: the artifact provides a well-typed value for the otherwise matching action.
    let report = inspect_range(&[Some(original), Some(INFO)], actual, 1, 2);
    // THEN: only the dependent comparison is unknown; malformed expected data is never an oracle.
    assert!(!violation(&report) && gap(&report), "{}", report.to_text());
}

#[rstest]
#[case::valid("{\"numRecords\":3}", false)]
#[case::malformed("{bad", true)]
fn unmatched_embedded_statistics_keep_independent_source_checks(
    #[case] statistics: &str,
    #[case] invalid: bool,
) {
    // GIVEN: no original file event exists, but the replacement's stats text is independently
    // visible.
    let mut action: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    action["add"]["stats"] = statistics.into();
    // WHEN: the replacement is inspected with missing original range history.
    let report = inspect_range(&[None, Some(INFO)], &action.to_string(), 1, 2);
    // THEN: bad embedded syntax remains a located violation, and cannot supply its own expected
    // state.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(gap(&report), "{}", report.to_text());
}

#[rstest]
fn stats_comparison_reuses_original_emission_binding(#[values(false, true)] corrupt: bool) {
    // GIVEN: original count evidence can bind the replacement independently.
    let mut original: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    original["add"]["stats"] = "{\"numRecords\":3}".into();
    let mut compacted = original.clone();
    compacted["add"]["stats"] = if corrupt {
        "{\"numRecords\":4}"
    } else {
        "{ \"numRecords\" : 3 }"
    }
    .into();
    compacted["add"]["dataChange"] = false.into();
    // WHEN: serialization changes or the count is corrupted after dataChange normalization.
    let report = inspect_range(
        &[Some(&original.to_string()), Some(INFO)],
        &compacted.to_string(),
        1,
        2,
    );
    // THEN: semantic equality is complete and the count contradiction remains observable.
    assert_eq!(violation(&report), corrupt, "{}", report.to_text());
    assert!(!gap(&report), "{}", report.to_text());
}

#[rstest]
fn original_commits_are_not_double_consumed_when_artifacts_are_observed(
    #[values(false, true)] metadata: bool,
    #[values(false, true)] content: bool,
    #[values(false, true)] warnings_as_errors: bool,
) {
    // GIVEN: one original positive size and an independently bad replacement size.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("00000000000000000001.json"), add(7)).unwrap();
    fs::write(log.join("00000000000000000002.json"), INFO).unwrap();
    fs::write(log.join(RANGE), add(-1)).unwrap();
    // WHEN: the normal three public booleans select checking independently.
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        2,
        &Config {
            metadata,
            content,
            warnings_as_errors,
        },
    )
    .unwrap();
    // THEN: only the artifact's own rule sees that bad size; no original commit callback is
    // fabricated.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.action.ranges" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        metadata || content,
        "{}",
        report.to_text()
    );
}

#[test]
fn distinct_deletion_vectors_keep_both_the_remove_and_new_add_effects() {
    // GIVEN: replacement of a logical file using a different DV creates two distinct identities.
    let mut first: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    first["add"]["deletionVector"] = serde_json::json!({
        "storageType":"i", "pathOrInlineDv":"aaaaa", "sizeInBytes":4, "cardinality":1
    });
    let mut second = first.clone();
    second["add"]["deletionVector"]["pathOrInlineDv"] = "bbbbb".into();
    let mut removed: serde_json::Value = serde_json::from_str(REMOVE).unwrap();
    removed["remove"]["deletionVector"] = first["add"]["deletionVector"].clone();
    let originals = format!("{removed}\n{second}");
    // WHEN: the range either retains both effects or incorrectly drops the old logical tombstone.
    let valid = inspect_range(
        &[Some(&first.to_string()), Some(&originals)],
        &format!("{removed}\n{second}"),
        1,
        2,
    );
    let missing = inspect_range(
        &[Some(&first.to_string()), Some(&originals)],
        &second.to_string(),
        1,
        2,
    );
    // THEN: file path alone never collapses these distinct logical references.
    assert!(!violation(&valid) && !gap(&valid), "{}", valid.to_text());
    assert!(violation(&missing), "{}", missing.to_text());
}

#[rstest]
#[case::uri_spelling(false)]
#[case::external_dv_identity(true)]
fn unproved_producer_identity_equivalence_stays_a_named_gap(#[case] external: bool) {
    // GIVEN: Java URI equivalence or the DBR object-identity session flag is not an input fact.
    let mut original: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    if external {
        original["add"]["deletionVector"] = serde_json::json!({
            "storageType":"p", "pathOrInlineDv":"file:///dv.bin", "offset":0,
            "sizeInBytes":4,"cardinality":1
        });
    } else {
        original["add"]["path"] = "a%2Eparquet".into();
    }
    // WHEN: a well-typed replacement presents the same literal claims.
    let report = inspect_range(
        &[Some(&original.to_string()), Some(INFO)],
        &original.to_string(),
        1,
        2,
    );
    // THEN: unproved producer identity remains a gap without inventing a source defect.
    assert!(!violation(&report) && gap(&report), "{}", report.to_text());
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::size_gap_only(0, false)]
#[case::independent_modification_time(1, true)]
fn partial_original_add_keeps_independent_payload_contradictions(
    #[case] modification_time: i64,
    #[case] invalid: bool,
) {
    // GIVEN: size is unusable, while the original modification time remains independently known.
    let mut original: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    original["add"]["size"] = serde_json::Value::Null;
    let mut actual: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    actual["add"]["modificationTime"] = modification_time.into();
    // WHEN: either the usable sibling is preserved or it is corrupted beside the size gap.
    let report = inspect_range(
        &[Some(&original.to_string()), Some(INFO)],
        &actual.to_string(),
        1,
        2,
    );
    // THEN: only the unusable field is blocked; the independent contradiction still runs.
    assert_eq!(violation(&report), invalid, "{}", report.to_text());
    assert!(gap(&report), "{}", report.to_text());
}

#[rstest]
#[case::valid_nested("old", false)]
#[case::corrupt_nested("new", true)]
fn original_required_nested_leaf_does_not_hide_other_map_members(
    #[case] option: &str,
    #[case] invalid: bool,
) {
    // GIVEN: a required format provider is NULL but a neighboring options value is known.
    let mut original: serde_json::Value = serde_json::from_str(&metadata("id")).unwrap();
    original["metaData"]["format"]["provider"] = serde_json::Value::Null;
    original["metaData"]["format"]["options"] = serde_json::json!({"keep":"old"});
    let mut actual = original.clone();
    actual["metaData"]["format"]["provider"] = "parquet".into();
    actual["metaData"]["format"]["options"] = serde_json::json!({"keep":option});
    // WHEN: the independently typed sibling is compared inside the same nested struct.
    let report = inspect_range(
        &[Some(&original.to_string()), Some(INFO)],
        &actual.to_string(),
        1,
        2,
    );
    // THEN: the provider gap is local, including within a composite field.
    assert_eq!(violation(&report), invalid, "{}", report.to_text());
    assert!(gap(&report), "{}", report.to_text());
}

#[rstest]
#[case::negative(-1, true)]
#[case::zero(0, false)]
#[case::positive(3, false)]
fn missing_range_does_not_disable_semantic_record_count_self_checks(
    #[case] records: i64,
    #[case] invalid: bool,
) {
    // GIVEN: the replacement has its own correctly typed count but original commit one is absent.
    let mut actual: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    actual["add"]["stats"] = format!(r#"{{"numRecords":{records}}}"#).into();
    // WHEN: source representation succeeds independently of missing history.
    let report = inspect_range(&[None, Some(INFO)], &actual.to_string(), 1, 2);
    // THEN: the count contradicts its own domain without a fabricated expected value.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "compaction.fields" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(gap(&report), "{}", report.to_text());
}

#[rstest]
#[case::absent_absent(false, false, false)]
#[case::null_absent(true, false, false)]
#[case::absent_null(false, true, false)]
#[case::null_null(true, true, false)]
#[case::known_dropped(false, false, true)]
#[case::known_replaced_null(false, true, true)]
fn compaction_retains_statistics_presence_separately_from_checkpoint_allowances(
    #[case] original_null: bool,
    #[case] actual_null: bool,
    #[case] known: bool,
) {
    // GIVEN: optional absence/NULL differs from a known present statistics declaration.
    let mut original: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    if known {
        original["add"]["stats"] = "{\"numRecords\":3}".into();
    } else if original_null {
        original["add"]["stats"] = serde_json::Value::Null;
    }
    let mut actual: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    if actual_null {
        actual["add"]["stats"] = serde_json::Value::Null;
    }
    // WHEN: the producer's compaction claim omits or nulls the original declaration.
    let report = inspect_range(
        &[Some(&original.to_string()), Some(INFO)],
        &actual.to_string(),
        1,
        2,
    );
    // THEN: serialization of optional absence is legal; losing known statistics is not.
    assert_eq!(violation(&report), known, "{}", report.to_text());
    assert!(!gap(&report), "{}", report.to_text());
}

#[rstest]
fn ambiguous_statistics_presence_never_selects_a_payload(
    #[values(false, true)] original_ambiguous: bool,
    #[values(false, true)] corrupt_sibling: bool,
) {
    // GIVEN: duplicate statistics occurrences prevent a unique declaration on one side.
    let duplicate = concat!(
        r#"{"add":{"path":"a.parquet","partitionValues":{},"size":7,"#,
        r#""modificationTime":0,"dataChange":false,"stats":"{\"numRecords\":3}","#,
        r#""stats":"{\"numRecords\":4}"}}"#,
    );
    let mut clean: serde_json::Value = serde_json::from_str(&add(7)).unwrap();
    clean["add"]["stats"] = "{\"numRecords\":3}".into();
    let original = if original_ambiguous {
        duplicate.to_owned()
    } else {
        clean.to_string()
    };
    let actual = if original_ambiguous {
        clean.to_string()
    } else {
        duplicate.to_owned()
    };
    let actual = if corrupt_sibling {
        actual.replace(r#""modificationTime":0"#, r#""modificationTime":1"#)
    } else {
        actual
    };
    // WHEN: the replacement preserves or corrupts an independent modification-time leaf.
    let report = inspect_range(&[Some(&original), Some(INFO)], &actual, 1, 2);
    // THEN: ambiguous statistics remain a gap while the known sibling comparison continues.
    assert_eq!(violation(&report), corrupt_sibling, "{}", report.to_text());
    assert!(gap(&report), "{}", report.to_text());
}

#[test]
fn schema_aware_range_comparison_preserves_protocol_feature_set_semantics() {
    // GIVEN: protocol feature arrays express the same set in different source orders.
    let original = concat!(
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["deletionVectors","timestampNtz"],"#,
        r#""writerFeatures":["deletionVectors","timestampNtz"]}}"#,
    );
    let actual = original.replace(
        r#"["deletionVectors","timestampNtz"]"#,
        r#"["timestampNtz","deletionVectors"]"#,
    );
    // WHEN: independently known fields are compared through their canonical schemas.
    let report = inspect_range(&[Some(original), Some(INFO)], &actual, 1, 2);
    // THEN: source ordering does not invent a feature-membership difference.
    assert!(!violation(&report) && !gap(&report), "{}", report.to_text());
}
