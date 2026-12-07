pub mod common;

use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::plans::{IoOperation, Operation, PlanResult};
use parquet::arrow::ArrowWriter;

use delta_integrity::lint::{self, Config, DiagnosticKind, Report};
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

const CHECKPOINT: &str =
    "00000000000000000001.checkpoint.12345678-1234-1234-1234-123456789abc.json";

#[rstest]
fn repeated_artifact_feature_names_are_source_violations(
    #[values("checkpoint", "crc")] artifact: &str,
    #[values("readerFeatures", "writerFeatures")] field: &str,
    #[values(false, true)] repeat: bool,
    #[values(false, true)] malformed_sibling: bool,
) {
    // GIVEN: an artifact at a version lacking original history, with optional repeated features.
    let table = table(1, false);
    let mut protocol = protocol();
    if repeat {
        protocol[field] = json!(["v2Checkpoint", "v2Checkpoint"]);
    }
    if malformed_sibling {
        protocol["minReaderVersion"] = json!("bad");
    }
    write_artifact(&table, artifact, &protocol, "");
    // WHEN: public acquisition checks source observations before any historical comparison.
    let report = inspect(&table, 1);
    // THEN: every repeated list is contradicted even if another field rejects typed preparation.
    let rule = if artifact == "checkpoint" {
        "checkpoint.fields"
    } else {
        "crc.fields"
    };
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == rule
                && f.kind == DiagnosticKind::Violation
                && f.expected.contains("unique feature")
        })
        .collect();
    assert_eq!(!violations.is_empty(), repeat, "{}", report.to_text());
    if repeat {
        let finding = violations[0];
        assert!(
            finding
                .primary
                .as_ref()
                .unwrap()
                .path
                .contains(&lint::PathSegment::Key(field.into()))
        );
        assert!(
            !finding.related.is_empty(),
            "first occurrence must remain a witness"
        );
    }
}

#[rstest]
fn checkpoint_removes_forbid_only_observed_nonnull_stats_and_tags(
    #[values("stats", "tags")] field: &str,
    #[values(false, true)] parquet: bool,
    #[values("absent", "null", "nonnull")] value: &str,
) {
    // GIVEN: checkpoint remove payloads may omit forbidden fields or declare them null.
    let table = table(1, true);
    let mut remove = json!({"path":"gone.parquet","dataChange":false});
    if value != "absent" {
        remove[field] = if value == "null" {
            Value::Null
        } else if field == "stats" {
            json!("{}")
        } else {
            json!({"owner":"kept"})
        };
    }
    write_artifact(
        &table,
        "checkpoint",
        &protocol(),
        &format!("{}\n", json!({"remove":remove})),
    );
    if parquet {
        let log = table.path().join("_delta_log");
        let bytes = fs::read(log.join(CHECKPOINT)).unwrap();
        write_parquet(&log.join("00000000000000000001.checkpoint.parquet"), &bytes);
        fs::remove_file(log.join(CHECKPOINT)).unwrap();
    }
    // WHEN: the public inspector validates actual checkpoint payloads.
    let report = inspect(&table, 1);
    // THEN: only present, non-null fields contradict the checkpoint contract.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.primary.as_ref().is_some_and(|p| {
                    p.path.ends_with(&[
                        lint::PathSegment::Key("remove".into()),
                        lint::PathSegment::Key(field.into()),
                    ])
                })
        })
        .collect();
    assert_eq!(
        !findings.is_empty(),
        value == "nonnull",
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.version" && f.expected.contains("stats and tags")),
        "{}",
        report.to_text()
    );
}

#[rstest]
fn repeated_histogram_parents_preserve_malformed_child_occurrences(
    #[values("fileSizeHistogram", "histogramOpt", "deletedRecordCountsHistogramOpt")] field: &str,
    #[values(false, true)] duplicate: bool,
    #[values(false, true)] malformed: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: histogram object alternatives include an independently malformed child.
    let table = table(1, false);
    let good = if field == "deletedRecordCountsHistogramOpt" {
        json!({"deletedRecordCounts":[0,0,0,0,0,0,0,0,0,0]})
    } else {
        json!({"sortedBinBoundaries":[0],"fileCounts":[0],"totalBytes":[0]})
    };
    let mut first = good.clone();
    if malformed {
        first[if field == "deletedRecordCountsHistogramOpt" {
            "deletedRecordCounts"
        } else {
            "fileCounts"
        }] = json!(["bad"]);
    }
    let mut extra = format!(",{field:?}:{first}");
    if duplicate {
        extra = if reverse {
            format!(",{field:?}:{good}{extra}")
        } else {
            format!("{extra},{field:?}:{good}")
        };
    }
    write_artifact(&table, "crc", &protocol(), &extra);
    // WHEN: original CRC source fields are checked without available preceding history.
    let report = inspect(&table, 1);
    // THEN: malformed alternatives remain violations and duplicate-dependent facts stay blocked.
    assert_eq!(
        report.findings().iter().any(|f| f.rule == "crc.fields"
            && f.kind == DiagnosticKind::Violation
            && f.expected.contains("Long")
            && f.primary
                .as_ref()
                .is_some_and(|p| p.path.contains(&lint::PathSegment::Key(field.into())))),
        malformed,
        "{}",
        report.to_text()
    );
    if duplicate {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "crc.fields" && f.kind == DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
fn supplied_histogram_totals_are_checked_without_independent_history(
    #[values("fileSizeHistogram", "histogramOpt", "deletedRecordCountsHistogramOpt")] field: &str,
    #[values(false, true)] mismatch: bool,
    #[values(false, true)] own_version_missing: bool,
    #[values(false, true)] bytes_total: bool,
) {
    // GIVEN: a CRC supplies its own histogram and total, without a complete original history.
    let table = table(1, false);
    let mut histogram = if field == "deletedRecordCountsHistogramOpt" {
        json!({"deletedRecordCounts":[0,0,0,0,0,0,0,0,0,0]})
    } else {
        json!({"sortedBinBoundaries":[0],"fileCounts":[0],"totalBytes":[0]})
    };
    if mismatch {
        histogram[if field == "deletedRecordCountsHistogramOpt" {
            "deletedRecordCounts"
        } else if bytes_total {
            "totalBytes"
        } else {
            "fileCounts"
        }][0] = json!(1);
    }
    write_artifact(
        &table,
        "crc",
        &protocol(),
        &format!(",{field:?}:{histogram}"),
    );
    if own_version_missing {
        let log = table.path().join("_delta_log");
        fs::rename(
            log.join("00000000000000000001.crc"),
            log.join("00000000000000000000.crc"),
        )
        .unwrap();
    }
    // WHEN: the public inspector runs the artifact's internal relationships before replay guards.
    let report = inspect(&table, 1);
    // THEN: self-contradictions are violations regardless of unavailable own-version state.
    assert_eq!(
        report.findings().iter().any(|f| f.rule == "crc.histogram"
            && f.kind == DiagnosticKind::Violation
            && f.expected.contains("supplied CRC total")),
        mismatch,
        "{}",
        report.to_text()
    );
}

#[test]
fn absent_optional_crc_populations_do_not_require_missing_own_version_state() {
    // GIVEN: an old CRC has no optional histograms or collections, and its original is missing.
    let table = table(1, false);
    write_artifact(&table, "crc", &protocol(), "");
    let log = table.path().join("_delta_log");
    fs::rename(
        log.join("00000000000000000001.crc"),
        log.join("00000000000000000000.crc"),
    )
    .unwrap();
    // WHEN: inspecting the selected current commit.
    let report = inspect(&table, 1);
    // THEN: only mandatory state comparisons require the unavailable original state.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.state" && f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        !report.findings().iter().any(|f| matches!(
            f.rule.as_str(),
            "crc.histogram" | "crc.collections"
        ) && matches!(
            f.kind,
            DiagnosticKind::Violation | DiagnosticKind::Blocked
        )),
        "{}",
        report.to_text()
    );
    for rule in ["crc.histogram", "crc.collections"] {
        assert!(
            report
                .coverage()
                .iter()
                .any(|c| c.rule == rule && c.disposition == lint::Disposition::Inapplicable),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::single(1, false, true)]
#[case::two(2, false, false)]
#[case::missing_second(2, true, false)]
fn multipart_checkpoint_requires_more_than_one_part(
    #[case] total: usize,
    #[case] missing: bool,
    #[case] invalid: bool,
) {
    // GIVEN: original multipart Parquet checkpoint names advertise one or two parts.
    let table = table(1, true);
    let log = table.path().join("_delta_log");
    let first = format!(
        "{}\n{}\n",
        json!({"protocol":protocol()}),
        json!({"metaData":metadata()})
    );
    write_parquet(
        &log.join(format!(
            "00000000000000000001.checkpoint.0000000001.{total:010}.parquet"
        )),
        first.as_bytes(),
    );
    if total == 2 && !missing {
        write_parquet(
            &log.join("00000000000000000001.checkpoint.0000000002.0000000002.parquet"),
            br#"{"txn":{"appId":"writer","version":1}}"#,
        );
    }
    // WHEN: public acquisition groups the original multipart instance.
    let report = inspect(&table, 1);
    // THEN: a total of one is a violation, while a missing second part remains uncertain.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.layout" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    if missing {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.layout" && f.kind == DiagnosticKind::Blocked)
        );
    }
}

fn write_parquet(path: &std::path::Path, bytes: &[u8]) {
    let schema: delta_kernel::arrow::datatypes::Schema =
        delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
    let mut names = std::collections::BTreeSet::new();
    for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let value: Value = serde_json::from_slice(line).unwrap();
        names.extend(value.as_object().unwrap().keys().cloned());
    }
    let columns: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| names.contains(field.name()))
        .map(|(i, _)| i)
        .collect();
    let schema = Arc::new(schema.project(&columns).unwrap());
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(bytes))
        .unwrap();
    let mut writer = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
}

#[rstest]
fn partial_hint_and_crc_reads_retain_exact_container_and_document_sources(
    #[values("_last_checkpoint", "00000000000000000000.crc")] file: &'static str,
    #[values(false, true)] extra_result: bool,
) {
    // GIVEN: artifact I/O yields original bytes, followed by a failure or an extra result.
    let report = {
        let engine = delta_kernel::engine::plans::PlanBasedEngine::new(
            None,
            Arc::new(PartialArtifactIo { file, extra_result }),
        );
        // WHEN: public table inspection finalizes an owned operational partial report.
        lint::inspect_table(
            &engine,
            &url::Url::parse("memory:///table/").unwrap(),
            0,
            &Config::default(),
        )
        .unwrap_err()
        .partial_report()
        .clone()
    };
    // THEN: all container and document references resolve after the executor has been dropped.
    assert_eq!(report.exit_code(), 2);
    let artifact = report
        .findings()
        .iter()
        .find(|f| {
            f.rule == "LOG.ARTIFACT"
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with(file))
        })
        .unwrap();
    let origin = artifact.primary.as_ref().unwrap();
    assert_eq!(origin.source.first_line, 0);
    assert!(origin.span.is_none());
    let expected = artifact_bytes(file);
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id == origin.source && s.bytes == expected),
        "container SourceId must resolve exactly: {}",
        report.to_text()
    );
    let rule = if file == "_last_checkpoint" {
        "checkpoint.hint.fields"
    } else {
        "crc.fields"
    };
    assert!(report.findings().iter().any(|f| f.rule == rule
        && f.kind == DiagnosticKind::Violation
        && f.primary.as_ref().is_some_and(|p| p.source.first_line == 1)));
    for cause in report.causes() {
        for origin in &cause.origins {
            assert!(
                report.sources().iter().any(|s| s.id == origin.source),
                "{origin:?}"
            );
        }
    }
    for finding in report.findings() {
        for origin in finding.primary.iter().chain(&finding.related) {
            assert!(
                report.sources().iter().any(|s| s.id == origin.source),
                "{origin:?}"
            );
        }
    }
}

struct PartialArtifactIo {
    file: &'static str,
    extra_result: bool,
}

impl delta_kernel::plans::PlanExecutor for PartialArtifactIo {
    fn capabilities(&self) -> delta_kernel::plans::PlanExecutorCapabilities {
        delta_kernel::plans::PlanExecutorCapabilities::RawReadOnly
    }

    fn execute_op(
        &self,
        operation: delta_kernel::plans::Operation,
    ) -> delta_kernel::KernelResult<delta_kernel::plans::PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, .. }) => {
                let entries = ["00000000000000000000.json", self.file]
                    .into_iter()
                    .map(|name| Ok(delta_kernel::FileMeta::new(url.join(name).unwrap(), 0, 0)))
                    .collect::<Vec<_>>();
                Ok(PlanResult::FileMeta(Box::new(entries.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                let artifact = files[0].0.path().ends_with(self.file);
                let bytes = if artifact {
                    artifact_bytes(self.file)
                } else {
                    common::VALID_COMMIT
                };
                let mut results = vec![Ok(bytes::Bytes::copy_from_slice(bytes))];
                if artifact {
                    results.push(if self.extra_result {
                        Ok(bytes::Bytes::from_static(b"extra"))
                    } else {
                        Err(delta_kernel::KernelError::generic(
                            "late artifact read failure",
                        ))
                    });
                }
                Ok(PlanResult::Bytes(Box::new(results.into_iter())))
            }
            other => panic!("unexpected operation {other:?}"),
        }
    }
}

fn artifact_bytes(file: &str) -> &'static [u8] {
    if file == "_last_checkpoint" {
        br#"{"version":true,"size":0}"#
    } else {
        br#"{"numFiles":true,"tableSizeBytes":0,"numMetadata":1,"numProtocol":1}"#
    }
}

#[rstest]
fn parquet_feature_duplicates_keep_both_original_witnesses(
    #[values("readerFeatures", "writerFeatures")] field: &str,
    #[values(false, true)] repeated: bool,
) {
    // GIVEN: original Parquet lists retain repeated features with no preceding original history.
    let table = table(1, false);
    let mut protocol = protocol();
    if repeated {
        protocol[field] = json!(["v2Checkpoint", "v2Checkpoint"]);
    }
    let bytes = format!(
        "{}\n{}",
        json!({"protocol":protocol}),
        json!({"metaData":metadata()})
    );
    write_parquet(
        &table
            .path()
            .join("_delta_log/00000000000000000001.checkpoint.parquet"),
        bytes.as_bytes(),
    );
    // WHEN: the public inspector checks decoded original array occurrences.
    let report = inspect(&table, 1);
    // THEN: repetitions are violations independently of the unavailable replay baseline.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.expected.contains("unique feature")
        })
        .collect();
    assert_eq!(!findings.is_empty(), repeated, "{}", report.to_text());
    for finding in findings {
        assert!(!finding.related.is_empty());
    }
}

#[test]
fn histogram_duplicate_children_keep_nested_occurrence_identity() {
    // GIVEN: both repeated histogram parents contain two malformed instances of the same child.
    let table = table(1, false);
    let bad = r#"{"sortedBinBoundaries":[0],"fileCounts":["bad"],
        "fileCounts":["bad"],"totalBytes":[0]}"#;
    write_artifact(
        &table,
        "crc",
        &protocol(),
        &format!(",\"fileSizeHistogram\":{bad},\"fileSizeHistogram\":{bad}"),
    );
    // WHEN: the source pass qualifies the repeated parents without choosing a candidate.
    let report = inspect(&table, 1);
    // THEN: all four independent malformed children survive at their original non-unique paths.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "crc.fields"
                && f.kind == DiagnosticKind::Violation
                && f.expected == "nonnegative Long array"
        })
        .collect();
    assert_eq!(findings.len(), 4, "{}", report.to_text());
    let subjects: std::collections::BTreeSet<_> = findings.iter().map(|f| &f.subject).collect();
    assert_eq!(subjects.len(), 4);
    assert!(findings.iter().all(|f| !f.primary.as_ref().unwrap().unique));
}

fn protocol() -> Value {
    json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]})
}

fn metadata() -> Value {
    json!({"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString":"{\"type\":\"struct\",\"fields\":[]}",
        "partitionColumns":[],"configuration":{}})
}

fn table(version: u64, preceding: bool) -> TempDir {
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let commit = format!(
        "{}\n{}\n",
        json!({"protocol":protocol()}),
        json!({"metaData":metadata()})
    );
    if preceding {
        fs::write(log.join("00000000000000000000.json"), &commit).unwrap();
    }
    fs::write(log.join(format!("{version:020}.json")), commit).unwrap();
    table
}

fn write_artifact(table: &TempDir, artifact: &str, protocol: &Value, extra: &str) {
    let log = table.path().join("_delta_log");
    if artifact == "checkpoint" {
        fs::write(
            log.join(CHECKPOINT),
            format!(
                "{}\n{}\n{}\n{extra}",
                json!({"checkpointMetadata":{"version":1}}),
                json!({"protocol":protocol}),
                json!({"metaData":metadata()})
            ),
        )
        .unwrap();
    } else {
        fs::write(
            log.join("00000000000000000001.crc"),
            format!(
                r#"{{"tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1,
            "metadata":{},"protocol":{}{extra}}}"#,
                metadata(),
                protocol
            ),
        )
        .unwrap();
    }
}

fn inspect(table: &TempDir, version: u64) -> Report {
    lint::inspect_local(table.path().to_str().unwrap(), version, &Config::default())
        .unwrap_or_else(|failure| failure.partial_report().clone())
}
