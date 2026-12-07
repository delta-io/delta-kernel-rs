pub mod common;

use delta_integrity::lint::{PathSegment, Subject};
use delta_kernel::arrow::array::{ArrayRef, Int64Array, RecordBatch, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field};
use parquet::arrow::ArrowWriter;
use serde_json::json;
use std::fs;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use tempfile::tempdir;

#[rstest]
#[case::one_protocol(1, false)]
#[case::missing_protocol(0, true)]
#[case::duplicate_protocol(2, true)]
fn checkpoint_cardinality_is_independent_of_original_history(
    #[case] protocols: usize,
    #[case] invalid: bool,
) {
    // GIVEN: one fully acquired checkpoint with no original commit history.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        b"{\"commitInfo\":{}}\n",
    )
    .unwrap();
    let metadata = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .filter(|s| s.contains("metaData"))
        .collect::<Vec<_>>()
        .join("\n");
    let protocol = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n";
    let checkpoint = format!("{metadata}\n{}", protocol.repeat(protocols));
    // Classic Parquet is covered by the existing corpus; a V2 JSON root also needs its header.
    let checkpoint = format!("{checkpoint}{{\"checkpointMetadata\":{{\"version\":0}}}}\n");
    let filename = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";
    fs::write(log.join(filename), &checkpoint).unwrap();

    // WHEN: the registered finished checkpoint root runs without independent replay evidence.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();

    // THEN: cardinality uses the original root population and retains owned source evidence.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.cardinality" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), usize::from(invalid), "{}", report.to_text());
    for finding in findings {
        let origin = finding.primary.as_ref().unwrap();
        assert!(origin.source.source.ends_with(filename));
        assert!(
            report
                .sources()
                .iter()
                .any(|s| s.id == origin.source && s.bytes == checkpoint.as_bytes())
        );
    }
}

#[rstest]
#[case::legacy_then_supported([1, 3])]
#[case::supported_then_legacy([3, 1])]
#[case::equal_duplicates([3, 3])]
fn duplicate_native_protocol_roots_do_not_select_one_parent(
    #[case] versions: [i64; 2],
    #[values(false, true)] independent: bool,
) {
    // GIVEN: actual Parquet columns share one row and one occurrence Subject.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let columns: Vec<_> = versions
        .into_iter()
        .map(|reader| {
            let protocol = StructArray::from(vec![
                (
                    Arc::new(Field::new("minReaderVersion", DataType::Int64, false)),
                    Arc::new(Int64Array::from(vec![reader])) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("minWriterVersion", DataType::Int64, false)),
                    Arc::new(Int64Array::from(vec![7])) as ArrayRef,
                ),
            ]);
            ("protocol", Arc::new(protocol) as ArrayRef)
        })
        .collect();
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let binary = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.parquet";
    fs::write(log.join(binary), &bytes).unwrap();
    let other = "00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000000.json";
    if independent {
        fs::write(
            log.join(other),
            concat!(
                "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
                "{\"checkpointMetadata\":{\"version\":0}}\n",
            ),
        )
        .unwrap();
    }

    // WHEN: typed instance analyses visit every original column without a Subject-map winner.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    drop(table);

    // THEN: duplicate cardinality is positive, eligibility is ambiguous, and another root survives.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.cardinality"
                && f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with(binary))),
        "{}",
        report.to_text()
    );
    let eligibility: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.protocol"
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with(binary))
        })
        .collect();
    assert!(
        eligibility
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        !eligibility
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation)
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.protocol"
                && f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with(other))),
        independent
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with(binary) && s.bytes == bytes)
    );
}

#[rstest]
#[case::known_equal(true, false, false)]
#[case::known_wrong(true, true, false)]
#[case::unknown_equal(false, false, false)]
#[case::unknown_wrong(false, true, false)]
#[case::unknown_internal_total(false, false, true)]
#[case::unknown_both(false, true, true)]
fn crc_numeric_operands_require_original_history_but_self_checks_do_not(
    #[case] history: bool,
    #[case] wrong_size: bool,
    #[case] wrong_histogram: bool,
) {
    // GIVEN: a CRC's original history may be missing while its own fields remain readable.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let actions: Vec<serde_json::Value> = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let selected = u64::from(!history);
    if history {
        let mut original = common::VALID_COMMIT.to_vec();
        original.extend_from_slice(
            concat!(
                "{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},",
                "\"size\":5,\"modificationTime\":0,\"dataChange\":true}}\n",
            )
            .as_bytes(),
        );
        fs::write(log.join("00000000000000000000.json"), original).unwrap();
    } else {
        fs::write(
            log.join("00000000000000000001.json"),
            b"{\"commitInfo\":{}}\n",
        )
        .unwrap();
    }
    let mut crc = json!({
        "tableSizeBytes": if wrong_size { 6 } else { 5 }, "numFiles": 1,
        "numMetadata": 1, "numProtocol": 1,
        "metadata": actions.iter().find_map(|v| v.get("metaData")).unwrap(),
        "protocol": actions.iter().find_map(|v| v.get("protocol")).unwrap(),
    });
    if wrong_histogram {
        crc["histogramOpt"] = json!({"sortedBinBoundaries":[0],"fileCounts":[2],"totalBytes":[5]});
    }
    let bytes = serde_json::to_vec(&crc).unwrap();
    fs::write(log.join("00000000000000000000.crc"), &bytes).unwrap();

    // WHEN: the CRC root borrows the single cursor's state at its own filename version.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), selected, &Config::default()).unwrap();
    drop(table);

    // THEN: no CRC supplies its own expected state, and independent histogram totals still fail.
    let size_path = vec![PathSegment::Key("tableSizeBytes".into())];
    let size: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "crc.state"
                && matches!(&f.subject, Subject::ActionField { path, .. } if path == &size_path)
        })
        .collect();
    assert_eq!(
        size.iter().any(|f| f.kind == DiagnosticKind::Violation),
        history && wrong_size,
        "{}",
        report.to_text()
    );
    if !history {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "crc.state" && f.kind == DiagnosticKind::Blocked)
        );
    }
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.histogram" && f.kind == DiagnosticKind::Violation),
        wrong_histogram
    );
    for finding in report
        .findings()
        .iter()
        .filter(|f| f.rule.starts_with("crc.") && f.primary.is_some())
    {
        let id = &finding.primary.as_ref().unwrap().source;
        assert!(
            report
                .sources()
                .iter()
                .any(|s| &s.id == id && s.bytes == bytes)
        );
    }
}
