pub mod common;

use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment};
use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use rstest::rstest;
use serde_json::{Value, json};

use common::RuleObservations;

const COMMIT: &str = "00000000000000000000.json";
const CHECKPOINT: &str =
    "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";
const CRC: &str = "00000000000000000000.crc";

#[rstest]
#[case("add", "known")]
#[case("add", "null")]
#[case("add", "absent")]
#[case("add", "wrong_type")]
#[case("metadata", "known")]
#[case("metadata", "null")]
#[case("metadata", "absent")]
fn required_original_leaf_does_not_certify_or_hide_a_sibling(
    #[values("checkpoint", "crc")] artifact: &str,
    #[case] action: &str,
    #[case] original_leaf: &str,
) {
    // GIVEN: the original may lack one required leaf while a sibling remains independently known.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let healthy = original_rows();
    let mut original = healthy.clone();
    let unknown_original = original_leaf != "known";
    if unknown_original {
        let (parent, leaf) = if action == "add" {
            (&mut original[2]["add"], "size")
        } else {
            (&mut original[1]["metaData"]["format"], "provider")
        };
        match original_leaf {
            "absent" => {
                parent.as_object_mut().unwrap().remove(leaf);
            }
            "wrong_type" => {
                parent[leaf] = if action == "add" {
                    json!("10")
                } else {
                    json!(42)
                }
            }
            _ => parent[leaf] = Value::Null,
        }
    }
    let original_bytes = json_lines(&original);
    fs::write(log.join(COMMIT), &original_bytes).unwrap();
    let rule = match (artifact, action) {
        ("checkpoint", "add") => "checkpoint.state.payload",
        ("checkpoint", _) => "checkpoint.state.metadata",
        ("crc", "add") => "crc.collections",
        _ => "crc.state",
    };
    let leaf = if action == "add" { "size" } else { "provider" };
    let sibling = if action == "add" {
        "modificationTime"
    } else {
        "options"
    };
    let mut observations = Vec::new();
    for corrupt in [false, true] {
        // WHEN: BEFORE retains the known sibling, and AFTER changes only that sibling.
        let mut retained = healthy.clone();
        if corrupt {
            if action == "add" {
                retained[2]["add"]["modificationTime"] = json!(9);
            } else {
                retained[1]["metaData"]["format"]["options"] = json!({"k":"changed"});
            }
        }
        let (filename, bytes) = write_retained(&log, artifact, &retained);
        let full =
            lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
        let report = RuleObservations::new(full, &[rule]);
        assert_owned(
            &report.full,
            rule,
            &[(COMMIT, &original_bytes), (filename, &bytes)],
        );
        observations.push((corrupt, report));
    }
    // THEN: unavailable required values block their comparison, while the sibling still
    // contradicts.
    for (corrupt, report) in observations {
        let sibling_violation = report.findings().iter().any(|f| {
            f.kind == DiagnosticKind::Violation
                && f.observed.contains(sibling)
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.contains(&key(sibling)))
        });
        assert_eq!(sibling_violation, corrupt, "{}", report.to_text());
        let leaf_violation = report.findings().iter().any(|f| {
            f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&key(leaf)))
        });
        assert!(
            !leaf_violation,
            "unproved required leaf: {}",
            report.to_text()
        );
        let leaf_blocked = report.findings().iter().any(|f| {
            f.kind == DiagnosticKind::Blocked
                && (f
                    .primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&key(leaf)))
                    || f.observed.contains(leaf))
        });
        assert_eq!(leaf_blocked, unknown_original, "{}", report.to_text());
        assert_eq!(report.has_violations(), corrupt, "{}", report.to_text());
        assert_eq!(
            report.is_complete(),
            !unknown_original,
            "{}",
            report.to_text()
        );
        assert_eq!(report.exit_code(), u8::from(corrupt || unknown_original));
    }
}

#[rstest]
fn duplicate_parquet_action_roots_never_manufacture_expected_values(
    #[values("add", "protocol")] action: &str,
    #[values(false, true)] wrong_first: bool,
) {
    // GIVEN: original actions independently establish one file size and one governing protocol.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let rows = original_rows();
    let original = json_lines(&rows);
    fs::write(log.join(COMMIT), &original).unwrap();
    let mut changed = rows.clone();
    let (index, leaf, rule) = if action == "add" {
        changed[2]["add"]["size"] = json!(11);
        (2, "size", "checkpoint.state.payload")
    } else {
        changed[0]["protocol"]["minReaderVersion"] = json!(1);
        (0, "minReaderVersion", "checkpoint.state.protocol")
    };
    let good = canonical_batch(&rows);
    let bad = canonical_batch(&changed);
    let root_index = good.schema().index_of(action).unwrap();
    let filename = "00000000000000000000.checkpoint.parquet";
    let mut observations = Vec::new();
    for phase in ["before", "after", "ambiguous"] {
        // WHEN: a single matching/wrong root is followed by both physical same-named columns.
        let batch = if phase == "before" {
            good.clone()
        } else if phase == "after" {
            bad.clone()
        } else {
            let (first, second) = if wrong_first {
                (&bad, &good)
            } else {
                (&good, &bad)
            };
            let mut fields = first.schema().fields().to_vec();
            let mut columns = first.columns().to_vec();
            fields.push(second.schema().fields()[root_index].clone());
            columns.push(second.column(root_index).clone());
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
        };
        let path = log.join(filename);
        let mut writer =
            ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let bytes = fs::read(&path).unwrap();
        let full =
            lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
        if phase == "ambiguous" {
            assert!(
                full.findings().iter().any(|finding| {
                    finding.rule == "checkpoint.actions"
                        && finding.kind == DiagnosticKind::Violation
                }),
                "{}",
                full.to_text()
            );
            let unrelated = RuleObservations::new(full.clone(), &["checkpoint.state.metadata"]);
            assert!(!unrelated.has_violations(), "{}", unrelated.to_text());
            assert!(unrelated.findings().is_empty(), "{}", unrelated.to_text());
            assert!(
                unrelated.coverage().iter().any(|entry| {
                    entry.disposition == lint::Disposition::Evaluated
                        && matches!(&entry.subject, lint::Subject::Occurrence(evidence)
                        if evidence.origin.unique
                            && evidence.origin.path.last() == Some(&key("provider")))
                }),
                "{}",
                unrelated.to_text()
            );
            let ordinals = full
                .findings()
                .iter()
                .filter(|finding| finding.rule == rule && finding.kind == DiagnosticKind::Blocked)
                .filter_map(|finding| match &finding.subject {
                    lint::Subject::Occurrence(evidence)
                    | lint::Subject::ActionField {
                        action: evidence, ..
                    } if !evidence.origin.unique => Some(evidence.ordinals[0]),
                    _ => None,
                })
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                ordinals,
                [root_index, batch.num_columns() - 1].into_iter().collect()
            );
        }
        let report = RuleObservations::new(full, &[rule]);
        assert_owned(
            &report.full,
            rule,
            &[(COMMIT, &original), (filename, &bytes)],
        );
        for finding in report.findings() {
            for location in finding.primary.iter().chain(&finding.related) {
                if location.source.source.ends_with(filename) {
                    assert_eq!(location.source.first_line, 0);
                    assert_eq!(location.source.byte_offset, 0);
                    assert!(location.span.is_none());
                    assert!(location.path.contains(&PathSegment::Index(index)));
                }
            }
        }
        observations.push((phase, report));
    }
    // THEN: a unique changed value contradicts history; ambiguous columns cannot select either one.
    for (phase, report) in observations {
        let changed_leaf = report.findings().iter().any(|f| {
            f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&key(leaf)))
        });
        assert_eq!(changed_leaf, phase == "after", "{}", report.to_text());
        if phase == "ambiguous" {
            assert!(
                report.findings().iter().any(|f| {
                    f.kind == DiagnosticKind::Blocked
                        && f.primary.as_ref().is_some_and(|p| !p.unique)
                }),
                "{}",
                report.to_text()
            );
            assert!(!report.is_complete(), "{}", report.to_text());
            assert_eq!(report.exit_code(), 1);
        } else {
            assert_eq!(
                report.has_violations(),
                phase == "after",
                "{}",
                report.to_text()
            );
            assert!(report.is_complete(), "{}", report.to_text());
            assert_eq!(report.exit_code(), u8::from(phase == "after"));
        }
    }
}

#[rstest]
fn optional_nulls_are_legal_but_artifact_required_nulls_violate_source_structure(
    #[values("checkpoint", "crc")] artifact: &str,
    #[values("add", "metadata")] action: &str,
) {
    // GIVEN: an explicitly null optional value is independently known in the original commit.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut original = original_rows();
    if action == "add" {
        original[2]["add"]["tags"] = Value::Null;
    } else {
        original[1]["metaData"]["name"] = Value::Null;
    }
    let original_bytes = json_lines(&original);
    fs::write(log.join(COMMIT), &original_bytes).unwrap();
    let rule = match (artifact, action) {
        ("checkpoint", "add") => "checkpoint.state.payload",
        ("checkpoint", _) => "checkpoint.state.metadata",
        ("crc", "add") => "crc.collections",
        _ => "crc.state",
    };
    let source_rule = if artifact == "checkpoint" {
        "checkpoint.schema"
    } else {
        "crc.fields"
    };
    let leaf = if action == "add" { "size" } else { "provider" };
    for phase in ["optional_absent", "optional_null", "required_null"] {
        // WHEN: optional absence/null are exchanged, then only a required artifact value is nulled.
        let mut retained = if phase == "optional_absent" {
            original_rows()
        } else {
            original.clone()
        };
        if phase == "required_null" {
            if action == "add" {
                retained[2]["add"]["size"] = Value::Null;
            } else {
                retained[1]["metaData"]["format"]["provider"] = Value::Null;
            }
        }
        let (filename, bytes) = write_retained(&log, artifact, &retained);
        let full =
            lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
        assert_owned(
            &full,
            source_rule,
            &[(COMMIT, &original_bytes), (filename, &bytes)],
        );
        // THEN: unknown comparison evidence is distinct from an observed required-null source
        // error.
        let shape = full.findings().iter().find(|f| {
            f.rule == source_rule
                && f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&key(leaf)))
        });
        assert_eq!(
            shape.is_some(),
            phase == "required_null",
            "{}",
            full.to_text()
        );
        if let Some(finding) = shape {
            assert!(
                finding
                    .primary
                    .as_ref()
                    .unwrap()
                    .source
                    .source
                    .ends_with(filename)
            );
            assert_eq!(full.exit_code(), 1);
        } else {
            let report = RuleObservations::new(full, &[rule]);
            assert!(!report.has_violations(), "{}", report.to_text());
            assert!(report.is_complete(), "{}", report.to_text());
            assert_eq!(report.exit_code(), 0);
        }
    }
}

fn canonical_batch(rows: &[Value]) -> RecordBatch {
    let schema: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let schema = Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| matches!(field.name().as_str(), "protocol" | "metaData" | "add"))
            .cloned()
            .collect::<Vec<_>>(),
    );
    ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(json_lines(rows)))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

fn original_rows() -> Vec<Value> {
    vec![
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["v2Checkpoint"],"writerFeatures":["v2Checkpoint"]}}),
        json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
            "format":{"provider":"parquet","options":{"k":"same"}},
            "schemaString":"{\"type\":\"struct\",\"fields\":[]}",
            "partitionColumns":[],"configuration":{}}}),
        json!({"add":{"path":"a.parquet","partitionValues":{},"size":10,
            "modificationTime":1,"dataChange":true}}),
    ]
}

fn json_lines(rows: &[Value]) -> Vec<u8> {
    rows.iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>()
        .into_bytes()
}

fn write_retained(log: &Path, artifact: &str, rows: &[Value]) -> (&'static str, Vec<u8>) {
    let (name, bytes) = if artifact == "crc" {
        let crc = json!({"tableSizeBytes":10,"numFiles":1,"numMetadata":1,"numProtocol":1,
            "metadata":rows[1]["metaData"],"protocol":rows[0]["protocol"],
            "allFiles":[rows[2]["add"]]});
        (CRC, crc.to_string().into_bytes())
    } else {
        let mut cp = vec![json!({"checkpointMetadata":{"version":0}})];
        cp.extend_from_slice(rows);
        (CHECKPOINT, json_lines(&cp))
    };
    fs::write(log.join(name), &bytes).unwrap();
    (name, bytes)
}

fn key(value: &str) -> PathSegment {
    PathSegment::Key(value.into())
}

fn assert_owned(report: &lint::Report, rule: &str, inputs: &[(&str, &[u8])]) {
    for (name, bytes) in inputs {
        let mut blocks = report
            .sources()
            .iter()
            .filter(|s| s.id.source.ends_with(name))
            .collect::<Vec<_>>();
        if !blocks.iter().any(|s| s.bytes == *bytes) {
            blocks.retain(|s| s.id.first_line > 0);
            blocks.sort_by_key(|s| s.id.byte_offset);
            let retained = blocks
                .iter()
                .flat_map(|s| s.bytes.iter().copied())
                .collect::<Vec<_>>();
            assert_eq!(retained, *bytes);
        }
    }
    for finding in report.findings().iter().filter(|f| f.rule == rule) {
        for location in finding.primary.iter().chain(&finding.related) {
            let source = report
                .sources()
                .iter()
                .find(|s| s.id == location.source)
                .unwrap();
            let (_, original) = inputs
                .iter()
                .find(|(n, _)| source.id.source.ends_with(n))
                .unwrap();
            let offset = source.id.byte_offset;
            assert_eq!(source.bytes, original[offset..offset + source.bytes.len()]);
            if let Some(span) = &location.span {
                assert!(span.start <= span.end && span.end <= source.bytes.len());
            }
        }
    }
}
