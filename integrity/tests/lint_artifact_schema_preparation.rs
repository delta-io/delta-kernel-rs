pub mod common;

use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::{DataType, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use rstest::rstest;
use serde_json::{Value, json};
use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

#[rstest]
#[case::json("json")]
#[case::parquet("parquet")]
#[case::crc("crc")]
fn artifact_schema_is_available_to_history(
    #[case] kind: &str,
    #[values(false, true)] rejected_name: bool,
    #[values(false, true)] nonempty: bool,
) {
    // GIVEN: an artifact carries its own valid schema, followed by an empty original.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let schema = if nonempty {
        schema("long")
    } else {
        r#"{"type":"struct","fields":[]}"#.into()
    };
    let metadata = metadata(&schema);
    fs::write(log.join("00000000000000000000.json"), rows(&metadata)).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        "{\"commitInfo\":{}}\n",
    )
    .unwrap();
    let mut root_metadata = metadata.clone();
    if rejected_name {
        root_metadata["name"] = json!(false);
    }
    write_root(&log, kind, &root_metadata);
    // WHEN: registered historical checks visit the original and each real artifact branch.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    let observed = common::RuleObservations::new(report, &["metadata.schema.typeHistory"]);
    // THEN: the artifact's present schema is usable independently of any earlier history.
    assert!(!observed.has_violations(), "{}", observed.to_text());
    assert!(observed.is_complete(), "{}", observed.to_text());
    if rejected_name {
        assert!(
            observed.full.findings().iter().any(|d| {
                d.kind == DiagnosticKind::Violation
                    && d.primary
                        .as_ref()
                        .is_some_and(|p| p.path.last() == Some(&PathSegment::Key("name".into())))
            }),
            "{}",
            observed.to_text()
        );
    }
}

#[rstest]
#[case::json("json")]
#[case::parquet("parquet")]
#[case::crc("crc")]
fn artifact_nonempty_schema_drives_its_own_incompatible_transition(#[case] kind: &str) {
    // GIVEN: the original says integer, but the materialized candidate says long.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let current = metadata(&schema("integer"));
    fs::write(log.join("00000000000000000000.json"), rows(&current)).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        format!(
            "{{\"commitInfo\":{{\"operation\":\"CHANGE COLUMN\"}}}}\n{{\"metaData\":{current}}}\n"
        ),
    )
    .unwrap();
    write_root(&log, kind, &metadata(&schema("long")));
    // WHEN: the selected original is checked against each candidate's adjacent schema.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: long -> integer contradicts widening and cites the actual artifact, not original0.
    let finding = report
        .findings()
        .iter()
        .find(|d| {
            d.rule == "metadata.schema.evolution"
                && d.kind == DiagnosticKind::Violation
                && d.observed.contains("long -> integer")
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 1);
    assert!(
        finding
            .related
            .iter()
            .any(|p| p.source.source.contains(if kind == "crc" {
                ".crc"
            } else {
                ".checkpoint."
            })),
        "{finding:?}"
    );
    assert!(
        !report.findings().iter().any(|d| {
            d.rule == "metadata.schema.typeHistory"
                && d.observed.contains("schema child cannot be traversed")
        }),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::json("json")]
#[case::parquet("parquet")]
#[case::crc("crc")]
fn malformed_artifact_schemas_remain_localized_gaps(
    #[case] kind: &str,
    #[values("malformed", "duplicate", "unsupported")] shape: &str,
) {
    // GIVEN: the original schema is valid, while the artifact's own schema is unusable.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(
        log.join("00000000000000000000.json"),
        rows(&metadata(&schema("long"))),
    )
    .unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        "{\"commitInfo\":{}}\n",
    )
    .unwrap();
    let bad = match shape {
        "malformed" => "{bad",
        "duplicate" => r#"{"type":"struct","fields":[],"fields":[]}"#,
        _ => {
            concat!(
                r#"{"type":"struct","fields":[{"name":"x","type":"future_type","#,
                r#""nullable":true,"metadata":{}}]}"#
            )
        }
    };
    write_root(&log, kind, &metadata(bad));
    // WHEN: history consumes the artifact's prepared schema without an original-schema fallback.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: missing schema semantics stay blocked at an actual artifact schema location.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.schema.typeHistory" && d.kind == DiagnosticKind::Blocked)
        .collect();
    assert!(!gaps.is_empty(), "{}", report.to_text());
    assert!(
        gaps.iter().any(|d| d.primary.as_ref().is_some_and(|p| {
            p.source.source.contains(if kind == "crc" {
                ".crc"
            } else {
                ".checkpoint."
            }) && p.path.contains(&PathSegment::Key("schemaString".into()))
        })),
        "{gaps:?}"
    );
    for gap in gaps {
        let p = gap.primary.as_ref().unwrap();
        assert!(report.sources().iter().any(|s| s.id == p.source));
    }
}

#[rstest]
#[case::json("json")]
#[case::crc("crc")]
fn duplicate_schema_fields_never_select_an_artifact_winner(#[case] kind: &str) {
    // GIVEN: two outer schemaString members disagree, while original metadata is valid.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let valid = metadata(&schema("long"));
    fs::write(log.join("00000000000000000000.json"), rows(&valid)).unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        "{\"commitInfo\":{}}\n",
    )
    .unwrap();
    write_root(&log, kind, &valid);
    let file = log.join(if kind == "crc" {
        "00000000000000000000.crc"
    } else {
        "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"
    });
    let first = format!(
        "\"schemaString\":{}",
        serde_json::to_string(&schema("long")).unwrap()
    );
    let duplicate = format!(
        "{first},\"schemaString\":{}",
        serde_json::to_string(&schema("integer")).unwrap()
    );
    let bytes = fs::read_to_string(&file)
        .unwrap()
        .replace(&first, &duplicate);
    assert!(bytes.contains(&duplicate));
    fs::write(&file, &bytes).unwrap();
    // WHEN: the full public inspection prepares the duplicated original artifact document.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    // THEN: ambiguity retains the real schema field and complete source bytes, never a winner.
    assert!(
        report.findings().iter().any(|d| {
            d.rule == "metadata.schema.typeHistory"
                && d.kind == DiagnosticKind::Blocked
                && d.primary.as_ref().is_some_and(|p| {
                    !p.unique && p.path.contains(&PathSegment::Key("schemaString".into()))
                })
        }),
        "{}",
        report.to_text()
    );
    assert!(report.sources().iter().any(|s| {
        s.id.source
            .ends_with(file.file_name().unwrap().to_str().unwrap())
            && String::from_utf8_lossy(&s.bytes).contains(&duplicate)
    }));
}

#[rstest]
#[case::json("json")]
#[case::parquet("parquet")]
#[case::crc("crc")]
fn readable_artifact_schema_does_not_invent_missing_restore_history(#[case] kind: &str) {
    // GIVEN: a readable root exists at0, but the original0 and RESTORE history are missing.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    write_root(&log, kind, &metadata(&schema("long")));
    fs::write(
        log.join("00000000000000000002.json"),
        format!(
            "{{\"commitInfo\":{{\"operation\":\"RESTORE\",\
            \"operationParameters\":{{\"version\":\"0\"}}}}}}\n\
            {{\"metaData\":{}}}\n",
            metadata(&schema("integer"))
        ),
    )
    .unwrap();
    // WHEN: the selected RESTORE requires an original schema epoch, beyond root readability.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    // THEN: the unknown past remains an explicit history gap, without false type contradictions.
    let observed = common::RuleObservations::new(report, &["metadata.schema.typeHistory"]);
    assert!(!observed.has_violations(), "{}", observed.to_text());
    assert!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked
                && d.observed.contains("RESTORE target schema is unavailable")),
        "{}",
        observed.to_text()
    );
}

#[test]
fn original_schema_history_still_detects_an_incompatible_transition() {
    // GIVEN: complete original history narrows a primitive in a metadata-only command.
    let before = RawCommit::new(0, rows(&metadata(&schema("long"))));
    let after = RawCommit::new(
        1,
        format!(
            "{{\"commitInfo\":{{\"operation\":\"CHANGE COLUMN\"}}}}\n{{\"metaData\":{}}}\n",
            metadata(&schema("integer"))
        ),
    );
    // WHEN: the ordinary raw-history public seam checks the selected original.
    let report = lint::inspect_commits(&[before, after], 1, &Config::default()).unwrap();
    // THEN: the same narrowing policy retains its original0 witness.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "metadata.schema.evolution"
                && d.kind == DiagnosticKind::Violation
                && d.observed.contains("long -> integer")
                && d.related.iter().any(|p| p.source.version == 0)),
        "{}",
        report.to_text()
    );
}

fn schema(kind: &str) -> String {
    json!({"type":"struct","fields":[{"name":"x","type":kind,
        "nullable":true,"metadata":{}}]})
    .to_string()
}

fn metadata(schema: &str) -> Value {
    json!({"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}}, "schemaString":schema,
        "partitionColumns":[],"configuration":{}})
}

fn rows(metadata: &Value) -> String {
    format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
            {{\"metaData\":{metadata}}}\n"
    )
}

fn write_root(log: &Path, kind: &str, metadata: &Value) {
    if kind == "crc" {
        fs::write(
            log.join("00000000000000000000.crc"),
            json!({
                "protocol":{"minReaderVersion":1,"minWriterVersion":2}, "metadata":metadata,
                "tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1
            })
            .to_string(),
        )
        .unwrap();
        return;
    }
    let path = log.join(if kind == "parquet" {
        "00000000000000000000.checkpoint.parquet"
    } else {
        "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"
    });
    let text = if kind == "json" {
        format!(
            "{{\"checkpointMetadata\":{{\"version\":0}}}}\n{}",
            rows(metadata)
        )
    } else {
        rows(metadata)
    };
    if kind == "json" {
        fs::write(path, text).unwrap();
    } else {
        let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
        let indices: Vec<_> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| matches!(f.name().as_str(), "protocol" | "metaData"))
            .map(|(i, _)| i)
            .collect();
        let schema = schema.project(&indices).unwrap();
        let schema = if metadata.get("name").is_some_and(Value::is_boolean) {
            Schema::new(
                schema
                    .fields()
                    .iter()
                    .map(|field| {
                        if field.name() != "metaData" {
                            return field.clone();
                        }
                        let DataType::Struct(children) = field.data_type() else {
                            panic!("metadata struct");
                        };
                        Arc::new(
                            field.as_ref().clone().with_data_type(DataType::Struct(
                                children
                                    .iter()
                                    .map(|child| {
                                        if child.name() == "name" {
                                            Arc::new(
                                                child
                                                    .as_ref()
                                                    .clone()
                                                    .with_data_type(DataType::Boolean),
                                            )
                                        } else {
                                            child.clone()
                                        }
                                    })
                                    .collect(),
                            )),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        } else {
            schema
        };
        let schema = Arc::new(schema);
        let reader = ReaderBuilder::new(schema.clone())
            .build(Cursor::new(text))
            .unwrap();
        let mut writer =
            ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
        for batch in reader {
            writer.write(&batch.unwrap()).unwrap();
        }
        writer.close().unwrap();
    }
}
