use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, Report};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

const ROOT: &str = "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json";

#[rstest]
fn embedded_hint_protocol_features_are_checked_before_comparison(
    #[values("readerFeatures", "writerFeatures")] field: &str,
    #[values(false, true)] repeated: bool,
) {
    // GIVEN: a valid root and a hint whose embedded protocol may repeat a feature.
    let table = table();
    let mut embedded = protocol();
    if repeated {
        embedded[field] = json!(["v2Checkpoint", "v2Checkpoint"]);
    }
    write_hint(&table, json!({"protocol":embedded}));
    // WHEN: the public inspector checks the hint's original source.
    let report = inspect(&table);
    // THEN: repeated features remain violations, with both original array entries as witnesses.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.hint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.expected.contains("unique feature")
        })
        .collect();
    assert_eq!(
        findings.len(),
        usize::from(repeated),
        "{}",
        report.to_text()
    );
    for finding in findings {
        assert_eq!(finding.related.len(), 1);
        assert!(finding.primary.as_ref().unwrap().unique);
        assert!(finding.related[0].unique);
        assert_owned(&report, finding.primary.as_ref().unwrap());
    }
}

#[rstest]
fn embedded_hint_payloads_require_objects(
    #[values("protocol", "metaData", "txn", "domainMetadata")] action: &str,
    #[values(false, true)] malformed: bool,
) {
    // GIVEN: an embedded action has either its canonical payload or an observed Boolean payload.
    let table = table();
    let value = if malformed {
        json!(false)
    } else {
        match action {
            "protocol" => protocol(),
            "metaData" => metadata(),
            "txn" => json!({"appId":"writer","version":0}),
            _ => json!({"domain":"user.domain","configuration":"{}","removed":false}),
        }
    };
    write_hint(&table, json!({action:value}));
    // WHEN: public inspection checks source structure independently of typed reader acceptance.
    let report = inspect(&table);
    // THEN: nonobject payloads are contradictions, rather than only typed-comparison gaps.
    assert_eq!(
        report.findings().iter().any(|f| {
            f.rule == "checkpoint.hint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&lint::PathSegment::Key(action.into())))
        }),
        malformed,
        "{}",
        report.to_text()
    );
}

#[rstest]
fn repeated_hint_parents_retain_all_malformed_children(
    #[values(false, true)] repeated: bool,
    #[values(false, true)] reverse: bool,
    #[values(false, true)] malformed: bool,
) {
    // GIVEN: one V2 hint parent may have wrong-kind children beside another valid parent.
    let table = table();
    let good = json!({"path":ROOT,"sizeInBytes":1,"nonFileActions":[{"protocol":protocol()}]});
    let bad = if malformed {
        json!({"path":false,"sizeInBytes":false,
            "nonFileActions":[{"protocol":{"minReaderVersion":false,"minWriterVersion":7}}]})
    } else {
        good.clone()
    };
    let parents = if !repeated {
        format!("\"v2Checkpoint\":{bad}")
    } else if reverse {
        format!("\"v2Checkpoint\":{good},\"v2Checkpoint\":{bad}")
    } else {
        format!("\"v2Checkpoint\":{bad},\"v2Checkpoint\":{good}")
    };
    fs::write(
        table.path().join("_delta_log/_last_checkpoint"),
        format!("{{\"version\":0,\"size\":3,{parents}}}"),
    )
    .unwrap();
    // WHEN: the inspector visits each observed parent without selecting a candidate.
    let report = inspect(&table);
    // THEN: every malformed child survives; source alternatives never become unique pointers.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.hint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.expected != "unique JSON object key"
        })
        .collect();
    assert_eq!(
        findings.len(),
        if malformed { 3 } else { 0 },
        "{}",
        report.to_text()
    );
    for finding in findings {
        let primary = finding.primary.as_ref().unwrap();
        assert_eq!(primary.unique, !repeated);
        assert_owned(&report, primary);
        assert_subject_qualification(&finding.subject, !repeated);
    }
    if repeated {
        assert!(report.findings().iter().any(|f| f.rule == "checkpoint.hint.reference"
            && f.kind == DiagnosticKind::Blocked));
    }
}

#[rstest]
fn repeated_crc_parents_qualify_every_descendant(
    #[values("protocol", "allFiles")] parent: &str,
    #[values(false, true)] repeated: bool,
    #[values(false, true)] nested: bool,
) {
    // GIVEN: each parent contains a malformed child and, optionally, repeated nested members.
    let table = table();
    let payload = if parent == "protocol" {
        if nested {
            concat!(
                r#"{"minReaderVersion":false,"minReaderVersion":false,"minWriterVersion":7,"#,
                r#""readerFeatures":["v2Checkpoint","v2Checkpoint"]}"#
            )
            .to_string()
        } else {
            concat!(
                r#"{"minReaderVersion":false,"minWriterVersion":7,"#,
                r#""readerFeatures":["v2Checkpoint","v2Checkpoint"]}"#
            )
            .to_string()
        }
    } else if nested {
        concat!(
            r#"[{"path":false,"path":false,"partitionValues":{},"size":1,"#,
            r#""modificationTime":0,"dataChange":false}]"#
        )
        .into()
    } else {
        r#"[{"path":false,"partitionValues":{},"size":1,"modificationTime":0,"dataChange":false}]"#
            .into()
    };
    let mut fields = format!("{parent:?}:{payload}");
    if repeated {
        fields.push_str(&format!(",{parent:?}:{payload}"));
    }
    if parent != "protocol" {
        fields.push_str(&format!(",\"protocol\":{}", protocol()));
    }
    let bytes = format!(
        r#"{{"tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1,
        "metadata":{},{fields}}}"#,
        metadata()
    );
    fs::write(
        table.path().join("_delta_log/00000000000000000000.crc"),
        &bytes,
    )
    .unwrap();
    // WHEN: the public source pass checks fields beneath every original parent occurrence.
    let report = inspect(&table);
    // THEN: descendant witnesses inherit parent multiplicity and retain distinct subjects.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "crc.fields"
                && f.kind == DiagnosticKind::Violation
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.path.first() == Some(&lint::PathSegment::Key(parent.into())))
        })
        .collect();
    let per_parent = if nested { 2 } else { 1 } + usize::from(parent == "protocol");
    assert_eq!(
        findings.len(),
        per_parent * if repeated { 2 } else { 1 },
        "{}",
        report.to_text()
    );
    let subjects: std::collections::BTreeSet<_> = findings.iter().map(|f| &f.subject).collect();
    assert_eq!(subjects.len(), findings.len());
    for finding in findings {
        for location in finding.primary.iter().chain(&finding.related) {
            assert_eq!(
                location.unique,
                !repeated
                    && (!nested
                        || location
                            .path
                            .iter()
                            .any(|p| p == &lint::PathSegment::Key("readerFeatures".into())))
            );
            assert_owned(&report, location);
        }
        if repeated {
            assert_subject_qualification(&finding.subject, false);
        }
    }
    // The unique metadata sibling keeps its own usable provenance.
    assert!(!report.findings().iter().any(|f| {
        f.rule == "crc.fields"
            && f.kind == DiagnosticKind::Violation
            && f.primary
                .as_ref()
                .is_some_and(|p| p.path.first() == Some(&lint::PathSegment::Key("metadata".into())))
    }));
}

#[rstest]
#[case::missing(None, None, true)]
#[case::null(Some(json!(null)), None, true)]
#[case::wrong_kind(Some(json!(false)), None, true)]
#[case::empty(Some(json!({})), Some(false), false)]
#[case::bad_sibling(Some(json!({"user.option":false})), None, true)]
#[case::enabled(Some(json!({"delta.enableInCommitTimestamps":"true"})), Some(true), false)]
fn crc_ict_requires_qualified_configuration(
    #[case] configuration: Option<Value>,
    #[case] enabled: Option<bool>,
    #[case] malformed: bool,
    #[values(false, true)] present: bool,
) {
    // GIVEN: original metadata may lack a usable required configuration map.
    let table = table();
    let mut meta = metadata();
    meta.as_object_mut().unwrap().remove("configuration");
    if let Some(value) = configuration {
        meta["configuration"] = value;
    }
    let log = table.path().join("_delta_log");
    fs::write(
        log.join("00000000000000000000.json"),
        format!(
            "{}\n{}\n{}\n",
            json!({"protocol":protocol()}),
            json!({"metaData":meta}),
            json!({"commitInfo":{"inCommitTimestamp":10}})
        ),
    )
    .unwrap();
    let mut crc = json!({"tableSizeBytes":0,"numFiles":0,"numMetadata":1,"numProtocol":1,
        "metadata":meta,"protocol":protocol()});
    if present {
        crc["inCommitTimestampOpt"] = json!(10);
    }
    fs::write(log.join("00000000000000000000.crc"), crc.to_string()).unwrap();
    // WHEN: the CRC is compared with independently prepared metadata at its own version.
    let report = inspect(&table);
    // THEN: unknown applicability blocks; only an established flag can prove a presence violation.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "crc.state"
                && (f.expected.starts_with("ICT field")
                    || f.observed.starts_with("ICT applicability"))
        })
        .collect();
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Violation),
        enabled.is_some_and(|enabled| enabled != present),
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        enabled.is_none(),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report.findings().iter().any(|f| f.rule == "crc.fields"
            && f.kind == DiagnosticKind::Violation
            && (f.expected.contains("required")
                || f.primary.as_ref().is_some_and(|p| p
                    .path
                    .contains(&lint::PathSegment::Key("configuration".into()))))),
        malformed,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::missing(None, false, true)]
#[case::null(Some(json!(null)), false, true)]
#[case::wrong_kind(Some(json!(false)), false, true)]
#[case::empty(Some(json!({})), true, false)]
#[case::bad_sibling(Some(json!({"user.option":false})), false, true)]
#[case::expiry(
    Some(json!({"delta.setTransactionRetentionDuration":"interval 1 day"})),
    false,
    false
)]
fn transaction_omission_requires_qualified_retention_settings(
    #[case] configuration: Option<Value>,
    #[case] required: bool,
    #[case] malformed: bool,
) {
    // GIVEN: a checkpoint omits a live transaction, while retention configuration may be unknown.
    let table = table();
    let log = table.path().join("_delta_log");
    let mut meta = metadata();
    meta.as_object_mut().unwrap().remove("configuration");
    if let Some(value) = configuration {
        meta["configuration"] = value;
    }
    let actions = format!(
        "{}\n{}\n",
        json!({"protocol":protocol()}),
        json!({"metaData":meta})
    );
    fs::write(
        log.join("00000000000000000000.json"),
        format!(
            "{actions}{}\n",
            json!({"txn":{"appId":"writer","version":1}})
        ),
    )
    .unwrap();
    fs::write(
        log.join(ROOT),
        format!("{}\n{actions}", json!({"checkpointMetadata":{"version":0}})),
    )
    .unwrap();
    // WHEN: checkpoint comparison evaluates the missing transaction through the public API.
    let report = inspect(&table);
    // THEN: only qualified absent retention settings prove the transaction must be retained.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.state.transactions"
                && f.kind == DiagnosticKind::Violation),
        required,
        "{}",
        report.to_text()
    );
    assert_eq!(report.findings().iter().any(|f| f.rule == "checkpoint.state.transactions"
        && f.kind == DiagnosticKind::Blocked),!required,"{}",report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.schema" && f.kind == DiagnosticKind::Violation),
        malformed,
        "{}",
        report.to_text()
    );
}

#[rstest]
fn multipart_checkpoints_require_v1_contents(
    #[values(false, true)] v2: bool,
    #[values(false, true)] multipart: bool,
    #[values(false, true)] missing_second: bool,
) {
    // GIVEN: a classic or multipart V1/V2 instance may contain an empty second part.
    let table = table();
    let log = table.path().join("_delta_log");
    fs::remove_file(log.join(ROOT)).unwrap();
    let mut actions = format!(
        "{}\n{}\n",
        json!({"protocol":protocol()}),
        json!({"metaData":metadata()})
    );
    if v2 {
        actions.push_str(&format!(
            "{}\n",
            json!({"checkpointMetadata":{"version":0}})
        ));
    }
    let first = if multipart {
        "00000000000000000000.checkpoint.0000000001.0000000002.parquet"
    } else {
        "00000000000000000000.checkpoint.parquet"
    };
    write_parquet(&log.join(first), actions.as_bytes());
    if multipart && !missing_second {
        write_parquet(
            &log.join("00000000000000000000.checkpoint.0000000002.0000000002.parquet"),
            b"",
        );
    }
    // WHEN: public acquisition decodes each original Parquet component before classifying layout.
    let report = inspect(&table);
    // THEN: V2 content is forbidden in multipart parts, even if another part is absent.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.layout" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(
        !findings.is_empty(),
        v2 && multipart,
        "{}",
        report.to_text()
    );
    for finding in findings {
        let primary = finding.primary.as_ref().unwrap();
        assert_eq!(primary.source.first_line, 0);
        assert!(primary.span.is_none());
        assert_owned(&report, primary);
    }
    if multipart && missing_second {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.layout" && f.kind == DiagnosticKind::Blocked)
        );
    }
}

#[rstest]
fn nested_hint_duplicates_keep_each_original_witness(
    #[values(false, true)] parents: bool,
    #[values(false, true)] collections: bool,
    #[values(false, true)] actions: bool,
) {
    // GIVEN: duplicate parents, collections and actions can each repeat the same malformed leaf.
    let table = table();
    let payload = concat!(
        r#"{"minReaderVersion":false,"minReaderVersion":false,"minWriterVersion":7,"#,
        r#""readerFeatures":["v2Checkpoint","v2Checkpoint"]}"#
    );
    let action = if actions {
        format!("{{\"protocol\":{payload},\"protocol\":{payload}}}")
    } else {
        format!("{{\"protocol\":{payload}}}")
    };
    let collection = format!("\"nonFileActions\":[{action}]");
    let collection = if collections {
        format!("{collection},{collection}")
    } else {
        collection
    };
    let parent = format!("\"v2Checkpoint\":{{\"path\":{ROOT:?},\"sizeInBytes\":1,{collection}}}");
    let parent = if parents {
        format!("{parent},{parent}")
    } else {
        parent
    };
    fs::write(
        table.path().join("_delta_log/_last_checkpoint"),
        format!("{{\"version\":0,\"size\":3,{parent}}}"),
    )
    .unwrap();
    // WHEN: the public source pass retains every child independently of its ambiguous ancestors.
    let report = inspect(&table);
    // THEN: repeated leaves and relations retain separate subjects and qualified original paths.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "checkpoint.hint.fields"
                && f.kind == DiagnosticKind::Violation
                && (f.expected.contains("unique feature") || f.expected.starts_with("canonical"))
        })
        .collect();
    let factor = (if parents { 2 } else { 1 }) * (if collections { 2 } else { 1 });
    assert_eq!(
        findings.len(),
        3 * factor * if actions { 2 } else { 1 },
        "{}",
        report.to_text()
    );
    let subjects: std::collections::BTreeSet<_> = findings.iter().map(|f| &f.subject).collect();
    assert_eq!(subjects.len(), findings.len());
    for finding in findings {
        let unique =
            finding.expected.contains("unique feature") && !parents && !collections && !actions;
        for location in finding.primary.iter().chain(&finding.related) {
            assert_eq!(location.unique, unique);
            assert_owned(&report, location);
        }
        assert_subject_qualification(&finding.subject, unique);
    }
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == "checkpoint.hint.fields"
                && f.kind == DiagnosticKind::Violation
                && f.expected == "one embedded action")
            .count(),
        if actions { factor } else { 0 },
        "{}",
        report.to_text()
    );
}

#[rstest]
fn absent_optional_hint_and_populations_remain_legal(
    #[values(false, true)] hint: bool,
    #[values(false, true)] empty_collections: bool,
) {
    // GIVEN: optional hint populations may be absent or explicitly empty.
    let table = table();
    if hint {
        let mut v2 = json!({"path":ROOT,"sizeInBytes":fs::metadata(
            table.path().join("_delta_log").join(ROOT)).unwrap().len()});
        if empty_collections {
            v2["nonFileActions"] = json!([]);
            v2["sidecarFiles"] = json!([]);
        }
        fs::write(
            table.path().join("_delta_log/_last_checkpoint"),
            json!({"version":0,"size":3,"v2Checkpoint":v2}).to_string(),
        )
        .unwrap();
    }
    // WHEN: inspection runs with warning promotion disabled.
    let report = inspect(&table);
    // THEN: optional omissions cannot add violations or block supported checkpoint checking.
    assert!(report.is_success(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

fn write_parquet(path: &std::path::Path, bytes: &[u8]) {
    let schema: delta_kernel::arrow::datatypes::Schema =
        delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
    let schema = Arc::new(schema);
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(bytes))
        .unwrap();
    let mut writer = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
}

fn assert_subject_qualification(subject: &lint::Subject, unique: bool) {
    match subject {
        lint::Subject::Occurrence(evidence)
        | lint::Subject::ActionField {
            action: evidence, ..
        } => assert_eq!(evidence.origin.unique, unique),
        lint::Subject::Relation { left, right } => {
            assert_eq!(left.origin.unique, unique);
            assert_eq!(right.origin.unique, unique);
        }
        _ => panic!("source finding must retain its original evidence identity"),
    }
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

fn table() -> TempDir {
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let actions = format!(
        "{}\n{}\n",
        json!({"protocol":protocol()}),
        json!({"metaData":metadata()})
    );
    fs::write(log.join("00000000000000000000.json"), &actions).unwrap();
    fs::write(
        log.join(ROOT),
        format!("{}\n{actions}", json!({"checkpointMetadata":{"version":0}})),
    )
    .unwrap();
    table
}

fn write_hint(table: &TempDir, action: Value) {
    let log = table.path().join("_delta_log");
    fs::write(
        log.join("_last_checkpoint"),
        json!({
            "version":0,"size":3,"v2Checkpoint":{
                "path":ROOT,"sizeInBytes":fs::metadata(log.join(ROOT)).unwrap().len(),
                "nonFileActions":[action]
            }
        })
        .to_string(),
    )
    .unwrap();
}

fn inspect(table: &TempDir) -> Report {
    lint::inspect_local(
        table.path().to_str().unwrap(),
        0,
        &Config {
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap_or_else(|failure| failure.partial_report().clone())
}

fn assert_owned(report: &Report, location: &lint::Location) {
    let source = report
        .sources()
        .iter()
        .find(|source| source.id == location.source)
        .expect("every original location must resolve to owned source bytes");
    assert!(!source.bytes.is_empty());
    let path = url::Url::parse(&location.source.source)
        .unwrap()
        .to_file_path()
        .unwrap();
    assert_eq!(source.bytes, fs::read(path).unwrap());
    if let Some(span) = &location.span {
        assert!(span.start <= span.end && span.end <= source.bytes.len());
    }
}
