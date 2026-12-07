pub mod common;

use std::fs;
use std::io::Cursor;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use delta_kernel::arrow::json::{ReaderBuilder, reader::infer_json_schema};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use tempfile::tempdir;

#[rstest]
#[case::inline(false, false)]
#[case::mixed(true, true)]
fn v2_checkpoint_rejects_mixed_file_layout(#[case] sidecar: bool, #[case] invalid: bool) {
    // GIVEN: an original V2 JSON root with inline file actions and optional sidecar references.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let mut root = concat!(
        "{\"checkpointMetadata\":{\"version\":0}}\n",
        "{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":10,",
        "\"modificationTime\":0,\"dataChange\":false}}\n"
    )
    .to_string();
    if sidecar {
        root.push_str(
            "{\"sidecar\":{\"path\":\"part.parquet\",\"sizeInBytes\":1,\"modificationTime\":0}}\n",
        );
    }
    fs::write(
        log.join("00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        root,
    )
    .unwrap();
    // WHEN: the real public local acquisition path inspects the selected version.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default())
        .unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: layout is checked independently of missing P&M or an unavailable referenced sidecar.
    assert_eq!(
        report.findings().iter().any(|finding| {
            finding.rule == "checkpoint.layout" && finding.kind == DiagnosticKind::Violation
        }),
        invalid,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::missing_path(r#"{"add":{"size":1,"modificationTime":0,"dataChange":false}}"#, true)]
#[case::wrong_size(
    r#"{"add":{"path":"a","size":1.5,"modificationTime":0,"dataChange":false}}"#,
    true
)]
#[case::wrong_declared_parent(r#"{"add":null}"#, true)]
fn parquet_checkpoint_checks_original_field_shapes(#[case] row: &str, #[case] invalid: bool) {
    // GIVEN: a Parquet checkpoint made from the original inferred action declaration.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    write_checkpoint_parquet(
        &log.join("00000000000000000000.checkpoint.parquet"),
        row.as_bytes(),
    );
    // WHEN: acquisition decodes the entire original file without expected-schema projection.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: shape contradictions have binary origins and never invented JSON spans.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "checkpoint.schema" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(!findings.is_empty(), invalid, "{}", report.to_text());
    for finding in findings {
        let primary = finding.primary.as_ref().unwrap();
        assert!(primary.source.source.ends_with(".parquet"));
        assert_eq!(primary.source.first_line, 0);
        assert!(primary.span.is_none());
    }
}

fn write_checkpoint_parquet(path: &std::path::Path, json: &[u8]) {
    let (schema, _) = infer_json_schema(Cursor::new(json), None).unwrap();
    let schema = Arc::new(schema);
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(json))
        .unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
}

#[rstest]
#[case::valid_inline("", "checkpoint.cardinality", false)]
#[case::double_header(
    "{\"checkpointMetadata\":{\"version\":0}}\n",
    "checkpoint.cardinality",
    true
)]
#[case::wrong_version(
    "{\"checkpointMetadata\":{\"version\":1}}\n",
    "checkpoint.version",
    true
)]
#[case::provenance("{\"commitInfo\":{}}\n", "checkpoint.fields", true)]
#[case::tombstone(
    "{\"domainMetadata\":{\"domain\":\"x\",\"configuration\":\"{}\",\"removed\":true}}\n",
    "checkpoint.fields",
    true
)]
#[case::empty_row("{}\n", "checkpoint.actions", true)]
#[case::null_row("{\"add\":null}\n", "checkpoint.actions", true)]
#[case::null_auxiliary(
    "{\"add\":null,\"checkpointMetadata\":{\"version\":0}}\n",
    "checkpoint.actions",
    false
)]
#[case::dual_row(
    "{\"checkpointMetadata\":{\"version\":0},\"sidecar\":{\"path\":\"a\
            .parquet\",\"sizeInBytes\":1,\"modificationTime\":0}}\n",
    "checkpoint.actions",
    true
)]
fn checkpoint_root_checks_all_action_rows(
    #[values(false, true)] parquet: bool,
    #[case] extra: &str,
    #[case] rule: &str,
    #[case] invalid: bool,
) {
    // GIVEN: a complete root, including rows after the normal metadata population.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let metadata = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .filter(|line| !line.contains("commitInfo"))
        .collect::<Vec<_>>()
        .join("\n");
    let root = format!("{{\"checkpointMetadata\":{{\"version\":0}}}}\n{metadata}\n{extra}");
    let path = log.join(if parquet {
        "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.parquet"
    } else {
        "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"
    });
    if parquet {
        write_canonical_checkpoint(&path, root.as_bytes());
    } else {
        fs::write(path, root).unwrap();
    }
    // WHEN: the public local API inspects original bytes using the same artifact preparation.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default())
        .unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: format-independent cardinality, fields, version and envelope checks retain violations.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == rule && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
}

fn write_canonical_checkpoint(path: &std::path::Path, json: &[u8]) {
    let schema: delta_kernel::arrow::datatypes::Schema =
        delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
    let mut names = std::collections::BTreeSet::new();
    for line in json.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let value: serde_json::Value = serde_json::from_slice(line).unwrap();
        if let Some(fields) = value.as_object() {
            names.extend(fields.keys().cloned());
        }
    }
    let indices = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| names.contains(f.name()))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let schema = Arc::new(schema.project(&indices).unwrap());
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(json))
        .unwrap();
    let mut writer = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
}

#[rstest]
#[case::valid_add("add", false)]
#[case::forbidden_protocol("protocol", true)]
#[case::forbidden_metadata("metaData", true)]
#[case::forbidden_transaction("txn", true)]
fn referenced_sidecars_check_every_original_payload(#[case] action: &str, #[case] invalid: bool) {
    // GIVEN: the root references two actual sidecars; only the second can contain forbidden state.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir_all(log.join("_sidecars")).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let add = "{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":\
            10,\"modificationTime\":0,\"dataChange\":false}}\n";
    write_canonical_checkpoint(&log.join("_sidecars/one.parquet"), add.as_bytes());
    let second = match action {
        "protocol" => "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n".to_owned(),
        "metaData" => std::str::from_utf8(common::VALID_COMMIT)
            .unwrap()
            .lines()
            .nth(1)
            .unwrap()
            .to_owned(),
        "txn" => "{\"txn\":{\"appId\":\"a\",\"version\":1}}\n".to_owned(),
        _ => add.replace("a.parquet", "b.parquet"),
    };
    write_canonical_checkpoint(&log.join("_sidecars/two.parquet"), second.as_bytes());
    let root = checkpoint_metadata_rows();
    let mut root = format!("{{\"checkpointMetadata\":{{\"version\":0}}}}\n{root}\n");
    for name in ["one.parquet", "two.parquet"] {
        let size = fs::metadata(log.join("_sidecars").join(name))
            .unwrap()
            .len();
        root.push_str(&format!(
            "{{\"sidecar\":{{\"path\":\"{name}\",\"sizeInBytes\":{size},\"modi\
            ficationTime\":0}}}}\n"
        ));
    }
    fs::write(
        log.join("00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        root,
    )
    .unwrap();
    // WHEN: public inspection follows every reference and decodes its complete original population.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the second sidecar's prohibited action is retained with its original binary location.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.sidecar" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with("two.parquet") && s.bytes.starts_with(b"PAR1"))
    );
    if invalid {
        assert!(report.findings().iter().any(|f| {
            f.rule == "checkpoint.sidecar"
                && f.primary
                    .as_ref()
                    .is_some_and(|p| p.source.source.ends_with("two.parquet") && p.span.is_none())
        }));
    }
}

fn checkpoint_metadata_rows() -> String {
    std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .filter(|line| !line.contains("commitInfo"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[rstest]
#[case::complete(false, false)]
#[case::incomplete(true, false)]
#[case::duplicate_singleton(false, true)]
fn multipart_checkpoint_counts_whole_instances(#[case] missing: bool, #[case] duplicate: bool) {
    // GIVEN: independent multipart roots whose P&M are split between distinct original files.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let rows = checkpoint_metadata_rows();
    let rows: Vec<_> = rows.lines().collect();
    let first = if duplicate {
        format!("{}\n{}", rows[0], rows[0])
    } else {
        rows[0].into()
    };
    write_canonical_checkpoint(
        &log.join("00000000000000000000.checkpoint.0000000001.0000000002.parquet"),
        first.as_bytes(),
    );
    if !missing {
        write_canonical_checkpoint(
            &log.join("00000000000000000000.checkpoint.0000000002.0000000002.parquet"),
            rows[1].as_bytes(),
        );
    }
    // WHEN: the checker groups by version AND advertised part count, without mixing instances.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: duplicate singleton actions violate; incomplete attempts block absence conclusions.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.cardinality" && f.kind == DiagnosticKind::Violation),
        duplicate,
        "{}",
        report.to_text()
    );
    if missing {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.cardinality" && f.kind == DiagnosticKind::Blocked)
        );
    }
}

#[rstest]
#[case::temporary("00000000000000000000.checkpoint.parquet.tmp")]
#[case::unknown_future("00000000000000000000.checkpoint.uuid.future")]
#[case::short_uuid("00000000000000000000.checkpoint.short.json")]
fn unrelated_checkpoint_named_files_are_not_decoded(#[case] filename: &str) {
    // GIVEN: temporary or future bytes use an unsupported checkpoint-like filename.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join(filename), b"temporary unrelated bytes").unwrap();
    // WHEN: real acquisition classifies directory entries before any metadata decoding.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: unsupported names neither acquire fake checkpoint state nor produce content violations.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule.starts_with("checkpoint.")),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with(filename))
    );
}

#[rstest]
#[case::raw(false, false)]
#[case::local_no_promotion(true, false)]
#[case::local_promoted(true, true)]
fn whole_crc_absence_advice_requires_directory_evidence(
    #[case] local: bool,
    #[case] promote: bool,
) {
    // GIVEN: selected version zero has no CRC object, with optional storage evidence.
    let config = Config {
        warnings_as_errors: promote,
        ..Config::default()
    };
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    // WHEN: the caller supplies raw commits or asks the real local directory API to inspect.
    let report = if local {
        lint::inspect_local(table.path().to_str().unwrap(), 0, &config).unwrap()
    } else {
        lint::inspect_commits(&[lint::RawCommit::new(0, common::VALID_COMMIT)], 0, &config).unwrap()
    };
    // THEN: selected-target advice uses the global warning promotion.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "crc.optional")
        .collect();
    assert_eq!(findings.len(), usize::from(local), "{}", report.to_text());
    for finding in findings {
        assert_eq!(finding.kind, DiagnosticKind::Advice);
        assert_eq!(
            finding.severity,
            if promote {
                lint::Severity::Error
            } else {
                lint::Severity::Warning
            }
        );
    }
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.optional" && f.kind == DiagnosticKind::Blocked)
    );
    assert_eq!(
        report.is_success(),
        !local || !promote,
        "{}",
        report.to_text()
    );
}

#[test]
fn valid_classic_checkpoint_has_concrete_complete_artifact_coverage() {
    // GIVEN: the exact original P&M state is serialized in a classic checkpoint.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    write_canonical_checkpoint(
        &log.join("00000000000000000000.checkpoint.parquet"),
        checkpoint_metadata_rows().as_bytes(),
    );
    // WHEN: optional warnings remain warnings in the public local inspection.
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        0,
        &Config {
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap();
    // THEN: implemented artifact checks replace the generic unimplemented placeholder.
    assert!(report.is_success(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::bad_footer(b"not a parquet file".as_slice())]
#[case::zero_bytes(b"".as_slice())]
fn malformed_original_parquet_containers_are_located(#[case] bytes: &[u8]) {
    // GIVEN: a recognized classic checkpoint contains the exact malformed original bytes.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(log.join("00000000000000000000.checkpoint.parquet"), bytes).unwrap();
    // WHEN: acquisition uses the standard Parquet decoder rather than a metadata oracle.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: the container error has a binary origin and its original bytes survive in the Report.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Violation)
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with(".parquet") && s.bytes == bytes)
    );
}

#[rstest]
#[case::literal_escape("../escape.parquet", true)]
#[case::encoded_escape("%2e%2e/escape.parquet", true)]
#[case::other_authority("https://example.org/_delta_log/_sidecars/a.parquet", true)]
#[case::wrong_suffix("a.json", true)]
#[case::missing_contained("a.parquet", false)]
fn sidecar_paths_are_checked_before_any_reference_read(#[case] path: &str, #[case] invalid: bool) {
    // GIVEN: a V2 root contains a path whose containment must be resolved before I/O.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let root = format!(
        "{{\"checkpointMetadata\":{{\"version\":0}}}}\n{}\n{{\"sidecar\":{\
            {\"path\":\"{path}\",\"sizeInBytes\":1,\"modificationTime\":0}}}}\
            \n",
        checkpoint_metadata_rows()
    );
    fs::write(
        log.join("00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        root,
    )
    .unwrap();
    // WHEN: the public local API inspects references through declarative byte reads only.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default())
        .unwrap_or_else(|failure| failure.partial_report().clone());
    // THEN: an escaping path violates; an unavailable contained object leaves a localized gap.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.sidecar" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
    if !invalid {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Blocked)
        );
    }
}

#[test]
fn native_action_inputs_explicitly_block_artifact_evidence() {
    // GIVEN: a native Arrow action population supplies no directory listing or original artifacts.
    let config = Config::default();
    // WHEN: the public native entry point finalizes its report.
    let report = lint::inspect_arrow(&[], 0, &config);
    // THEN: new artifact obligations have explicit evidence gaps, never an omitted-phase diagnosis.
    for finding in report
        .findings()
        .iter()
        .filter(|f| f.rule.starts_with("checkpoint.") || f.rule.starts_with("crc."))
    {
        assert_eq!(finding.kind, DiagnosticKind::Blocked);
        assert!(!finding.observed.contains("execution interrupted"));
    }
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "crc.optional" && f.kind == DiagnosticKind::Advice)
    );
}

#[rstest]
fn empty_multipart_member_does_not_invent_missing_state(#[values(false, true)] empty_whole: bool) {
    // GIVEN: footer-only Parquet members are permitted, while a whole checkpoint still needs P&M.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let protocol_schema = Arc::new(delta_kernel::arrow::datatypes::Schema::new(vec![
        delta_kernel::arrow::datatypes::Field::new(
            "protocol",
            delta_kernel::arrow::datatypes::DataType::Struct(
                vec![Arc::new(delta_kernel::arrow::datatypes::Field::new(
                    "minReaderVersion",
                    delta_kernel::arrow::datatypes::DataType::Int32,
                    true,
                ))]
                .into(),
            ),
            true,
        ),
    ]));
    let filename = if empty_whole {
        "00000000000000000000.checkpoint.parquet"
    } else {
        "00000000000000000000.checkpoint.0000000002.0000000002.parquet"
    };
    ArrowWriter::try_new(
        fs::File::create(log.join(filename)).unwrap(),
        protocol_schema,
        None,
    )
    .unwrap()
    .close()
    .unwrap();
    if !empty_whole {
        write_canonical_checkpoint(
            &log.join("00000000000000000000.checkpoint.0000000001.0000000002.parquet"),
            checkpoint_metadata_rows().as_bytes(),
        );
    }
    // WHEN: the actual decoder consumes each member, including the zero-batch one.
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        0,
        &Config {
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap();
    // THEN: only a whole empty instance violates cardinality; empty members remain valid.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.cardinality" && f.kind == DiagnosticKind::Violation),
        empty_whole,
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Violation)
    );
    if !empty_whole {
        assert!(report.is_success(), "{}", report.to_text());
    }
}

#[rstest]
fn present_page_crc_is_verified(#[values(false, true)] corrupt_crc: bool) {
    // GIVEN: a real uncompressed Parquet page, optionally carrying a deliberately incorrect CRC.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let file = log.join("00000000000000000000.checkpoint.parquet");
    let schema = Arc::new(delta_kernel::arrow::datatypes::Schema::new(vec![
        delta_kernel::arrow::datatypes::Field::new(
            "futureAction",
            delta_kernel::arrow::datatypes::DataType::Int64,
            false,
        ),
    ]));
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&file).unwrap(),
        schema.clone(),
        Some(properties),
    )
    .unwrap();
    let batch = delta_kernel::arrow::array::RecordBatch::try_new(
        schema,
        vec![Arc::new(delta_kernel::arrow::array::Int64Array::from(
            vec![123_i64],
        ))],
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    if corrupt_crc {
        insert_bad_page_crc(&file);
    }
    // WHEN: the public checker reads all original checkpoint columns with parquet-rs CRC enabled.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: a present wrong checksum is reported; absence of the optional checksum is legal.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.container"
                && f.kind == DiagnosticKind::Violation
                && f.observed.contains("CRC checksum mismatch")),
        corrupt_crc,
        "{}",
        report.to_text()
    );
}

fn insert_bad_page_crc(path: &std::path::Path) {
    let original = fs::read(path).unwrap();
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(&original),
    )
    .unwrap();
    let metadata = builder.metadata();
    let group = metadata.row_group(0);
    let column = group.column(0);
    let mut position = column.data_page_offset() as usize;
    // The fixture writer emits three initial compact-Thrift i32 fields before the V1 page header.
    for _ in 0..3 {
        assert_eq!(original[position], 0x15);
        position += 1;
        while original[position] & 0x80 != 0 {
            position += 1;
        }
        position += 1;
    }
    assert_eq!(original[position], 0x2c);
    let footer_length = u32::from_le_bytes(
        original[original.len() - 8..original.len() - 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let footer_start = original.len() - footer_length - 8;
    let mut patched = original[..position].to_vec();
    patched.extend_from_slice(&[0x15, 0, 0x1c]);
    patched.extend_from_slice(&original[position + 1..footer_start]);
    let column = column
        .clone()
        .into_builder()
        .set_total_compressed_size(column.compressed_size() + 2)
        .set_total_uncompressed_size(column.uncompressed_size() + 2)
        .build()
        .unwrap();
    let group = group
        .clone()
        .into_builder()
        .set_column_metadata(vec![column])
        .build()
        .unwrap();
    let metadata = parquet::file::metadata::ParquetMetaData::new(
        metadata.file_metadata().clone(),
        vec![group],
    );
    parquet::file::metadata::ParquetMetaDataWriter::new(&mut patched, &metadata)
        .finish()
        .unwrap();
    fs::write(path, patched).unwrap();
}

#[rstest]
#[case::classic_v1(false, false, false)]
#[case::classic_named_v2_without_support(true, false, true)]
#[case::classic_named_v2_with_support(true, true, false)]
fn checkpoint_format_uses_its_own_protocol(
    #[case] v2: bool,
    #[case] support: bool,
    #[case] invalid: bool,
) {
    // GIVEN: a classic filename may contain V1 or V2; its own protocol determines eligibility.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let metadata = checkpoint_metadata_rows();
    let metadata = if support {
        metadata.replace(
            "{\"minReaderVersion\":1,\"minWriterVersion\":2}",
            "{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\"\
            :[\"v2Checkpoint\"],\"writerFeatures\":[\"v2Checkpoint\"]}",
        )
    } else {
        metadata
    };
    fs::write(
        log.join("00000000000000000000.json"),
        format!("{metadata}\n{{\"commitInfo\":{{}}}}\n"),
    )
    .unwrap();
    let root = if v2 {
        format!("{{\"checkpointMetadata\":{{\"version\":0}}}}\n{metadata}\n")
    } else {
        metadata
    };
    write_canonical_checkpoint(
        &log.join("00000000000000000000.checkpoint.parquet"),
        root.as_bytes(),
    );
    // WHEN: the public checker classifies actual contents rather than trusting the classic name.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: V2 requires its protocol support; a V1 root has no invented V2 obligation.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.protocol" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::matching("numOfAddFiles", "0", false)]
#[case::wrong_add_count("numOfAddFiles", "1", true)]
#[case::wrong_sidecar_count("sidecarNumActions", "1", true)]
#[case::wrong_sidecar_bytes("sidecarSizeInBytes", "1", true)]
#[case::negative("numOfAddFiles", "-1", true)]
#[case::malformed("numOfAddFiles", "oops", true)]
fn checkpoint_header_tags_are_independent_claims(
    #[case] key: &str,
    #[case] value: &str,
    #[case] invalid: bool,
) {
    // GIVEN: a V2 header advertises a count or byte total for an otherwise empty file population.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let header = serde_json::json!({"checkpointMetadata":{"version":0,"tags":{key:value}}});
    fs::write(
        log.join("00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        format!("{header}\n{}\n", checkpoint_metadata_rows()),
    )
    .unwrap();
    // WHEN: the public checker measures original checkpoint populations independently.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: no hint, checksum, or tag can prove its own aggregate value.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.fields" && f.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
}

#[derive(Clone, Copy)]
enum CheckpointFault {
    Execution,
    Shape,
    Empty,
    Stream,
    Trailing,
    Extra,
}

struct CheckpointIo(CheckpointFault);

impl delta_kernel::plans::PlanExecutor for CheckpointIo {
    fn capabilities(&self) -> delta_kernel::plans::PlanExecutorCapabilities {
        delta_kernel::plans::PlanExecutorCapabilities::RawReadOnly
    }
    fn execute_op(
        &self,
        operation: delta_kernel::plans::Operation,
    ) -> delta_kernel::KernelResult<delta_kernel::plans::PlanResult> {
        match operation {
            delta_kernel::plans::Operation::IoOperation(
                delta_kernel::plans::IoOperation::FileListing { url, .. },
            ) => {
                let entries = [
                    "00000000000000000000.json",
                    "00000000000000000000.checkpoint.parquet",
                    "_last_checkpoint",
                ]
                .into_iter()
                .map(|name| Ok(delta_kernel::FileMeta::new(url.join(name).unwrap(), 0, 0)))
                .collect::<Vec<_>>();
                Ok(delta_kernel::plans::PlanResult::FileMeta(Box::new(
                    entries.into_iter(),
                )))
            }
            delta_kernel::plans::Operation::IoOperation(
                delta_kernel::plans::IoOperation::ReadBytes { files },
            ) => {
                let url = &files[0].0;
                let content: &[u8] = if url.path().ends_with("_last_checkpoint") {
                    b"{\"version\":true,\"size\":0}"
                } else {
                    common::VALID_COMMIT
                };
                if url.path().ends_with(".checkpoint.parquet") {
                    let error =
                        || delta_kernel::KernelError::generic("metadata object read failed");
                    let stream = match self.0 {
                        CheckpointFault::Execution => return Err(error()),
                        CheckpointFault::Shape => return Ok(delta_kernel::plans::PlanResult::Unit),
                        CheckpointFault::Empty => vec![],
                        CheckpointFault::Stream => vec![Err(error())],
                        CheckpointFault::Trailing => {
                            vec![Ok(bytes::Bytes::from_static(b"not parquet")), Err(error())]
                        }
                        CheckpointFault::Extra => vec![
                            Ok(bytes::Bytes::from_static(b"not parquet")),
                            Ok(bytes::Bytes::from_static(b"extra")),
                        ],
                    };
                    return Ok(delta_kernel::plans::PlanResult::Bytes(Box::new(
                        stream.into_iter(),
                    )));
                }
                Ok(delta_kernel::plans::PlanResult::Bytes(Box::new(
                    vec![Ok(bytes::Bytes::copy_from_slice(content))].into_iter(),
                )))
            }
            other => panic!("unexpected operation {other:?}"),
        }
    }
}

#[rstest]
#[case::execution(CheckpointFault::Execution)]
#[case::wrong_shape(CheckpointFault::Shape)]
#[case::empty(CheckpointFault::Empty)]
#[case::lazy_failure(CheckpointFault::Stream)]
#[case::late_failure(CheckpointFault::Trailing)]
#[case::extra_result(CheckpointFault::Extra)]
fn artifact_io_failures_are_operational_and_retain_independent_findings(
    #[case] fault: CheckpointFault,
) {
    // GIVEN: an artifact read fails while another original hint is readable and malformed.
    let engine =
        delta_kernel::engine::plans::PlanBasedEngine::new(None, Arc::new(CheckpointIo(fault)));
    // WHEN: public table inspection consumes all acquisition results.
    let failure = lint::inspect_table(
        &engine,
        &url::Url::parse("memory:///table/").unwrap(),
        0,
        &Config::default(),
    )
    .unwrap_err();
    // THEN: operational failure retains independent findings and bytes read before failure.
    let report = failure.partial_report();
    assert_eq!(report.exit_code(), 2);
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.hint.fields" && f.kind == DiagnosticKind::Violation)
    );
    if matches!(fault, CheckpointFault::Trailing | CheckpointFault::Extra) {
        assert!(report.sources().iter().any(|s| s.bytes == b"not parquet"));
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Violation)
        );
    }
}

#[rstest]
#[case::checkpoint_container("{\"checkpoint\":[{\"checkpointMetadata\":{\"version\":0}}]}\n")]
#[case::content_root("{\"contentRoot\":{\"path\":\"unused\"}}\n")]
#[case::adaptive_protocol(
    "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"re\
            aderFeatures\":[],\"writerFeatures\":[\"adaptiveMetadata-preview\
            \"]}}\n"
)]
fn observed_amt_discriminators_keep_classic_semantics_out_of_scope(#[case] root: &str) {
    // GIVEN: original checkpoint bytes identify the explicitly excluded AMT format.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    fs::write(
        log.join(
            "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789\
            abc.json",
        ),
        root,
    )
    .unwrap();
    // WHEN: public acquisition observes the discriminator without interpreting AMT requirements.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: V1/V2 cardinality and layout are explicitly blocked rather than falsely contradicted.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule.starts_with("checkpoint.") && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.cardinality" && f.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn missing_checkpoint_member_owns_its_actual_container_source() {
    // GIVEN: independent history has a live add absent from the original checkpoint root.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut commit = common::VALID_COMMIT.to_vec();
    commit.extend_from_slice(
        concat!(
            "{\"add\":{\"path\":\"missing.parquet\",\"partitionValues\":{},",
            "\"size\":10,\"modificationTime\":0,\"dataChange\":true}}\n"
        )
        .as_bytes(),
    );
    fs::write(log.join("00000000000000000000.json"), commit).unwrap();
    let root = format!(
        "{{\"checkpointMetadata\":{{\"version\":0}}}}\n{}\n",
        checkpoint_metadata_rows()
    );
    fs::write(
        log.join(
            "00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789\
            abc.json",
        ),
        &root,
    )
    .unwrap();
    // WHEN: the public state comparison anchors the omission to the actual containing artifact.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    let missing = report
        .findings()
        .iter()
        .find(|f| f.rule == "checkpoint.state.adds" && f.kind == DiagnosticKind::Violation)
        .expect("missing live add violation");
    // THEN: the exact primary SourceId owns unchanged original bytes, with no fabricated JSON span.
    let primary = missing.primary.as_ref().unwrap();
    assert_eq!(primary.source.first_line, 0);
    assert!(primary.span.is_none());
    let source = report
        .sources()
        .iter()
        .find(|s| s.id == primary.source)
        .expect("exact container SourceId must own its original bytes");
    assert_eq!(source.bytes, root.as_bytes());
}

#[test]
fn external_parquet_column_chunks_are_a_capability_gap() {
    // GIVEN: an original footer references an external column object outside this slice's reader.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let path = log.join("00000000000000000000.checkpoint.parquet");
    write_canonical_checkpoint(&path, checkpoint_metadata_rows().as_bytes());
    let original = fs::read(&path).unwrap();
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(&original),
    )
    .unwrap();
    let metadata = builder.metadata();
    let group = metadata.row_group(0);
    let mut columns = group.columns().to_vec();
    columns[0] = columns[0]
        .clone()
        .into_builder()
        .set_file_path("external.parquet".into())
        .build()
        .unwrap();
    let group = group
        .clone()
        .into_builder()
        .set_column_metadata(columns)
        .build()
        .unwrap();
    let modified = parquet::file::metadata::ParquetMetaData::new(
        metadata.file_metadata().clone(),
        vec![group],
    );
    let footer = u32::from_le_bytes(
        original[original.len() - 8..original.len() - 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let mut bytes = original[..original.len() - footer - 8].to_vec();
    parquet::file::metadata::ParquetMetaDataWriter::new(&mut bytes, &modified)
        .finish()
        .unwrap();
    fs::write(path, bytes).unwrap();
    // WHEN: inspection stays within original metadata-object reads.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    // THEN: unsupported external access never becomes a fabricated signed-count violation.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.container" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[cfg(unix)]
#[test]
fn artifact_read_causes_precede_checkpoint_population_causes() {
    // GIVEN: original commits are readable while the listed checkpoint cannot be acquired.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    let checkpoint = log.join("00000000000000000000.checkpoint.parquet");
    fs::write(&checkpoint, b"unreadable original checkpoint").unwrap();
    fs::set_permissions(&checkpoint, fs::Permissions::from_mode(0o0)).unwrap();

    // WHEN: acquisition returns an operational failure with a usable partial report.
    let failure =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap_err();
    let report = failure.partial_report();

    // THEN: artifact evidence keeps its original cause IDs before dependent checkpoint checks.
    let cause = |rule: &str| {
        &report
            .findings()
            .iter()
            .find(|finding| {
                finding.rule == rule
                    && finding.kind == DiagnosticKind::Blocked
                    && (rule != "checkpoint.container"
                        || finding.observed
                            == "checkpoint instance or action population is incomplete")
            })
            .unwrap()
            .causes[0]
    };
    assert_eq!(cause("LOG.ARTIFACT"), "fact:0:0", "{}", report.to_text());
    assert_eq!(
        cause("checkpoint.container"),
        "fact:0:2",
        "{}",
        report.to_text()
    );
    let serialized: serde_json::Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    assert_eq!(serialized["causes"][1]["id"], "fact:0:1");
    assert_eq!(
        serialized["causes"][2]["message"],
        "checkpoint instance or action population is incomplete"
    );
}
