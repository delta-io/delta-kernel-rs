use super::*;
use crate::CASES;

#[test]
#[ignore = "explicit proposal output only; never changes checked-in archives"]
fn propose_expectations() {
    let output = std::env::var_os("GOLDEN_PROPOSALS")
        .expect("set GOLDEN_PROPOSALS to an unpacked scratch directory");
    let output = Path::new(&output);
    assert!(
        !output.starts_with(corpus()),
        "proposals must be outside the corpus"
    );
    for (fixture, case) in CASES {
        let (_temp, directory) = unpack(&corpus(), fixture).unwrap();
        let config: Case =
            read_json(&output.join(fixture).join(format!("cases/{case}.json"))).unwrap();
        let root = directory.join("delta");
        let report =
            match lint::inspect_local(root.to_str().unwrap(), config.version, &config.config) {
                Ok(report) => report,
                Err(failure) => failure.partial_report().clone(),
            };
        assert_eq!(
            report.exit_code(),
            config.expected_exit,
            "{fixture}/{case}: independent expected exit differs"
        );
        let url = Url::from_directory_path(root).unwrap();
        let (semantic, stdout, stderr) = expectations(&report, &config.format, url.as_str());
        let expected = output.join(fixture).join("expected");
        fs::create_dir_all(&expected).unwrap();
        fs::write(
            expected.join(format!("{case}.report.json")),
            format!("{}\n", serde_json::to_string_pretty(&semantic).unwrap()),
        )
        .unwrap();
        fs::write(expected.join(format!("{case}.stdout")), stdout).unwrap();
        fs::write(expected.join(format!("{case}.stderr")), stderr).unwrap();
    }
}

#[test]
fn manifest_cannot_be_a_second_case_registry() {
    // GIVEN: an otherwise unchanged archive with an additional bundled case list.
    let parent = copied_corpus();
    let path = parent.path().join("writer-basic.tar.zst");
    let mut entries = archive_entries(&path, "writer-basic")
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    let (_, manifest) = entries
        .iter_mut()
        .find(|(name, _)| name == "manifest.json")
        .unwrap();
    let mut value: Value = serde_json::from_slice(manifest).unwrap();
    value["cases"] = json!(["bounded-valid"]);
    *manifest = serde_json::to_vec(&value).unwrap();
    write_entries(&path, &entries);
    // WHEN: registration validation checks the archive against its external inventory.
    let result = validate_in(parent.path(), CASES);
    // THEN: the bundled competing authority is a fixture error.
    assert!(result.is_err());
}

fn copied_corpus() -> TempDir {
    let parent = tempfile::tempdir().unwrap();
    for entry in fs::read_dir(corpus()).unwrap() {
        let path = entry.unwrap().path();
        if path.to_str().unwrap().ends_with(".tar.zst") {
            fs::copy(&path, parent.path().join(path.file_name().unwrap())).unwrap();
        }
    }
    parent
}

fn write_entries(path: &Path, entries: &[(String, Vec<u8>)]) {
    let compressed = zstd::Encoder::new(File::create(path).unwrap(), 3).unwrap();
    let mut archive = tar::Builder::new(compressed);
    for (name, bytes) in entries {
        let mut header = tar::Header::new_ustar();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_mtime(1_700_000_000);
        header.set_cksum();
        archive
            .append_data(
                &mut header,
                format!("writer-basic/{name}"),
                bytes.as_slice(),
            )
            .unwrap();
    }
    archive.into_inner().unwrap().finish().unwrap();
}

#[rstest::rstest]
#[case::duplicate_registration("duplicate-registration")]
#[case::unregistered_case("unregistered-case")]
#[case::missing_archive("missing-archive")]
#[case::unreferenced_archive("unreferenced-archive")]
#[case::duplicate_entry("duplicate-entry")]
#[case::duplicate_config("duplicate-config")]
#[case::duplicate_expectation("duplicate-expectation")]
#[case::missing_config("missing-config")]
#[case::missing_stdout("missing-stdout")]
#[case::missing_stderr("missing-stderr")]
#[case::missing_semantics("missing-semantics")]
#[case::orphan_config("orphan-config")]
#[case::orphan_expectation("orphan-expectation")]
#[case::mutated_evidence("mutated-evidence")]
#[case::missing_evidence("missing-evidence")]
#[case::invalid_mtime("invalid-mtime")]
fn inconsistent_archives_are_fixture_errors(#[case] defect: &str) {
    // GIVEN: an otherwise complete registered corpus with exactly one fixture defect.
    let parent = copied_corpus();
    let mut registrations = CASES.to_vec();
    let archive = parent.path().join("writer-basic.tar.zst");
    let mut entries = archive_entries(&archive, "writer-basic")
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    match defect {
        "duplicate-registration" => registrations.push(registrations[0]),
        "unregistered-case" => {
            registrations.remove(0);
        }
        "missing-archive" => fs::remove_file(&archive).unwrap(),
        "unreferenced-archive" => {
            fs::copy(&archive, parent.path().join("unknown.tar.zst")).unwrap();
        }
        "duplicate-entry" | "duplicate-config" | "duplicate-expectation" => {
            let name = match defect {
                "duplicate-config" => "cases/bounded-valid.json",
                "duplicate-expectation" => "expected/bounded-valid.stdout",
                _ => "delta/_delta_log/00000000000000000000.json",
            };
            entries.push(
                entries
                    .iter()
                    .find(|(entry, _)| entry == name)
                    .unwrap()
                    .clone(),
            );
        }
        "missing-config" | "missing-stdout" | "missing-stderr" | "missing-semantics" => {
            let name = match defect {
                "missing-config" => "cases/bounded-valid.json",
                "missing-stdout" => "expected/bounded-valid.stdout",
                "missing-stderr" => "expected/bounded-valid.stderr",
                _ => "expected/bounded-valid.report.json",
            };
            entries.retain(|(entry, _)| entry != name);
        }
        "orphan-config" => entries.push(("cases/unregistered.json".into(), b"{}".to_vec())),
        "orphan-expectation" => entries.push(("expected/unregistered.stderr".into(), Vec::new())),
        "mutated-evidence" => entries
            .iter_mut()
            .find(|(name, _)| name.starts_with("delta/"))
            .unwrap()
            .1
            .push(b' '),
        "missing-evidence" => {
            entries.retain(|(name, _)| name != "delta/_delta_log/00000000000000000000.json")
        }
        "invalid-mtime" => {
            let (_, bytes) = entries
                .iter_mut()
                .find(|(name, _)| name == "manifest.json")
                .unwrap();
            let mut manifest: Value = serde_json::from_slice(bytes).unwrap();
            manifest["files"]["delta/_delta_log/00000000000000000000.json"]["mtime_ns"] =
                json!("unknown");
            *bytes = serde_json::to_vec(&manifest).unwrap();
        }
        _ => unreachable!(),
    }
    if !matches!(defect, "missing-archive" | "unreferenced-archive") {
        write_entries(&archive, &entries);
    }
    // WHEN: the exact registration and bundle contract is checked before inspection.
    let result = validate_in(parent.path(), &registrations);
    // THEN: missing and duplicate files remain fixture errors, never empty expectations or waivers.
    assert!(result.is_err(), "accepted {defect}");
}

#[rstest::rstest]
#[case::duplicate_finding("duplicate")]
#[case::missing_finding("missing")]
#[case::unexpected_finding("unexpected")]
#[case::severity("severity")]
#[case::evidence_bytes("evidence")]
#[case::identifier("identifier")]
#[case::coverage("coverage")]
#[case::completeness("complete")]
fn semantic_comparison_rejects_changed_meaning_and_multiplicity(#[case] change: &str) {
    // GIVEN: literal reviewed semantics for the ambiguous malformed evidence case.
    let (_temp, directory) = unpack(&corpus(), "raw-fidelity").unwrap();
    let expected: Value = read_json(&directory.join("expected/original.report.json")).unwrap();
    let mut actual = expected.clone();
    match change {
        "duplicate" | "unexpected" => {
            let mut finding = actual["report"]["findings"][0].clone();
            if change == "unexpected" {
                finding["rule"] = json!("unexpected.rule");
            }
            actual["report"]["findings"]
                .as_array_mut()
                .unwrap()
                .push(finding);
        }
        "missing" => {
            actual["report"]["findings"]
                .as_array_mut()
                .unwrap()
                .remove(0);
        }
        "severity" => actual["report"]["findings"][0]["severity"] = json!("warning"),
        "evidence" => actual["report"]["sources"][0]["bytes"][0] = json!(0),
        "identifier" => actual["report"]["causes"][0]["id"] = json!("different-identity"),
        "coverage" => {
            let closed = actual["report"]["coverage"][0]["enumeration_closed"]
                .as_bool()
                .unwrap();
            actual["report"]["coverage"][0]["enumeration_closed"] = json!(!closed);
        }
        "complete" => actual["complete"] = json!(true),
        _ => unreachable!(),
    }
    // WHEN: semantics are compared as diagnostic multisets and exact remaining report data.
    assert_ne!(actual, expected, "fixture mutation must change {change}");
    let comparison = std::panic::catch_unwind(|| assert_semantics(&expected, &actual));
    // THEN: no contradictory, missing, duplicate, or unexpectedly incomplete result is accepted.
    assert!(comparison.is_err(), "accepted {change}");
}

#[test]
fn diagnostic_order_is_not_part_of_the_semantic_multiset() {
    let (_temp, directory) = unpack(&corpus(), "raw-fidelity").unwrap();
    let expected: Value = read_json(&directory.join("expected/original.report.json")).unwrap();
    let mut reordered = expected.clone();
    reordered["report"]["findings"]
        .as_array_mut()
        .unwrap()
        .reverse();
    assert_semantics(&expected, &reordered);
}

#[test]
fn normalization_changes_only_schema_locations_and_keeps_printed_layout() {
    // GIVEN: the same temporary path appears as a location, identifier, value, and original bytes.
    let root = "file:///tmp/environment/table/";
    let bytes = format!(
        r#"{{
  "primary": {{"source": {{"version": 0, "source": "{root}log", "byte_offset": 0}}}},
  "causes": [{{"id": "{root}id", "origins": []}}],
  "observed": "{root}value",
  "subject": {{"kind": "action_field", "name": {{
    "action": {{"origin": {{"source": {{"source": "{root}anchor", "byte_offset": 0}}}}}},
    "path": [{{"kind": "key", "value": "{root}literal"}}]
  }}}},
  "sources": [{{"bytes": {:?}}}]
}}
"#,
        root.as_bytes()
    );
    // WHEN: only report location strings receive the narrow root substitution.
    let normalized = normalize_output(bytes.as_bytes(), "json", root);
    let expected = bytes
        .replacen(
            &format!("\"source\": \"{root}log\""),
            "\"source\": \"<TABLE>/log\"",
            1,
        )
        .replacen(
            &format!("\"source\": \"{root}anchor\""),
            "\"source\": \"<TABLE>/anchor\"",
            1,
        );
    // THEN: whitespace/order, identifiers, diagnostic values, and original evidence stay exact.
    assert_eq!(normalized, expected.as_bytes());
    let text = format!("  --> {root}log:1\n  cause: {root}id\nobserved {root}value\n");
    assert_eq!(
        normalize_output(text.as_bytes(), "text", root),
        text.replacen(&format!("  --> {root}"), "  --> <TABLE>/", 1)
            .as_bytes()
    );
}
