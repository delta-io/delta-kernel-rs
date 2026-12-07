use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use delta_integrity::lint::{self, Config, Report};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use url::Url;

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    version: u64,
    config: Config,
    format: String,
    expected_exit: u8,
    input: String,
    cli: bool,
}

pub(super) fn corpus() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

pub(super) fn run(fixture: &str, case: &str) {
    // GIVEN: one registered case and a byte-preserved table with its required filesystem clocks.
    let (_temp, directory) = unpack(&corpus(), fixture).unwrap();
    let config: Case = read_json(&directory.join(format!("cases/{case}.json"))).unwrap();
    let root = directory.join("delta");
    let url = Url::from_directory_path(&root).unwrap();
    let path = match config.input.as_str() {
        "path" => root.to_str().unwrap(),
        "url" => url.as_str(),
        other => panic!("unknown input: {other}"),
    };

    // WHEN: original archived evidence is acquired once by the production local executor.
    let report = match lint::inspect_local(path, config.version, &config.config) {
        Ok(report) => report,
        Err(failure) => failure.partial_report().clone(),
    };
    let (semantic, stdout, stderr) = expectations(&report, config.format.as_str(), url.as_str());
    let expected = directory.join("expected");

    // THEN: exact reviewed evidence, coverage, output and outcome all agree without waiving gaps.
    let wanted: Value = read_json(&expected.join(format!("{case}.report.json"))).unwrap();
    assert_semantics(&wanted, &semantic);
    assert_eq!(report.exit_code(), config.expected_exit);
    assert_eq!(
        fs::read(expected.join(format!("{case}.stdout"))).unwrap(),
        stdout
    );
    assert_eq!(
        fs::read(expected.join(format!("{case}.stderr"))).unwrap(),
        stderr
    );
    assert!(!stdout.contains(&0x1b), "renderer emitted ANSI");
    if config.cli {
        let mut command = Command::new(env!("CARGO_BIN_EXE_delta-integrity"));
        command.env("NO_COLOR", "1").env("COLUMNS", "100");
        command.arg(path).args([
            "--version",
            &config.version.to_string(),
            "--format",
            &config.format,
        ]);
        cli_config(&mut command, &config.config);
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(i32::from(config.expected_exit)));
        assert_eq!(
            normalize_output(&output.stdout, &config.format, url.as_str()),
            stdout
        );
        assert_eq!(output.stderr, stderr);
    }
}

pub(super) fn validate(registrations: &[(&str, &str)]) -> Result<()> {
    validate_in(&corpus(), registrations)
}

pub(super) fn validate_in(parent: &Path, registrations: &[(&str, &str)]) -> Result<()> {
    let registry: BTreeSet<_> = registrations.iter().copied().collect();
    if registry.len() != registrations.len() {
        return Err("duplicate case registration".into());
    }
    let fixtures: BTreeSet<_> = registry.iter().map(|(fixture, _)| *fixture).collect();
    let mut archives = BTreeMap::new();
    for entry in fs::read_dir(parent)? {
        let path = entry?.path();
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("non-UTF8 archive name")?;
        if let Some(fixture) = filename.strip_suffix(".tar.zst")
            && archives.insert(fixture.to_owned(), path).is_some()
        {
            return Err("duplicate archive".into());
        }
    }
    if archives.keys().map(String::as_str).collect::<BTreeSet<_>>() != fixtures {
        return Err("missing or unreferenced fixture archive".into());
    }
    for (fixture, path) in archives {
        let entries = archive_entries(&path, &fixture)?;
        let mut wanted = BTreeSet::from(["manifest.json".to_owned()]);
        for (_, case) in registry.iter().filter(|(name, _)| *name == fixture) {
            wanted.insert(format!("cases/{case}.json"));
            for suffix in ["report.json", "stdout", "stderr"] {
                wanted.insert(format!("expected/{case}.{suffix}"));
            }
        }
        let actual: BTreeSet<_> = entries
            .keys()
            .filter(|name| !name.starts_with("delta/"))
            .cloned()
            .collect();
        if wanted != actual {
            return Err(format!(
                "{fixture}: missing/orphan configuration or expectation: \
                 wanted {wanted:?}, got {actual:?}"
            )
            .into());
        }
        let (_temp, directory) = unpack(parent, &fixture)?;
        verify_manifest(&directory, &entries)?;
        for (_, case) in registry.iter().filter(|(name, _)| *name == fixture) {
            let config: Case = read_json(&directory.join(format!("cases/{case}.json")))?;
            if !matches!(config.format.as_str(), "text" | "json")
                || !matches!(config.input.as_str(), "path" | "url")
                || config.expected_exit > 2
            {
                return Err("invalid case presentation or exit".into());
            }
            let _: Value = read_json(&directory.join(format!("expected/{case}.report.json")))?;
        }
    }
    Ok(())
}

pub(super) fn assert_semantics(expected: &Value, actual: &Value) {
    let canonical = |value: &Value| {
        let mut value = value.clone();
        let findings = value["report"]["findings"].as_array_mut().unwrap();
        findings.sort_by_cached_key(|finding| serde_json::to_string(finding).unwrap());
        value
    };
    assert_eq!(
        canonical(expected),
        canonical(actual),
        "semantic report changed"
    );
}

fn unpack(parent: &Path, fixture: &str) -> Result<(TempDir, PathBuf)> {
    let entries = archive_entries(&parent.join(format!("{fixture}.tar.zst")), fixture)?;
    let temp = test_utils::load_test_data(parent.to_str().ok_or("non-UTF8 corpus path")?, fixture)?;
    let directory = temp.path().join(fixture);
    let manifest: Value = read_json(&directory.join("manifest.json"))?;
    for (name, metadata) in manifest["files"]
        .as_object()
        .ok_or("manifest files absent")?
    {
        if !name.starts_with("delta/") || !entries.contains_key(name) {
            return Err("manifest file absent or outside table".into());
        }
        let nanos = metadata["mtime_ns"].as_u64().ok_or("mtime absent")?;
        let time = UNIX_EPOCH + Duration::from_nanos(nanos);
        File::options()
            .write(true)
            .open(directory.join(name))?
            .set_times(fs::FileTimes::new().set_modified(time))?;
        if fs::metadata(directory.join(name))?
            .modified()?
            .duration_since(UNIX_EPOCH)?
            .as_nanos()
            != u128::from(nanos)
        {
            return Err("required mtime was not restored".into());
        }
    }
    verify_manifest(&directory, &entries)?;
    Ok((temp, directory))
}

fn archive_entries(path: &Path, fixture: &str) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut archive = tar::Archive::new(zstd::Decoder::new(File::open(path)?)?);
    let mut seen = BTreeSet::new();
    let mut files = BTreeMap::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        if path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
            || !seen.insert(path.clone())
        {
            return Err("unsafe or duplicate archive entry".into());
        }
        let relative = path
            .strip_prefix(fixture)?
            .to_str()
            .ok_or("non-UTF8 entry")?
            .to_owned();
        if entry.header().entry_type().is_dir() {
            continue;
        }
        if !entry.header().entry_type().is_file() || relative.is_empty() {
            return Err("archive entries must be regular files or directories".into());
        }
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes)?;
        files.insert(relative, bytes);
    }
    Ok(files)
}

fn verify_manifest(directory: &Path, entries: &BTreeMap<String, Vec<u8>>) -> Result<()> {
    let manifest: Value = read_json(&directory.join("manifest.json"))?;
    if manifest.as_object().is_none_or(|object| {
        object.keys().map(String::as_str).collect::<BTreeSet<_>>()
            != BTreeSet::from(["files", "provenance"])
    }) {
        return Err("manifest must contain only file evidence and provenance".into());
    }
    let provenance = manifest["provenance"]
        .as_object()
        .ok_or("provenance absent")?;
    for key in [
        "source_revision",
        "source_path",
        "writer",
        "runtime",
        "build",
        "generation_commands",
        "mutation_recipe",
        "parent_tree_sha256",
        "table_tree_sha256",
        "dbr_evidence",
        "evidence_depth",
    ] {
        if provenance
            .get(key)
            .is_none_or(|v| v.is_null() || v == "" || v.as_array().is_some_and(Vec::is_empty))
        {
            return Err(format!("missing provenance: {key}").into());
        }
    }
    let files = manifest["files"]
        .as_object()
        .ok_or("file manifest absent")?;
    let names = entries
        .keys()
        .filter(|name| name.starts_with("delta/"))
        .collect::<BTreeSet<_>>();
    if names.is_empty() || files.keys().collect::<BTreeSet<_>>() != names {
        return Err("table files disagree with manifest".into());
    }
    let mut tree = Sha256::new();
    for (name, metadata) in files {
        let bytes = fs::read(directory.join(name))?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if bytes != entries[name] || metadata["sha256"] != digest {
            return Err(format!("original table bytes changed: {name}").into());
        }
        tree.update(name.as_bytes());
        tree.update([0]);
        tree.update(digest.as_bytes());
        tree.update(b"\n");
    }
    if manifest["provenance"]["table_tree_sha256"] != format!("{:x}", tree.finalize()) {
        return Err("table tree digest differs".into());
    }
    Ok(())
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn cli_config(command: &mut Command, config: &Config) {
    for (value, yes, no) in [
        (config.metadata, "--metadata", "--no-metadata"),
        (config.content, "--content", "--no-content"),
        (
            config.warnings_as_errors,
            "--warnings-as-errors",
            "--no-warnings-as-errors",
        ),
    ] {
        command.arg(if value { yes } else { no });
    }
}

fn expectations(report: &Report, format: &str, root: &str) -> (Value, Vec<u8>, Vec<u8>) {
    let normalized = normalize_output(report.to_json().unwrap().as_bytes(), "json", root);
    let report_json: Value = serde_json::from_slice(&normalized).unwrap();
    let mut counts = BTreeMap::<String, usize>::new();
    for entry in report_json["coverage"].as_array().unwrap() {
        *counts
            .entry(entry["disposition"].as_str().unwrap().into())
            .or_default() += 1;
    }
    let semantic =
        json!({"report": report_json, "complete": report.is_complete(), "coverage_counts": counts});
    let output = match format {
        "json" => format!("{}\n", report.to_json().unwrap()),
        "text" => report.to_text(),
        _ => panic!("unknown format: {format}"),
    };
    (
        semantic,
        normalize_output(output.as_bytes(), format, root),
        Vec::new(),
    )
}

fn normalize_output(bytes: &[u8], format: &str, root: &str) -> Vec<u8> {
    if format == "json" {
        return normalize_json(bytes, root);
    }
    String::from_utf8(bytes.to_vec())
        .unwrap()
        .split_inclusive('\n')
        .map(|line| {
            if let Some(rest) = line
                .strip_prefix("  --> ")
                .and_then(|tail| tail.strip_prefix(root))
            {
                return format!("  --> <TABLE>/{rest}");
            }
            line.to_owned()
        })
        .collect::<String>()
        .into_bytes()
}

// Keep the renderer's whitespace and field order while changing only schema-defined locations.
fn normalize_json(bytes: &[u8], root: &str) -> Vec<u8> {
    #[derive(Clone, Copy, PartialEq)]
    enum Context {
        Report,
        ActionField,
        Literal,
    }

    fn walk(
        value: &Value,
        bytes: &[u8],
        cursor: &mut usize,
        changes: &mut Vec<(usize, usize, String)>,
        root: &str,
        location: bool,
        context: Context,
    ) {
        while bytes[*cursor].is_ascii_whitespace() {
            *cursor += 1;
        }
        match value {
            Value::Object(object) => {
                *cursor += 1;
                for _ in 0..object.len() {
                    while bytes[*cursor].is_ascii_whitespace() || bytes[*cursor] == b',' {
                        *cursor += 1;
                    }
                    let (start, end) = string_token(bytes, cursor);
                    let key: String = serde_json::from_slice(&bytes[start..end]).unwrap();
                    while bytes[*cursor].is_ascii_whitespace() || bytes[*cursor] == b':' {
                        *cursor += 1;
                    }
                    let is_location = context != Context::Literal
                        && ((key == "source"
                            && (object.contains_key("byte_offset")
                                || object.contains_key("operation")))
                            || (key == "name"
                                && object.get("kind").is_some_and(|v| v == "artifact")));
                    let child = match context {
                        Context::Literal => Context::Literal,
                        Context::ActionField if key != "action" => Context::Literal,
                        _ if key == "name"
                            && object.get("kind").is_some_and(|v| v == "action_field") =>
                        {
                            Context::ActionField
                        }
                        _ => Context::Report,
                    };
                    walk(
                        &object[&key],
                        bytes,
                        cursor,
                        changes,
                        root,
                        is_location,
                        child,
                    );
                }
                while bytes[*cursor].is_ascii_whitespace() {
                    *cursor += 1;
                }
                *cursor += 1;
            }
            Value::Array(array) => {
                *cursor += 1;
                for value in array {
                    while bytes[*cursor].is_ascii_whitespace() || bytes[*cursor] == b',' {
                        *cursor += 1;
                    }
                    walk(value, bytes, cursor, changes, root, location, context);
                }
                while bytes[*cursor].is_ascii_whitespace() {
                    *cursor += 1;
                }
                *cursor += 1;
            }
            Value::String(value) => {
                let (start, end) = string_token(bytes, cursor);
                if location {
                    let normalized = value
                        .strip_prefix(root)
                        .map(|tail| format!("<TABLE>/{tail}"));
                    if let Some(normalized) = normalized {
                        changes.push((start, end, serde_json::to_string(&normalized).unwrap()));
                    }
                }
            }
            _ => {
                while *cursor < bytes.len() && !b",]} \r\n\t".contains(&bytes[*cursor]) {
                    *cursor += 1;
                }
            }
        }
    }
    let value: Value = serde_json::from_slice(bytes).unwrap();
    let mut changes = Vec::new();
    walk(
        &value,
        bytes,
        &mut 0,
        &mut changes,
        root,
        false,
        Context::Report,
    );
    let mut output = Vec::new();
    let mut position = 0;
    for (start, end, replacement) in changes {
        output.extend_from_slice(&bytes[position..start]);
        output.extend_from_slice(replacement.as_bytes());
        position = end;
    }
    output.extend_from_slice(&bytes[position..]);
    output
}

fn string_token(bytes: &[u8], cursor: &mut usize) -> (usize, usize) {
    let start = *cursor;
    assert_eq!(bytes[*cursor], b'"');
    *cursor += 1;
    while bytes[*cursor] != b'"' {
        if bytes[*cursor] == b'\\' {
            *cursor += 1;
        }
        *cursor += 1;
    }
    *cursor += 1;
    (start, *cursor)
}
