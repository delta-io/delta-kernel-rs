//! The full CRC must be the CRC Kernel's log replay writes where log replay can checksum the table;
//! the incremental CRC must be the CRC Kernel's incremental replay writes. Unlike log replay, both
//! drop expired transactions, as checkpoints and Delta Spark's CRC do.
//!
//! Most cases come from DBR CRC bugs and escalations.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use url::Url;

use super::{CrcLimits, full};
use crate::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use crate::crc::{Crc, FileStatsState};
use crate::engine::sync::SyncEngine;
use crate::scan::state::ScanFile;
use crate::snapshot::{ChecksumWriteResult, Snapshot, SnapshotRef};
use crate::{Engine, Version};

pub(super) const PROTOCOL_V1: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
pub(super) const PROTOCOL_V2: &str = concat!(
    r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
    r#""readerFeatures":["v2Checkpoint"],"#,
    r#""writerFeatures":["v2Checkpoint","domainMetadata"]}}"#,
);
pub(super) const PROTOCOL_DV: &str = concat!(
    r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
    r#""readerFeatures":["deletionVectors"],"#,
    r#""writerFeatures":["deletionVectors"]}}"#,
);
const PROTOCOL_ICT: &str = concat!(
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"#,
    r#""writerFeatures":["inCommitTimestamp"]}}"#,
);

pub(super) fn metadata(configuration: &str) -> String {
    concat!(
        r#"{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","#,
        r#""format":{"provider":"parquet","options":{}},"#,
        r#""schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"value\","#,
        r#"\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","#,
        r#""partitionColumns":[],"configuration":CONFIGURATION,"createdTime":1700000000000}}"#,
    )
    .replace("CONFIGURATION", configuration)
}

pub(super) fn commit(operation: &str, actions: &[String]) -> String {
    commit_file(
        format!(r#"{{"commitInfo":{{"timestamp":1700000000000,"operation":"{operation}"}}}}"#),
        actions,
    )
}

fn commit_file(commit_info: String, actions: &[String]) -> String {
    let mut contents = commit_info;
    contents.push('\n');
    for action in actions {
        contents.push_str(action);
        contents.push('\n');
    }
    contents
}

pub(super) fn add(path: &str, size: i64) -> String {
    format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":{size},"modificationTime":1700000000000,"dataChange":true}}}}"#
    )
}

pub(super) fn add_with_dv(path: &str, size: i64, cardinality: i64) -> String {
    let offset = cardinality.rem_euclid(1 << 30);
    format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":{size},"modificationTime":1700000000000,"dataChange":true,"deletionVector":{{"storageType":"u","pathOrInlineDv":"ab^-aqEH.-t@S}}K{{vb[*k^","offset":{offset},"sizeInBytes":4,"cardinality":{cardinality}}}}}}}"#
    )
}

pub(super) fn remove(path: &str, size: i64) -> String {
    format!(
        r#"{{"remove":{{"path":"{path}","deletionTimestamp":4102444800000,"size":{size},"dataChange":true,"extendedFileMetadata":true}}}}"#
    )
}

pub(super) fn remove_with_dv(path: &str, size: i64, cardinality: i64) -> String {
    let offset = cardinality.rem_euclid(1 << 30);
    format!(
        r#"{{"remove":{{"path":"{path}","deletionTimestamp":4102444800000,"size":{size},"dataChange":true,"extendedFileMetadata":true,"deletionVector":{{"storageType":"u","pathOrInlineDv":"ab^-aqEH.-t@S}}K{{vb[*k^","offset":{offset},"sizeInBytes":4,"cardinality":{cardinality}}}}}}}"#
    )
}

pub(super) fn txn(app_id: &str, version: i64) -> String {
    txn_updated_at(app_id, version, Some(1_700_000_001_000))
}

fn txn_updated_at(app_id: &str, version: i64, last_updated: Option<i64>) -> String {
    match last_updated {
        Some(last_updated) => format!(
            r#"{{"txn":{{"appId":"{app_id}","version":{version},"lastUpdated":{last_updated}}}}}"#
        ),
        None => format!(r#"{{"txn":{{"appId":"{app_id}","version":{version}}}}}"#),
    }
}

fn domain(name: &str, configuration: &str, removed: bool) -> String {
    format!(
        r#"{{"domainMetadata":{{"domain":"{name}","configuration":"{configuration}","removed":{removed}}}}}"#
    )
}

pub(super) fn engine() -> Arc<SyncEngine> {
    Arc::new(SyncEngine::new())
}

/// A Delta table in a temporary directory, built from commit files.
pub(super) struct Table {
    dir: TempDir,
}

impl Table {
    pub(super) fn from_commits(commits: &[&str]) -> Self {
        let dir = TempDir::new().unwrap();
        fs::create_dir_all(dir.path().join("_delta_log")).unwrap();
        let table = Self { dir };
        for (version, contents) in commits.iter().enumerate() {
            table.commit(version, contents);
        }
        table
    }

    /// A table whose version 0 holds `protocol`, empty metadata, and `actions`.
    pub(super) fn new(protocol: &str, actions: &[String]) -> Self {
        let configuration = if protocol == PROTOCOL_DV {
            r#"{"delta.enableDeletionVectors":"true"}"#
        } else {
            "{}"
        };
        let mut first = vec![metadata(configuration)];
        first.extend_from_slice(actions);
        Self::from_commits(&[&format!("{protocol}\n{}", commit("WRITE", &first))])
    }

    pub(super) fn commit(&self, version: usize, contents: &str) {
        fs::write(self.log().join(format!("{version:020}.json")), contents).unwrap();
    }

    pub(super) fn checkpoint(&self, spec: Option<&CheckpointSpec>) {
        let engine = engine();
        self.snapshot().checkpoint(engine.as_ref(), spec).unwrap();
    }

    pub(super) fn log(&self) -> PathBuf {
        self.dir.path().join("_delta_log")
    }

    pub(super) fn root(&self) -> Url {
        Url::from_directory_path(self.dir.path()).unwrap()
    }

    pub(super) fn snapshot(&self) -> SnapshotRef {
        Snapshot::builder_for(self.root().as_str())
            .build(engine().as_ref())
            .unwrap()
    }

    pub(super) fn snapshot_at(&self, version: Version) -> SnapshotRef {
        Snapshot::builder_for(self.root().as_str())
            .at_version(version)
            .build(engine().as_ref())
            .unwrap()
    }

    pub(super) fn crc_path(&self, version: Version) -> PathBuf {
        self.log().join(format!("{version:020}.crc"))
    }

    /// Reads and removes the CRC file of `version`, with transactions and domains sorted.
    fn take_crc(&self, version: Version) -> Option<Value> {
        let path = self.crc_path(version);
        let contents = fs::read(&path).ok()?;
        fs::remove_file(&path).unwrap();
        Some(normalize(serde_json::from_slice(&contents).unwrap()))
    }
}

pub(super) fn sidecar_spec() -> CheckpointSpec {
    CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint: Some(1),
    })
}

/// Drops NULL fields, and sorts transactions, domains and files by key.
fn normalize(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(key, value)| {
                    let mut value = normalize(value);
                    let sort_key = match key.as_str() {
                        "setTransactions" => Some("appId"),
                        "domainMetadata" => Some("domain"),
                        "allFiles" => Some("path"),
                        _ => None,
                    };
                    if let (Some(sort_key), Some(entries)) = (sort_key, value.as_array_mut()) {
                        entries.sort_by(|l, r| l[sort_key].as_str().cmp(&r[sort_key].as_str()));
                    }
                    (key, value)
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(normalize).collect()),
        other => other,
    }
}

/// Writes the full CRC at the snapshot's version.
pub(super) fn write_full_crc(snapshot: &SnapshotRef, engine: &dyn Engine) -> crate::Result<()> {
    let result = super::write_crc(
        snapshot,
        engine,
        &full::build_crc(snapshot, engine, &CrcLimits::default())?,
    )?;
    assert_eq!(result, ChecksumWriteResult::Written);
    Ok(())
}

/// The CRC `write` writes for the table's latest version, which is removed afterwards.
fn written_crc(
    table: &Table,
    write: impl FnOnce(&SnapshotRef, &dyn Engine) -> crate::Result<()>,
) -> crate::Result<Value> {
    let engine = engine();
    let snapshot = table.snapshot();
    write(&snapshot, engine.as_ref())?;
    Ok(table
        .take_crc(snapshot.version())
        .expect("a successful write leaves a CRC file"))
}

/// The full CRC of the table's latest version.
fn full_crc(table: &Table) -> crate::Result<Value> {
    let crc = written_crc(table, write_full_crc)?;
    assert_all_files_are_live(table, &crc);
    Ok(crc)
}

/// The paths and sizes of the files a scan of the table's latest version reads.
fn live_files(table: &Table) -> Vec<(String, i64)> {
    let engine = engine();
    let scan = table.snapshot().scan_builder().build().unwrap();
    let mut files = vec![];
    for metadata in scan.scan_metadata(engine.as_ref()).unwrap() {
        files = metadata
            .unwrap()
            .visit_scan_files(files, |files: &mut Vec<_>, file: ScanFile| {
                files.push((file.path, file.size))
            })
            .unwrap();
    }
    files.sort();
    files
}

/// The paths and sizes of `crc`'s `allFiles`, if it has them.
fn all_files(crc: &Value) -> Option<Vec<(String, i64)>> {
    let files = crc.get("allFiles")?.as_array().unwrap();
    let mut files: Vec<_> = files
        .iter()
        .map(|add| {
            (
                add["path"].as_str().unwrap().to_owned(),
                add["size"].as_i64().unwrap(),
            )
        })
        .collect();
    files.sort();
    Some(files)
}

/// `crc`'s `allFiles`, if any, are the live files of the table's latest version.
fn assert_all_files_are_live(table: &Table, crc: &Value) {
    if let Some(files) = all_files(crc) {
        assert_eq!(files, live_files(table));
    }
}

fn without_all_files(mut crc: Value) -> Value {
    crc.as_object_mut().unwrap().remove("allFiles");
    crc
}

/// The CRCs agree; on `allFiles` only when both have them, since log replay never writes them and
/// a base without them can't be advanced with them.
fn assert_same_crc(crc: &Value, expected: &Value) {
    if crc.get("allFiles").is_some() && expected.get("allFiles").is_some() {
        assert_eq!(crc, expected);
    } else {
        assert_eq!(
            without_all_files(crc.clone()),
            without_all_files(expected.clone())
        );
    }
}

/// The CRC Kernel's log replay writes for the table's latest version.
fn log_replay_crc(table: &Table) -> crate::Result<Value> {
    written_crc(table, |snapshot, engine| {
        snapshot.write_checksum(engine).map(|_| ())
    })
}

fn assert_full_crc(table: &Table) -> Value {
    full_crc(table).unwrap_or_else(|error| panic!("the full CRC failed: {error}"))
}

/// The full CRC is the CRC log replay writes; returns it.
fn assert_matches_log_replay(table: &Table) -> Value {
    let crc = assert_full_crc(table);
    let log_replay = log_replay_crc(table).expect("log replay should write the CRC");
    assert_same_crc(&crc, &log_replay);
    crc
}

/// The full CRC fails without writing a CRC file, with an error containing `expected`.
fn assert_full_crc_fails(table: &Table, expected: &str) {
    let error = full_crc(table)
        .expect_err("the full CRC should not be written")
        .to_string();
    assert!(error.contains(expected), "{error}");
    let crc_files: Vec<_> = fs::read_dir(table.log())
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            name.ends_with(".crc").then_some(name)
        })
        .collect();
    assert!(crc_files.is_empty(), "left {crc_files:?}");
}

const ENGINE_OVERFLOW: &str = "SUM aggregate overflowed";

/// File count, table size, and (bin lower bound, file count) for the non-empty bins.
fn file_stats(crc: &Value) -> (i64, i64, Vec<(i64, i64)>) {
    let long = |value: &Value| value.as_i64().unwrap();
    let histogram = &crc["fileSizeHistogram"];
    let bins = histogram["sortedBinBoundaries"]
        .as_array()
        .unwrap()
        .iter()
        .zip(histogram["fileCounts"].as_array().unwrap())
        .filter(|(_, count)| long(count) > 0)
        .map(|(boundary, count)| (long(boundary), long(count)))
        .collect();
    (long(&crc["numFiles"]), long(&crc["tableSizeBytes"]), bins)
}

fn sized_table(protocol: &str) -> Table {
    Table::from_commits(&[
        &format!(
            "{protocol}\n{}",
            commit("WRITE", &[metadata("{}"), add("a", 10), add("b", 20_000)])
        ),
        &commit(
            "WRITE",
            &[
                remove("a", 10),
                add("c", 30),
                txn("app-1", 3),
                txn("app-2", 1),
            ],
        ),
        &commit(
            "WRITE",
            &[remove("b", 20_000), add("d", 9000), txn("app-1", 4)],
        ),
    ])
}

fn assert_sized_table_stats(crc: &Value) {
    assert_eq!(file_stats(crc), (2, 9030, vec![(0, 1), (8192, 1)]));
    assert_eq!(
        crc["setTransactions"],
        json!([
            {"appId": "app-1", "version": 4, "lastUpdated": 1_700_000_001_000i64},
            {"appId": "app-2", "version": 1, "lastUpdated": 1_700_000_001_000i64},
        ])
    );
}

#[test]
fn without_checkpoint() {
    assert_sized_table_stats(&assert_matches_log_replay(&sized_table(PROTOCOL_V1)));
}

#[test]
fn over_checkpoint() {
    let table = sized_table(PROTOCOL_V1);
    table.checkpoint(None);
    table.commit(3, &commit("WRITE", &[add("e", 8192)]));
    table.commit(4, &commit("DELETE", &[remove("e", 8192)]));
    assert_sized_table_stats(&assert_matches_log_replay(&table));
}

#[test]
fn over_sidecar_checkpoint() {
    let table = sized_table(PROTOCOL_V2);
    table.commit(3, &commit("WRITE", &[domain("d1", "{}", false)]));
    table.checkpoint(Some(&sidecar_spec()));
    table.commit(
        4,
        &commit("WRITE", &[add("e", 1), domain("d2", "{}", false)]),
    );
    let crc = assert_matches_log_replay(&table);
    assert_eq!(file_stats(&crc), (3, 9031, vec![(0, 2), (8192, 1)]));
    assert_eq!(
        crc["domainMetadata"],
        json!([
            {"domain": "d1", "configuration": "{}", "removed": false},
            {"domain": "d2", "configuration": "{}", "removed": false},
        ])
    );
}

#[test]
fn at_checkpoint_version() {
    let table = sized_table(PROTOCOL_V1);
    table.checkpoint(None);
    assert_sized_table_stats(&assert_matches_log_replay(&table));
}

/// A re-added file counts once and a remove of a file that is not live subtracts nothing
/// (ES-2263573). Log replay nets adds against removes, so it differs.
#[test]
fn re_added_file_counts_once_and_unmatched_remove_is_ignored() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), add("b", 20)]);
    table.commit(1, &commit("DELETE", &[remove("a", 10)]));
    table.commit(2, &commit("WRITE", &[add("a", 10), remove("g", 5)]));
    let crc = assert_full_crc(&table);
    assert_eq!(file_stats(&crc), (2, 30, vec![(0, 2)]));
    let log_replay = log_replay_crc(&table).unwrap();
    assert_eq!(file_stats(&log_replay), (1, 25, vec![(0, 1)]));
}

/// The newest action wins over the previous checkpoint in both directions (SC-17993).
#[rstest]
#[case::classic(PROTOCOL_V1, None)]
#[case::sidecars(PROTOCOL_V2, Some(sidecar_spec()))]
fn newest_action_wins_over_previous_checkpoint(
    #[case] protocol: &str,
    #[case] spec: Option<CheckpointSpec>,
) {
    let table = Table::new(protocol, &[add("a", 10), add("g", 40)]);
    table.commit(1, &commit("DELETE", &[remove("g", 40)]));
    table.checkpoint(spec.as_ref());
    table.commit(2, &commit("DELETE", &[remove("a", 10)]));
    table.commit(3, &commit("WRITE", &[add("a", 11), add("g", 40)]));
    assert_eq!(file_stats(&assert_full_crc(&table)), (2, 51, vec![(0, 2)]));
}

/// ANALYZE STATS re-adds files, which leaves log replay unable to checksum the table (RE-17350).
#[test]
fn analyze_stats_re_add_keeps_complete_file_stats() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), add("b", 20)]);
    table.commit(1, &commit("ANALYZE STATS", &[add("a", 10), add("b", 20)]));
    assert_eq!(file_stats(&assert_full_crc(&table)), (2, 30, vec![(0, 2)]));
    assert!(log_replay_crc(&table).is_err());
}

/// A file added twice collapses to its newest add (ES-2002257, ES-2056679, ZEROBUS-118).
#[test]
fn file_added_twice_collapses_to_newest_add() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), add("a", 10), add("b", 20)]);
    table.commit(1, &commit("WRITE", &[add("b", 25)]));
    assert_eq!(file_stats(&assert_full_crc(&table)), (2, 35, vec![(0, 2)]));
}

/// A DV update replaces the file's identity, so the file counts once; the DV statistics count
/// files with a DV and their deleted rows, and files without a DV land in bin 0.
#[test]
fn deletion_vector_statistics() {
    let table = Table::new(PROTOCOL_DV, &[add("a", 10), add("b", 20), add("c", 30)]);
    table.checkpoint(None);
    table.commit(
        1,
        &commit("DELETE", &[remove("a", 10), add_with_dv("a", 10, 3)]),
    );
    table.commit(
        2,
        &commit("DELETE", &[remove("b", 20), add_with_dv("b", 20, 1)]),
    );
    table.commit(
        3,
        &commit(
            "DELETE",
            &[remove_with_dv("b", 20, 1), add_with_dv("b", 20, 12)],
        ),
    );
    let crc = assert_matches_log_replay(&table);
    assert_eq!(file_stats(&crc), (3, 60, vec![(0, 3)]));
    assert_eq!(crc["numDeletionVectorsOpt"], json!(2));
    assert_eq!(crc["numDeletedRecordsOpt"], json!(15));
    assert_eq!(
        crc["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"],
        json!([1, 1, 1, 0, 0, 0, 0, 0, 0, 0])
    );
}

#[test]
fn at_checkpoint_version_log_replay_matches_with_dv_stats() {
    let table = Table::new(
        PROTOCOL_DV,
        &[
            add("a", 10),
            add_with_dv("b", 20, 3),
            add_with_dv("c", 70_000, 40),
            add_with_dv("d", 70_000, 0),
        ],
    );
    table.checkpoint(None);
    let crc = assert_full_crc(&table);
    assert_eq!(crc["numDeletionVectorsOpt"], json!(3));
    assert_eq!(crc["numDeletedRecordsOpt"], json!(43));
    assert_eq!(file_stats(&crc), (4, 140_030, vec![(0, 2), (65_536, 2)]));
    assert_eq!(
        crc["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"],
        json!([2, 1, 1, 0, 0, 0, 0, 0, 0, 0])
    );
    assert_same_crc(&crc, &log_replay_crc(&table).unwrap());
}

/// A table that supports deletion vectors but does not enable them gets no DV statistics from
/// either path, as in Delta.
#[test]
fn dv_stats_require_deletion_vectors_enabled() {
    let table = Table::from_commits(&[&format!(
        "{PROTOCOL_DV}\n{}",
        commit("WRITE", &[metadata("{}"), add("a", 10)])
    )]);
    let crc = assert_full_crc(&table);
    assert_eq!(crc.get("numDeletionVectorsOpt"), None);
    assert_same_crc(&crc, &log_replay_crc(&table).unwrap());
}

#[rstest]
#[case::size(add("a", -1), "a live file has a missing or negative size")]
#[case::dv(
    add_with_dv("a", 10, -1),
    "a live file has a deletion vector with a negative cardinality"
)]
fn log_replay_reports_invalid_checkpoint_file(#[case] invalid: String, #[case] reason: &str) {
    let table = Table::new(PROTOCOL_DV, &[add("b", 20), invalid]);
    table.checkpoint(None);
    let error = log_replay_crc(&table).unwrap_err().to_string();
    assert!(
        error.contains(&format!("{reason}; the table may be corrupted")),
        "{error}"
    );
}

#[rstest]
#[case::bytes(add("a", i64::MAX), add("b", 1))]
#[case::deleted_rows(add_with_dv("a", 10, i64::MAX), add_with_dv("b", 10, 1))]
fn checkpoint_replay_rejects_overflowing_totals(#[case] first: String, #[case] second: String) {
    let table = Table::new(PROTOCOL_DV, &[first, second]);
    table.checkpoint(None);
    let error = log_replay_crc(&table).unwrap_err().to_string();
    assert!(error.contains("file statistics overflow"), "{error}");
}

/// A tombstone without a deletion timestamp still masks the older add (ES-1505903).
#[test]
fn remove_without_deletion_timestamp_masks_older_add() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), add("b", 20)]);
    table.checkpoint(None);
    table.commit(
        1,
        &commit(
            "DELETE",
            &[r#"{"remove":{"path":"a","size":10,"dataChange":true}}"#.to_owned()],
        ),
    );
    assert_eq!(
        file_stats(&assert_matches_log_replay(&table)),
        (1, 20, vec![(0, 1)])
    );
}

/// Tables without live files have a CRC with no files (ES-6195).
#[test]
fn table_without_live_files() {
    let empty = Table::new(PROTOCOL_V2, &[]);
    let emptied = Table::new(PROTOCOL_V1, &[add("a", 10)]);
    emptied.checkpoint(None);
    emptied.commit(1, &commit("DELETE", &[remove("a", 10)]));
    for table in [empty, emptied] {
        let crc = assert_matches_log_replay(&table);
        assert_eq!(file_stats(&crc), (0, 0, vec![]));
    }
}

/// Change data is not table state (SC-75290).
#[test]
fn change_data_is_not_counted() {
    let cdc =
        r#"{"cdc":{"path":"_change_data/c","partitionValues":{},"size":99,"dataChange":false}}"#;
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), cdc.to_owned()]);
    assert_eq!(
        file_stats(&assert_matches_log_replay(&table)),
        (1, 10, vec![(0, 1)])
    );
}

/// Removed domains are dropped unless added again (ES-1719150, ES-825335).
#[test]
fn domain_metadata_keeps_live_domains() {
    let table = Table::new(
        PROTOCOL_V2,
        &[
            domain("delta.rowTracking", r#"{\"rowIdHighWaterMark\":5}"#, false),
            domain("dropped", "{}", false),
            domain("readded", "{}", false),
        ],
    );
    table.checkpoint(None);
    table.commit(
        1,
        &commit(
            "WRITE",
            &[domain("dropped", "{}", true), domain("readded", "{}", true)],
        ),
    );
    table.commit(
        2,
        &commit("WRITE", &[domain("readded", "{\\\"v\\\":2}", false)]),
    );
    let crc = assert_matches_log_replay(&table);
    assert_eq!(
        crc["domainMetadata"],
        json!([
            {"domain": "delta.rowTracking", "configuration": "{\"rowIdHighWaterMark\":5}", "removed": false},
            {"domain": "readded", "configuration": "{\"v\":2}", "removed": false},
        ])
    );
}

/// The newest transaction per application wins over the previous checkpoint (SC-102478).
#[test]
fn newest_transaction_wins_over_previous_checkpoint() {
    let table = Table::new(PROTOCOL_V1, &[txn("app-1", 3), txn("app-2", 7)]);
    table.checkpoint(None);
    table.commit(1, &commit("STREAMING UPDATE", &[txn("app-1", 4)]));
    let crc = assert_matches_log_replay(&table);
    assert_eq!(crc["setTransactions"][0]["version"], json!(4));
    assert_eq!(crc["setTransactions"][1]["version"], json!(7));
}

#[test]
fn newest_protocol_and_metadata() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10)]);
    table.checkpoint(None);
    table.commit(
        1,
        &commit(
            "SET TBLPROPERTIES",
            &[
                r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["appendOnly"]}}"#
                    .to_owned(),
                metadata(r#"{"delta.appendOnly":"true"}"#),
            ],
        ),
    );
    let crc = assert_full_crc(&table);
    assert_eq!(crc["protocol"]["writerFeatures"], json!(["appendOnly"]));
    assert_eq!(
        crc["metadata"]["configuration"],
        json!({"delta.appendOnly": "true"})
    );
}

#[test]
fn records_in_commit_timestamp_of_its_version() {
    let with_ict = |timestamp: i64, actions: &[String]| {
        commit_file(
            format!(
                r#"{{"commitInfo":{{"inCommitTimestamp":{timestamp},"timestamp":{timestamp},"operation":"WRITE"}}}}"#
            ),
            actions,
        )
    };
    let table = Table::from_commits(&[
        &with_ict(
            1_700_000_000_000,
            &[
                PROTOCOL_ICT.to_owned(),
                metadata(r#"{"delta.enableInCommitTimestamps":"true"}"#),
                add("a", 10),
            ],
        ),
        &with_ict(1_700_000_005_000, &[add("b", 20)]),
    ]);
    let crc = assert_matches_log_replay(&table);
    assert_eq!(crc["inCommitTimestampOpt"], json!(1_700_000_005_000i64));
}

/// Bins include their lower bound and exclude their upper bound.
#[test]
fn file_sizes_on_bin_boundaries() {
    let huge = 300 * (1i64 << 30);
    let table = Table::new(
        PROTOCOL_V1,
        &[
            add("zero", 0),
            add("below", 8191),
            add("on", 8192),
            add("below-next", 16_383),
            add("on-next", 16_384),
            add("huge", huge),
        ],
    );
    assert_eq!(
        file_stats(&assert_matches_log_replay(&table)),
        (
            6,
            49_150 + huge,
            vec![(0, 2), (8192, 2), (16_384, 1), (274_877_906_944, 1)]
        )
    );
}

/// A live add without a size fails the shared replay, which reads `size` as required, as scans do.
/// A negative size passes the replay, and Kernel finds it in the bin rows.
#[rstest]
#[case::missing(
    r#"{"add":{"path":"a","partitionValues":{},"modificationTime":0,"dataChange":true}}"#,
    "unmasked nulls in non-nullable"
)]
#[case::negative(
    r#"{"add":{"path":"a","partitionValues":{},"size":-1,"modificationTime":0,"dataChange":true}}"#,
    "a live file has a missing or negative size; the table may be corrupted"
)]
fn invalid_file_size_writes_no_crc(#[case] invalid_add: &str, #[case] expected: &str) {
    let table = Table::new(PROTOCOL_V1, &[add("b", 20), invalid_add.to_owned()]);
    assert_full_crc_fails(&table, expected);
}

/// A negative DV cardinality writes no CRC.
#[test]
fn negative_dv_cardinality_writes_no_crc() {
    let table = Table::new(PROTOCOL_DV, &[add("b", 20), add_with_dv("a", 10, -3)]);
    assert_full_crc_fails(
        &table,
        "a live file has a deletion vector with a negative cardinality; the table may be corrupted",
    );
}

/// An invalid live file makes the full CRC's file statistics indeterminate, with the reason, so
/// the engine can tell a possibly corrupted table from an unsupported operation.
#[test]
fn invalid_file_makes_file_stats_indeterminate() {
    let table = Table::new(PROTOCOL_DV, &[add("b", 20), add_with_dv("a", 10, -3)]);
    let crc = super::full_crc(&table.snapshot(), engine().as_ref(), &CrcLimits::default()).unwrap();
    assert_eq!(
        crc.file_stats_state,
        FileStatsState::Indeterminate {
            unsupported_operation: None,
            invalid_file_stats: Some(
                "a live file has a deletion vector with a negative cardinality".to_owned()
            ),
        }
    );
    assert_eq!(crc.num_deletion_vectors_opt, None);
}

/// A table size that overflows LONG writes no CRC (ES-2049507). Within one bin, the engine's sum
/// overflows; across bins, Kernel finds it when it adds up the bins.
#[test]
fn table_size_overflow_writes_no_crc() {
    let half = i64::MAX / 2 + 1;
    let same_bin = Table::new(PROTOCOL_V1, &[add("a", half), add("b", half)]);
    assert_full_crc_fails(&same_bin, ENGINE_OVERFLOW);
    let across_bins = Table::new(PROTOCOL_V1, &[add("a", i64::MAX - 10), add("b", 8192)]);
    assert_full_crc_fails(&across_bins, "file statistics overflow");
}

/// DV statistics of DVs stored in a checkpoint, of an inline DV, and of cardinalities on the bin
/// boundaries; a checkpointed DV is then replaced.
#[test]
fn deletion_vectors_in_checkpoint_and_bin_boundaries() {
    let cardinalities = [
        1,
        9,
        10,
        9_999_999,
        10_000_000,
        2_147_483_646,
        2_147_483_647,
        3_000_000_000,
    ];
    let mut actions: Vec<String> = cardinalities
        .iter()
        .enumerate()
        .map(|(i, cardinality)| add_with_dv(&format!("f{i}"), 100, *cardinality))
        .collect();
    actions.push(add("plain", 100));
    actions.push(
        r#"{"add":{"path":"inline","partitionValues":{},"size":100,"modificationTime":0,"dataChange":true,"deletionVector":{"storageType":"i","pathOrInlineDv":"wi5b=000010000siXQKl0rr91000f","sizeInBytes":4,"cardinality":2}}}"#
            .to_owned(),
    );
    let table = Table::new(PROTOCOL_DV, &actions);
    table.checkpoint(None);
    table.commit(
        1,
        &commit(
            "DELETE",
            &[remove_with_dv("f0", 100, 1), add_with_dv("f0", 100, 50)],
        ),
    );
    let crc = assert_matches_log_replay(&table);
    assert_eq!(file_stats(&crc), (10, 1000, vec![(0, 10)]));
    assert_eq!(crc["numDeletionVectorsOpt"], json!(9));
    assert_eq!(
        crc["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"],
        json!([1, 2, 2, 0, 0, 0, 0, 1, 2, 2])
    );
}

/// Without a checkpoint, the log must start at commit 0: a log truncated to later commits writes no
/// CRC.
#[test]
fn log_without_commit_zero_writes_no_crc() {
    let table = Table::from_commits(&[]);
    let first = commit("WRITE", &[metadata("{}"), add("a", 10)]);
    table.commit(5, &format!("{PROTOCOL_V1}\n{first}"));
    table.commit(6, &commit("WRITE", &[add("b", 20)]));
    let error = Snapshot::builder_for(table.root().as_str())
        .build(engine().as_ref())
        .unwrap_err()
        .to_string();
    assert!(error.contains("Table version 0 is missing"), "{error}");
}

// Incremental CRC

/// Writes the CRC at `base_version` with log replay, then the CRC at the latest version with
/// Kernel's incremental replay and with the incremental plan, and checks they agree. Returns the
/// plan's CRC, or None when neither can write it.
fn assert_incremental_matches_log_replay(table: &Table, base_version: Version) -> Option<Value> {
    let engine = engine();
    table
        .snapshot_at(base_version)
        .write_checksum(engine.as_ref())
        .unwrap();
    let snapshot = table.snapshot();
    assert!(
        snapshot
            .base_crc()
            .is_some_and(|crc| crc.version == base_version),
        "the snapshot should hold the base CRC, so log replay advances it"
    );
    let log_replay = snapshot.write_checksum(engine.as_ref()).ok().map(|_| {
        table
            .take_crc(snapshot.version())
            .expect("a successful write leaves a CRC file")
    });
    let incremental = incremental_crc(table, base_version).ok();
    assert_eq!(incremental.is_some(), log_replay.is_some());
    if let (Some(incremental), Some(log_replay)) = (&incremental, &log_replay) {
        assert_same_crc(incremental, log_replay);
    }
    table.take_crc(base_version);
    incremental
}

/// The incremental CRC of the latest version from the CRC file at `base_version`.
fn incremental_crc(table: &Table, base_version: Version) -> crate::Result<Value> {
    let engine = engine();
    let base = Crc::try_from_json_bytes(
        &fs::read(table.crc_path(base_version)).unwrap(),
        base_version,
    )?;
    let snapshot = table.snapshot();
    let crc = super::incremental_crc(&snapshot, engine.as_ref(), &base, &CrcLimits::default())?;
    let result = super::write_crc(&snapshot, engine.as_ref(), &crc)?;
    assert_eq!(result, ChecksumWriteResult::Written);
    let crc = table.take_crc(snapshot.version()).unwrap();
    assert_all_files_are_live(table, &crc);
    Ok(crc)
}

#[test]
fn incremental_over_tail() {
    let table = sized_table(PROTOCOL_V2);
    table.commit(
        3,
        &commit(
            "WRITE",
            &[add("e", 1), domain("d1", "{}", false), txn("app-2", 2)],
        ),
    );
    table.commit(4, &commit("DELETE", &[remove("e", 1), add("f", 100_000)]));
    table.commit(
        5,
        &commit(
            "WRITE",
            &[domain("d1", "{}", true), domain("d2", "{}", false)],
        ),
    );
    let crc = assert_incremental_matches_log_replay(&table, 1).unwrap();
    assert_eq!(
        file_stats(&crc),
        (3, 109_030, vec![(0, 1), (8192, 1), (65_536, 1)])
    );
    assert_same_crc(&crc, &full_crc(&table).unwrap());
}

/// Like log replay, the incremental CRC trusts that every remove names a live file: a re-added
/// file counts twice and a remove of a file that is not live is subtracted (ES-2263573). The full
/// CRC reconciles them.
#[test]
fn incremental_trusts_removes() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10), add("b", 20)]);
    table.commit(1, &commit("WRITE", &[add("a", 10), remove("g", 5)]));
    let incremental = assert_incremental_matches_log_replay(&table, 0).unwrap();
    assert_eq!(file_stats(&incremental), (2, 35, vec![(0, 2)]));
    assert_eq!(
        file_stats(&full_crc(&table).unwrap()),
        (2, 30, vec![(0, 2)])
    );
}

/// The incremental CRC refuses a base CRC older than the checkpoint, whose tail the log segment
/// does not list.
#[test]
fn incremental_needs_the_whole_tail() {
    let table = sized_table(PROTOCOL_V1);
    engine();
    table
        .snapshot_at(1)
        .write_checksum(engine().as_ref())
        .unwrap();
    table.checkpoint(None);
    table.commit(3, &commit("WRITE", &[add("e", 1)]));
    let error = incremental_crc(&table, 1).unwrap_err().to_string();
    assert!(error.contains("does not list commit 2"), "{error}");
}

/// A commit that is not incremental-safe, or a remove without a size, leaves both unable to
/// advance the file statistics.
#[rstest]
#[case::unsafe_operation(commit("ANALYZE STATS", &[add("c", 30)]))]
#[case::remove_without_size(commit(
    "DELETE",
    &[r#"{"remove":{"path":"c","deletionTimestamp":4102444800000,"dataChange":true}}"#.to_owned()]
))]
#[case::no_commit_info(format!("{}\n", add("x", 5)))]
fn incremental_cannot_advance(#[case] tail: String) {
    let table = sized_table(PROTOCOL_V1);
    table.commit(3, &tail);
    assert_eq!(assert_incremental_matches_log_replay(&table, 2), None);
}

/// Like log replay, the incremental CRC ignores the adds of an operation that only re-adds files
/// and the removes of deletion vector tombstones, and accepts an unknown operation that has no
/// file actions.
#[rstest]
#[case::re_add_ignored(commit("COMPUTE STATS", &[add("a", 10)]))]
#[case::tombstone_ignored(commit("Deletion Vector Tombstones", &[remove("a", 10)]))]
#[case::unknown_operation_without_files(commit("SET TBLPROPERTIES", &[txn("app-9", 1)]))]
fn incremental_applies_file_stats_policy(#[case] tail: String) {
    let table = sized_table(PROTOCOL_V1);
    table.commit(3, &tail);
    let incremental = assert_incremental_matches_log_replay(&table, 2)
        .expect("the incremental CRC should advance the base");
    assert_eq!(
        file_stats(&incremental),
        file_stats(&log_replay_crc(&table).unwrap())
    );
}

/// The incremental CRC advances DV statistics from a base that has them, to what the full CRC
/// computes from scratch.
#[test]
fn incremental_advances_dv_statistics() {
    let engine = engine();
    let table = Table::new(PROTOCOL_DV, &[add("a", 10), add_with_dv("b", 20, 4)]);
    write_full_crc(&table.snapshot(), engine.as_ref()).unwrap();
    table.commit(
        1,
        &commit("DELETE", &[remove("a", 10), add_with_dv("a", 10, 3)]),
    );
    table.commit(
        2,
        &commit(
            "DELETE",
            &[remove_with_dv("b", 20, 4), add_with_dv("b", 20, 12)],
        ),
    );
    table.commit(3, &commit("WRITE", &[add("c", 7)]));
    let incremental = incremental_crc(&table, 0).unwrap();
    table.take_crc(0);
    assert_same_crc(&incremental, &full_crc(&table).unwrap());
    assert_eq!(incremental["numDeletionVectorsOpt"], json!(2));
    assert_eq!(incremental["numDeletedRecordsOpt"], json!(15));
}

/// A tail add with a missing or negative size, a remove with a negative size, and a DV with a
/// negative or missing cardinality fail the incremental CRC instead of advancing the base.
#[rstest]
#[case::negative_add_size(add("n", -1), "invalid size or DV")]
#[case::missing_add_size(
    r#"{"add":{"path":"n","partitionValues":{},"modificationTime":0,"dataChange":true}}"#.to_owned(),
    "invalid size or DV"
)]
#[case::negative_remove_size(remove("a", -10), "invalid size or DV")]
#[case::negative_cardinality(add_with_dv("n", 5, -3), "invalid size or DV")]
#[case::missing_cardinality(
    concat!(
        r#"{"add":{"path":"n","partitionValues":{},"size":5,"modificationTime":0,"#,
        r#""dataChange":true,"deletionVector":{"storageType":"u","#,
        r#""pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^","offset":1,"sizeInBytes":4}}}"#,
    )
    .to_owned(),
    "unmasked nulls in non-nullable"
)]
fn incremental_rejects_invalid_tail(#[case] action: String, #[case] expected: &str) {
    let table = Table::new(PROTOCOL_DV, &[add("a", 10)]);
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(1, &commit("DELETE", &[action]));
    let error = incremental_crc(&table, 0).unwrap_err().to_string();
    assert!(error.contains(expected), "{error}");
    assert!(!table.crc_path(1).exists());
}

/// File statistics that overflow LONG fail the incremental CRC: within one bin in the engine's sum,
/// across bins in Kernel's sum, and when added to the base.
#[rstest]
#[case::same_bin(
    vec![],
    vec![add("x", i64::MAX / 2 + 1), add("y", i64::MAX / 2 + 1)],
    ENGINE_OVERFLOW
)]
#[case::across_bins(
    vec![],
    vec![add("x", i64::MAX - 10), add("y", 8192)],
    "file statistics overflow"
)]
#[case::over_base(
    vec![add("big", i64::MAX - 100)],
    vec![add("y", 8192)],
    "file statistics overflow"
)]
fn incremental_overflow_writes_no_crc(
    #[case] base: Vec<String>,
    #[case] tail: Vec<String>,
    #[case] expected: &str,
) {
    let table = Table::new(PROTOCOL_V1, &base);
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(1, &commit("WRITE", &tail));
    let error = incremental_crc(&table, 0).unwrap_err().to_string();
    assert!(error.contains(expected), "{error}");
    assert!(!table.crc_path(1).exists());
}

/// A base at the snapshot's version is returned unchanged; a newer base is refused.
#[test]
fn incremental_base_at_or_after_snapshot() {
    let engine = engine();
    let table = sized_table(PROTOCOL_V1);
    let base = full::build_crc(&table.snapshot(), engine.as_ref(), &CrcLimits::default()).unwrap();
    let advanced = super::incremental_crc(
        &table.snapshot(),
        engine.as_ref(),
        &base,
        &CrcLimits::default(),
    )
    .unwrap();
    assert_eq!(advanced, base);
    let error = super::incremental_crc_plan(&table.snapshot_at(1), &base, &CrcLimits::default())
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("the base must be older than the snapshot"),
        "{error}"
    );
}

/// A CRC file is never replaced, whether the snapshot lists it or another writer created it after
/// the snapshot was built. A CRC of another version is refused.
#[test]
fn write_crc_never_replaces_a_crc() {
    let engine = engine();
    let table = sized_table(PROTOCOL_V1);
    let snapshot = table.snapshot();
    let crc = full::build_crc(&snapshot, engine.as_ref(), &CrcLimits::default()).unwrap();
    let write = |snapshot: &SnapshotRef| super::write_crc(snapshot, engine.as_ref(), &crc).unwrap();
    assert_eq!(write(&snapshot), ChecksumWriteResult::Written);
    let written = fs::read(table.crc_path(2)).unwrap();
    assert_eq!(write(&snapshot), ChecksumWriteResult::AlreadyExists);
    assert_eq!(write(&table.snapshot()), ChecksumWriteResult::AlreadyExists);
    assert_eq!(fs::read(table.crc_path(2)).unwrap(), written);
    let error = super::write_crc(&table.snapshot_at(1), engine.as_ref(), &crc)
        .unwrap_err()
        .to_string();
    assert!(error.contains("as the CRC of version 1"), "{error}");
}

/// The CASE WHEN bucket of every boundary, its neighbours, the extremes and NULL matches Kernel's
/// histogram rule: the largest `i` with `boundaries[i] <= value`, and -1 below the first.
#[rstest]
#[case::file_sizes(crate::crc::FileSizeHistogram::create_default().sorted_bin_boundaries().to_vec())]
#[case::dv_cardinalities(crate::crc::DeletedRecordCountsHistogram::BIN_BOUNDARIES.to_vec())]
fn bin_expr_matches_histogram_bins(#[case] boundaries: Vec<i64>) {
    use crate::arrow::array::{Array, Int64Array};
    use crate::arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use crate::arrow::record_batch::RecordBatch;
    use crate::engine::arrow_expression::evaluate_expression::evaluate_expression;
    use crate::expressions::column_expr;
    use crate::schema::DataType;

    let mut values: Vec<Option<i64>> = vec![None, Some(i64::MIN), Some(-1), Some(i64::MAX)];
    for &boundary in &boundaries {
        values.extend([
            boundary.checked_sub(1),
            Some(boundary),
            boundary.checked_add(1),
        ]);
    }
    let schema = Arc::new(Schema::new(vec![Field::new("v", ArrowType::Int64, true)]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.clone()))]).unwrap();
    let bins = evaluate_expression(
        &super::common::bin_expr(column_expr!("v"), &boundaries),
        &batch,
        Some(&DataType::LONG),
    )
    .unwrap();
    let bins = bins.as_any().downcast_ref::<Int64Array>().unwrap();
    for (row, value) in values.iter().enumerate() {
        let expected = value.map(|v| boundaries.partition_point(|&b| b <= v) as i64 - 1);
        let actual = bins.is_valid(row).then(|| bins.value(row));
        assert_eq!(actual, expected, "value {value:?}");
    }
}

// Incremental CRC: the operation policy

/// Each commit's policy drops exactly the adds of re-add operations and the removes of deletion
/// vector tombstones across a tail that mixes them with data writes.
#[test]
fn incremental_applies_each_commits_policy() {
    let table = sized_table(PROTOCOL_V1);
    table.commit(3, &commit("COMPUTE STATS", &[add("c", 30)]));
    table.commit(4, &commit("WRITE", &[add("e", 70_000)]));
    table.commit(
        5,
        &commit("Deletion Vector Tombstones", &[remove("tombstone", 5)]),
    );
    table.commit(
        6,
        &commit("LIQUID TAGGING", &[add("d", 9000), add("e", 70_000)]),
    );
    table.commit(7, &commit("DELETE", &[remove("d", 9000)]));
    let crc = assert_incremental_matches_log_replay(&table, 2).unwrap();
    assert_eq!(file_stats(&crc), (2, 70_030, vec![(0, 1), (65_536, 1)]));
    assert_same_crc(&crc, &full_crc(&table).unwrap());
}

/// As in log replay, an operation without a known policy blocks the file statistics only in a
/// commit with file actions, whatever the other commits hold.
#[test]
fn unknown_operation_matters_only_in_its_commit() {
    let table = sized_table(PROTOCOL_V1);
    table.commit(3, &commit("SET TBLPROPERTIES", &[txn("app-9", 1)]));
    table.commit(4, &commit("WRITE", &[add("e", 1)]));
    let crc = assert_incremental_matches_log_replay(&table, 2)
        .expect("the incremental CRC should advance the base");
    assert_same_crc(&crc, &full_crc(&table).unwrap());

    let table = sized_table(PROTOCOL_V1);
    table.commit(3, &commit("WRITE", &[add("e", 1)]));
    table.commit(4, &commit("ANALYZE STATS", &[add("c", 30)]));
    table.commit(5, &commit("WRITE", &[add("f", 2)]));
    let engine = engine();
    table
        .snapshot_at(2)
        .write_checksum(engine.as_ref())
        .unwrap();
    let error = incremental_crc(&table, 2).unwrap_err().to_string();
    assert!(error.contains("ANALYZE STATS"), "{error}");
    assert!(table.snapshot().write_checksum(engine.as_ref()).is_err());
}

#[test]
fn incremental_plan_groups_files_and_commit_info_by_version() {
    let table = Table::new(PROTOCOL_V1, &[add("a", 10)]);
    for version in 1..=20 {
        table.commit(
            version,
            &commit("WRITE", &[add(&format!("f{version}"), 100)]),
        );
    }
    let engine = engine();
    let base = full::build_crc(
        &table.snapshot_at(0),
        engine.as_ref(),
        &CrcLimits::default(),
    )
    .unwrap();
    let plan =
        super::incremental_crc_plan(&table.snapshot(), &base, &CrcLimits::default()).unwrap();
    let rows: usize = engine
        .require_plan_executor()
        .unwrap()
        .execute_plan(plan)
        .unwrap()
        .into_data()
        .unwrap()
        .map(|batch| batch.unwrap().len())
        .sum();
    // One add group and one `commitInfo` row per commit.
    assert_eq!(rows, 40);
}

// Transactions and domains: retention and limits

const RETAIN_TXNS_ONE_DAY: &str = r#"{"delta.setTransactionRetentionDuration":"interval 1 days"}"#;
const EXPIRED: Option<i64> = Some(1_700_000_001_000);

fn fresh() -> Option<i64> {
    Some(crate::utils::current_time_ms().unwrap() - 1000)
}

fn app_ids(crc: &Value) -> Vec<&str> {
    crc["setTransactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|txn| txn["appId"].as_str().unwrap())
        .collect()
}

/// A table whose transactions expire after a day: one fresh, one expired, one without
/// `lastUpdated`, and one fresh one that version 1 replaces with an expired one.
fn expiring_txns_table() -> Table {
    Table::from_commits(&[
        &format!(
            "{PROTOCOL_V1}\n{}",
            commit(
                "WRITE",
                &[
                    metadata(RETAIN_TXNS_ONE_DAY),
                    add("a", 10),
                    txn_updated_at("fresh", 1, fresh()),
                    txn_updated_at("expired", 1, EXPIRED),
                    txn_updated_at("no-timestamp", 1, None),
                    txn_updated_at("expired-newest", 1, fresh()),
                ],
            )
        ),
        &commit("WRITE", &[txn_updated_at("expired-newest", 2, EXPIRED)]),
    ])
}

/// The full CRC drops transactions expired by `delta.setTransactionRetentionDuration` after
/// reconciliation, as checkpoints do, so an expired newest transaction still hides an older one.
/// As in Delta, a transaction without `lastUpdated` expires too. Log replay keeps them all.
#[test]
fn full_crc_drops_expired_transactions() {
    let table = expiring_txns_table();
    assert_eq!(app_ids(&assert_full_crc(&table)), ["fresh"]);
    let log_replay = log_replay_crc(&table).unwrap();
    assert_eq!(
        app_ids(&log_replay),
        ["expired", "expired-newest", "fresh", "no-timestamp"]
    );
}

/// As in Delta, the incremental CRC omits `setTransactions` when the table sets a transaction
/// retention duration, since a later change of the duration would make the expiry-filtered list
/// wrong. Domains are still advanced.
#[test]
fn incremental_omits_transactions_with_retention() {
    let table = expiring_txns_table();
    table
        .snapshot_at(1)
        .write_checksum(engine().as_ref())
        .unwrap();
    table.commit(
        2,
        &commit(
            "WRITE",
            &[txn_updated_at("new", 1, fresh()), domain("d1", "{}", false)],
        ),
    );
    let crc = incremental_crc(&table, 1).unwrap();
    assert_eq!(crc.get("setTransactions"), None);
    assert_eq!(
        crc["domainMetadata"],
        json!([{"domain": "d1", "configuration": "{}", "removed": false}])
    );
    assert_eq!(crc["numFiles"], json!(1));
}

/// The newest action per key wins over the tail and the base: a domain added then removed is gone,
/// one removed then added is back, and a transaction keeps its newest version.
#[test]
fn incremental_keeps_newest_transaction_and_domain() {
    let table = Table::new(
        PROTOCOL_V2,
        &[domain("d2", "{}", false), txn("app-1", 1), add("a", 10)],
    );
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(
        1,
        &commit("WRITE", &[domain("d1", "{}", false), txn("app-1", 2)]),
    );
    table.commit(
        2,
        &commit(
            "WRITE",
            &[domain("d1", "{}", true), domain("d2", "{}", true)],
        ),
    );
    table.commit(
        3,
        &commit("WRITE", &[domain("d2", "x", false), txn("app-1", 3)]),
    );
    let crc = incremental_crc(&table, 0).unwrap();
    table.take_crc(0);
    assert_eq!(
        crc["domainMetadata"],
        json!([{"domain": "d2", "configuration": "x", "removed": false}])
    );
    assert_eq!(crc["setTransactions"][0]["version"], json!(3));
    assert_same_crc(&crc, &full_crc(&table).unwrap());
}

/// Two actions for one key in one commit can't be ordered, so the CRC omits that field.
#[test]
fn incremental_omits_a_field_with_two_actions_for_one_key_in_one_commit() {
    let table = sized_table(PROTOCOL_V1);
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(3, &commit("WRITE", &[txn("app-1", 5), txn("app-1", 6)]));
    let crc = incremental_crc(&table, 2).unwrap();
    assert_eq!(crc.get("setTransactions"), None);
    assert_eq!(crc["numFiles"], json!(2));
}

fn txns(count: usize) -> Vec<String> {
    (0..count).map(|i| txn(&format!("app-{i:03}"), 1)).collect()
}

fn domains(count: usize) -> Vec<String> {
    (0..count)
        .map(|i| domain(&format!("d{i:02}"), "{}", false))
        .collect()
}

/// The full CRC writes `setTransactions` and `domainMetadata` only within the limits, 100 and 10
/// by default as in Delta.
#[rstest]
#[case::at_limits(100, 10, true, true)]
#[case::over_txn_limit(101, 10, false, true)]
#[case::over_domain_limit(100, 11, true, false)]
#[case::far_over_both(300, 40, false, false)]
fn full_crc_bounds_transactions_and_domains(
    #[case] num_txns: usize,
    #[case] num_domains: usize,
    #[case] has_txns: bool,
    #[case] has_domains: bool,
) {
    let mut actions = txns(num_txns);
    actions.extend(domains(num_domains));
    let table = Table::new(PROTOCOL_V2, &actions);
    let crc = full_crc(&table).unwrap();
    assert_eq!(crc.get("setTransactions").is_some(), has_txns);
    assert_eq!(crc.get("domainMetadata").is_some(), has_domains);
    if has_txns {
        assert_eq!(crc["setTransactions"].as_array().unwrap().len(), num_txns);
    }
}

/// The limits are configurable.
#[test]
fn full_crc_with_custom_limits() {
    let table = Table::new(PROTOCOL_V2, &txns(3));
    let limits = CrcLimits {
        set_transactions: 2,
        ..CrcLimits::default()
    };
    let crc = super::full_crc(&table.snapshot(), engine().as_ref(), &limits).unwrap();
    assert!(matches!(
        crc.set_transaction_state,
        crate::crc::SetTransactionState::Partial(_)
    ));
    assert!(matches!(
        crc.domain_metadata_state,
        crate::crc::DomainMetadataState::Complete(_)
    ));
}

/// After the merge, the incremental CRC omits a field over its limit, and a commit with more
/// entries than the collect cap leaves the field unknown.
#[rstest]
#[case::updates_within_limit(txns(100), vec![txn("app-000", 2)], true)]
#[case::new_app_over_limit(txns(100), vec![txn("new", 1)], false)]
#[case::commit_over_cap(vec![], txns(150), false)]
fn incremental_bounds_transactions(
    #[case] base: Vec<String>,
    #[case] tail: Vec<String>,
    #[case] has_txns: bool,
) {
    let table = Table::new(PROTOCOL_V2, &base);
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(1, &commit("WRITE", &tail));
    let crc = incremental_crc(&table, 0).unwrap();
    table.take_crc(0);
    assert_eq!(crc.get("setTransactions").is_some(), has_txns);
}

/// The aggregate collects one more entry than the limit, so a group over the cap is detected
/// from its row count even though the array is full.
#[test]
fn collected_entries_stop_at_the_cap() {
    let table = Table::new(PROTOCOL_V2, &txns(150));
    let engine = engine();
    let limits = CrcLimits::default();
    let rows = full::execute(&table.snapshot(), engine.as_ref(), &limits).unwrap();
    assert_eq!(rows.txns.entries.len(), 101);
    assert!(rows.txns.dropped);
    assert!(!rows.domains.dropped);
}

// allFiles

const PARTITIONED_METADATA: &str = concat!(
    r#"{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","#,
    r#""format":{"provider":"parquet","options":{}},"#,
    r#""schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"value\","#,
    r#"\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"p\","#,
    r#"\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","#,
    r#""partitionColumns":["p"],"configuration":{"delta.enableDeletionVectors":"true"},"#,
    r#""createdTime":1700000000000}}"#,
);

const STATS: &str = concat!(
    r#"{"numRecords":3,"minValues":{"value":1},"#,
    r#""maxValues":{"value":3},"nullCount":{"value":0}}"#,
);

/// An add with a partition value, stats and tags.
fn rich_add(path: &str, partition: Option<&str>, size: i64) -> String {
    json!({"add": {
        "path": path,
        "partitionValues": {"p": partition},
        "size": size,
        "modificationTime": 1_700_000_000_000i64,
        "dataChange": true,
        "stats": STATS,
        "tags": {"INSERTION_TIME": "1700000000000000", "EMPTY": null}
    }})
    .to_string()
}

fn files(count: usize) -> Vec<String> {
    (0..count).map(|i| add(&format!("f{i:03}"), 100)).collect()
}

/// The full CRC writes the live adds as `allFiles`: every field as committed, a NULL partition
/// value as JSON null, from commit files and from a checkpoint.
#[rstest]
#[case::commits(false)]
#[case::checkpoint(true)]
fn full_crc_writes_all_files(#[case] checkpoint: bool) {
    let table = Table::from_commits(&[&format!(
        "{PROTOCOL_DV}\n{}",
        commit(
            "WRITE",
            &[
                PARTITIONED_METADATA.to_owned(),
                rich_add("a", Some("x"), 10),
                rich_add("b", None, 20),
                add_with_dv("c", 30, 4),
            ]
        )
    )]);
    table.commit(1, &commit("DELETE", &[remove_with_dv("c", 30, 4)]));
    table.commit(2, &commit("WRITE", &[rich_add("d", Some("y"), 40)]));
    if checkpoint {
        table.checkpoint(None);
    }
    // Read the file as written: the tests' CRC normalization drops NULLs.
    let engine = engine();
    let snapshot = table.snapshot();
    let crc = full::build_crc(&snapshot, engine.as_ref(), &CrcLimits::default()).unwrap();
    super::write_crc(&snapshot, engine.as_ref(), &crc).unwrap();
    let crc: Value = serde_json::from_slice(&fs::read(table.crc_path(2)).unwrap()).unwrap();
    assert_all_files_are_live(&table, &crc);
    let files = crc["allFiles"].as_array().unwrap();
    assert_eq!(files.len(), 3);
    assert_eq!(
        files[1],
        json!({
            "path": "b",
            "partitionValues": {"p": null},
            "size": 20,
            "modificationTime": 1700000000000i64,
            "dataChange": true,
            "stats": STATS,
            "tags": {"EMPTY": null, "INSERTION_TIME": "1700000000000000"},
        })
    );
    assert_eq!(files[0]["partitionValues"], json!({"p": "x"}));
}

/// Kernel reads back the `allFiles` it writes, NULL partition values and tags included.
#[test]
fn written_all_files_round_trip() {
    let table = Table::from_commits(&[&format!(
        "{PROTOCOL_DV}\n{}",
        commit(
            "WRITE",
            &[PARTITIONED_METADATA.to_owned(), rich_add("b", None, 20)]
        )
    )]);
    let engine = engine();
    let snapshot = table.snapshot();
    let crc = full::build_crc(&snapshot, engine.as_ref(), &CrcLimits::default()).unwrap();
    super::write_crc(&snapshot, engine.as_ref(), &crc).unwrap();
    let read = Crc::try_from_json_bytes(&fs::read(table.crc_path(0)).unwrap(), 0).unwrap();
    assert_eq!(read.all_files, crc.all_files);
    let tags = read.all_files.unwrap()[0].tags.clone().unwrap();
    assert_eq!(tags.get("EMPTY"), Some(&None));
}

/// `allFiles` is written up to the limit, 50 by default as in Delta, and for an empty table.
#[rstest]
#[case::empty(0, true)]
#[case::at_limit(50, true)]
#[case::over_limit(51, false)]
fn full_crc_bounds_all_files(#[case] count: usize, #[case] has_files: bool) {
    let table = Table::new(PROTOCOL_V1, &files(count));
    let crc = full_crc(&table).unwrap();
    assert_eq!(crc.get("allFiles").is_some(), has_files);
    assert_eq!(crc["numFiles"], json!(count));
}

/// Without a previous CRC, the full plan collects `allFiles` only for small logs and tables that
/// write stats to checkpoints, index at most 32 columns and don't use adaptive metadata.
#[rstest]
#[case::log_too_large(r#"{}"#, 1, false)]
#[case::too_many_indexed_columns(r#"{"delta.dataSkippingNumIndexedCols":"33"}"#, u64::MAX, false)]
#[case::all_columns_indexed(r#"{"delta.dataSkippingNumIndexedCols":"-1"}"#, u64::MAX, false)]
#[case::no_checkpoint_stats(
    concat!(
        r#"{"delta.checkpoint.writeStatsAsJson":"false","#,
        r#""delta.checkpoint.writeStatsAsStruct":"false"}"#,
    ),
    u64::MAX,
    false
)]
#[case::default_settings(r#"{}"#, CrcLimits::default().all_files_max_log_bytes, true)]
fn full_plan_collects_all_files_only_when_supported(
    #[case] configuration: &str,
    #[case] max_log_bytes: u64,
    #[case] has_files: bool,
) {
    let mut actions = vec![metadata(configuration)];
    actions.extend(files(3));
    let table = Table::from_commits(&[&format!("{PROTOCOL_V1}\n{}", commit("WRITE", &actions))]);
    let limits = CrcLimits {
        all_files_max_log_bytes: max_log_bytes,
        ..CrcLimits::default()
    };
    let crc = super::full_crc(&table.snapshot(), engine().as_ref(), &limits).unwrap();
    assert_eq!(crc.all_files.is_some(), has_files);
}

/// With the previous version's CRC, its file count decides whether the full plan collects
/// `allFiles`, whatever the log size: fewer files than 10 times the limit collect them.
#[rstest]
#[case::few_previous_files(9, 0, true)]
#[case::many_previous_files(10, u64::MAX, false)]
fn full_plan_collects_all_files_by_previous_file_count(
    #[case] previous_files: usize,
    #[case] max_log_bytes: u64,
    #[case] has_files: bool,
) {
    let table = Table::new(PROTOCOL_V1, &files(previous_files));
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    let removes: Vec<_> = (1..previous_files)
        .map(|i| remove(&format!("f{i:03}"), 100))
        .collect();
    table.commit(1, &commit("DELETE", &removes));
    let limits = CrcLimits {
        all_files: 1,
        all_files_max_log_bytes: max_log_bytes,
        ..CrcLimits::default()
    };
    let snapshot = table.snapshot();
    assert_eq!(snapshot.base_crc().map(|crc| crc.version), Some(0));
    let crc = super::full_crc(&snapshot, engine().as_ref(), &limits).unwrap();
    assert_eq!(crc.all_files.is_some(), has_files);
}

/// A checkpoint without JSON stats has nothing to write as the adds' stats, so the full plan over
/// it omits `allFiles`.
#[test]
fn full_crc_omits_all_files_over_a_checkpoint_without_json_stats() {
    let mut actions = vec![metadata(concat!(
        r#"{"delta.checkpoint.writeStatsAsJson":"false","#,
        r#""delta.checkpoint.writeStatsAsStruct":"true"}"#,
    ))];
    actions.extend(files(3));
    let table = Table::from_commits(&[&format!("{PROTOCOL_V1}\n{}", commit("WRITE", &actions))]);
    table.checkpoint(None);
    let crc = full_crc(&table).unwrap();
    assert_eq!(crc.get("allFiles"), None);
    assert_eq!(crc["numFiles"], json!(3));
}

/// From a base with `allFiles`, the incremental CRC replays the tail over them: new files, removes,
/// a DV update and a stats re-add, which replaces the base's entry though it counts nothing.
#[test]
fn incremental_advances_all_files() {
    let table = Table::new(
        PROTOCOL_DV,
        &[add("a", 10), add("b", 20), add_with_dv("c", 30, 2)],
    );
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    table.commit(1, &commit("WRITE", &[add("d", 40)]));
    table.commit(2, &commit("DELETE", &[remove("a", 10)]));
    table.commit(
        3,
        &commit(
            "DELETE",
            &[remove_with_dv("c", 30, 2), add_with_dv("c", 30, 5)],
        ),
    );
    let restat = concat!(
        r#"{"add":{"path":"b","partitionValues":{},"size":20,"modificationTime":1700000000000,"#,
        r#""dataChange":false,"stats":"{\"numRecords\":7}"}}"#,
    );
    table.commit(4, &commit("COMPUTE STATS", &[restat.to_owned()]));
    let crc = incremental_crc(&table, 0).unwrap();
    table.take_crc(0);
    let files = crc["allFiles"].as_array().unwrap();
    assert_eq!(files.len(), 3);
    assert_eq!(files[0]["stats"], json!(r#"{"numRecords":7}"#));
    assert_eq!(files[1]["deletionVector"]["cardinality"], json!(5));
    assert_same_crc(&crc, &full_crc(&table).unwrap());
}

/// As in Delta, a commit that starts or ends with more files than the limit, or a commit with more
/// adds than the collect cap, drops `allFiles`; so does a schema change. A base without them has
/// none to advance.
#[rstest]
#[case::grows_over_limit(vec![commit("WRITE", &files(51)[1..])], false)]
#[case::shrinks_back_under(
    vec![commit("WRITE", &files(51)[1..]), commit("DELETE", &[remove("f050", 100)])],
    false
)]
#[case::stays_at_limit(vec![commit("WRITE", &files(50)[1..])], true)]
#[case::schema_change(
    vec![commit("WRITE", &[metadata("{}").replace(r#"\"value\""#, r#"\"renamed\""#)])],
    false
)]
fn incremental_drops_all_files_over_the_limit(#[case] tail: Vec<String>, #[case] has_files: bool) {
    let table = Table::new(PROTOCOL_V1, &files(1));
    write_full_crc(&table.snapshot(), engine().as_ref()).unwrap();
    for (offset, contents) in tail.iter().enumerate() {
        table.commit(offset + 1, contents);
    }
    let base = Crc::try_from_json_bytes(&fs::read(table.crc_path(0)).unwrap(), 0).unwrap();
    assert!(base.all_files.is_some());
    let crc = super::incremental_crc(
        &table.snapshot(),
        engine().as_ref(),
        &base,
        &CrcLimits::default(),
    )
    .unwrap();
    assert_eq!(crc.all_files.is_some(), has_files);
}
