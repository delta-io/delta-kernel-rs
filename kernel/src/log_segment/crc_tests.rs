//! Tests for P&M replay and ICT reads with CRC files.
//!
//! Each test sets up an in-memory Delta log with V2 checkpoint JSONs, commit files, and CRC files,
//! then verifies that Protocol & Metadata loading and ICT reads resolve correctly.

use std::collections::HashMap;
use std::sync::Arc;
#[cfg(feature = "adaptive-metadata-in-dev")]
use std::sync::LazyLock;

use rstest::rstest;
use serde_json::{Value, json};
use test_utils::delta_path_for_version;
use url::Url;

use super::LogSegment;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{CheckpointAction, LastManifestCommit};
use crate::actions::{DomainMetadata, Format, Metadata, Protocol, SetTransaction};
use crate::crc::{
    Crc, DomainMetadataState, FileSizeHistogram, FileStats, FileStatsState, SetTransactionState,
    try_read_crc_file,
};
use crate::engine::CancellableEngine;
use crate::engine::sync::SyncEngine;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::metrics::SnapshotLoadMetricContext;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::path::ParsedLogPath;
use crate::snapshot::{IncrementalReplay, SnapshotBuilder, SnapshotRef};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_configuration::TableConfiguration;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::table_features::TableFeature;
use crate::unit_test_utils::TestCancellationToken;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::adaptive_metadata_fixtures::last_manifest_commit_info;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::{
    adaptive_metadata_table_configuration, test_schema_flat_with_column_mapping,
};
use crate::utils::FoldWithOption as _;
use crate::{Engine, KernelError, KernelResult, Snapshot, Version};

// ============================================================================
// Expected values
// ============================================================================

const SCHEMA_STRING: &str = r#"{"type":"struct","fields":[{"name":"id","type":"integer","nullable":true,"metadata":{}},{"name":"val","type":"string","nullable":true,"metadata":{}}]}"#;

const COMMIT_INFO_TIMESTAMP: i64 = 1587968586154;
const DEFAULT_OPERATION: &str = "TEST_OP";

fn protocol_a() -> Protocol {
    Protocol::try_new_modern(["v2Checkpoint"], ["v2Checkpoint"]).unwrap()
}

fn protocol_b() -> Protocol {
    Protocol::try_new_modern(
        ["v2Checkpoint", "deletionVectors"],
        ["v2Checkpoint", "deletionVectors"],
    )
    .unwrap()
}

fn protocol_c() -> Protocol {
    Protocol::try_new_modern(
        ["v2Checkpoint", "deletionVectors", "timestampNtz"],
        ["v2Checkpoint", "deletionVectors", "timestampNtz"],
    )
    .unwrap()
}

fn protocol_ict() -> Protocol {
    Protocol::try_new_modern(["v2Checkpoint"], ["v2Checkpoint", "inCommitTimestamp"]).unwrap()
}

fn metadata_a() -> Metadata {
    Metadata::new_unchecked(
        "aaa",
        None,
        None,
        Format::default(),
        SCHEMA_STRING,
        vec![],
        Some(1587968585495),
        HashMap::new(),
    )
}

fn metadata_b() -> Metadata {
    Metadata::new_unchecked(
        "bbb",
        None,
        None,
        Format::default(),
        SCHEMA_STRING,
        vec![],
        Some(1587968585495),
        HashMap::new(),
    )
}

fn metadata_ict() -> Metadata {
    Metadata::new_unchecked(
        "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
        None,
        None,
        Format::default(),
        SCHEMA_STRING,
        vec![],
        Some(1587968585495),
        HashMap::from([(
            "delta.enableInCommitTimestamps".to_string(),
            "true".to_string(),
        )]),
    )
}

// ============================================================================
// Action JSON helpers
// ============================================================================

fn create_table_actions() -> Vec<serde_json::Value> {
    vec![
        commit_info("CREATE", None),
        protocol(protocol_a()),
        metadata(metadata_a()),
    ]
}

fn create_table_actions_with_ict() -> Vec<serde_json::Value> {
    vec![
        commit_info("CREATE", None),
        protocol(protocol_ict()),
        metadata(metadata_a()),
    ]
}

/// A commitInfo action with the given operation and optional in-commit timestamp.
fn commit_info(op: &str, ict: Option<i64>) -> serde_json::Value {
    let mut obj = json!({"commitInfo": {"timestamp": COMMIT_INFO_TIMESTAMP, "operation": op}});
    if let Some(ict) = ict {
        obj["commitInfo"]["inCommitTimestamp"] = json!(ict);
    }
    obj
}

fn protocol(p: Protocol) -> serde_json::Value {
    json!({"protocol": serde_json::to_value(&p).unwrap()})
}

fn metadata(m: Metadata) -> serde_json::Value {
    json!({"metaData": serde_json::to_value(&m).unwrap()})
}

// A `checkpoint` action carrying `p` and `m` at `checkpoint_version`.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn amt_checkpoint_action(checkpoint_version: i64, p: Protocol, m: Metadata) -> Value {
    json!({ "checkpoint": [
        { "checkpointMetadata": { "version": checkpoint_version } },
        { "contentRoot": { "path": "metadata/root.parquet", "sizeInBytes": 1, "version": checkpoint_version } },
        { "protocol": serde_json::to_value(&p).unwrap() },
        { "metaData": serde_json::to_value(&m).unwrap() },
    ] })
}

// A manifest commit's actions: a `commitInfo` whose `lastManifestCommit` names `version` and
// `content_root_version`, then `actions`, then a checkpoint action at `content_root_version`
// carrying `protocol` and `metadata`.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn manifest_commit_actions(
    version: u64,
    content_root_version: i64,
    protocol: Protocol,
    metadata: Metadata,
    actions: impl IntoIterator<Item = Value>,
) -> Vec<Value> {
    let commit_info = last_manifest_commit_info(version as i64, content_root_version);
    let checkpoint = amt_checkpoint_action(content_root_version, protocol, metadata);
    [commit_info]
        .into_iter()
        .chain(actions)
        .chain([checkpoint])
        .collect()
}

fn add(path: &str, size: i64) -> serde_json::Value {
    json!({"add": {
        "path": path,
        "size": size,
        "partitionValues": {},
        "modificationTime": 0,
        "dataChange": true,
    }})
}

fn remove(path: &str, size: Option<i64>) -> serde_json::Value {
    let mut obj = json!({"remove": {
        "path": path,
        "dataChange": true,
        "deletionTimestamp": 0,
    }});
    if let Some(s) = size {
        obj["remove"]["size"] = json!(s);
    }
    obj
}

fn deletion_vector(cardinality: i64) -> serde_json::Value {
    json!({
        "storageType": "u",
        "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 1,
        "sizeInBytes": 36,
        "cardinality": cardinality,
    })
}

fn add_with_dv(path: &str, size: i64, cardinality: i64) -> serde_json::Value {
    let mut action = add(path, size);
    action["add"]["deletionVector"] = deletion_vector(cardinality);
    action
}

/// A Remove with `extendedFileMetadata`, as Delta writers emit it, so it carries the removed file's
/// deletion vector, if any.
fn remove_extended(path: &str, size: i64, cardinality: Option<i64>) -> serde_json::Value {
    let mut action = remove(path, Some(size));
    action["remove"]["extendedFileMetadata"] = json!(true);
    action["remove"]["partitionValues"] = json!({});
    if let Some(cardinality) = cardinality {
        action["remove"]["deletionVector"] = deletion_vector(cardinality);
    }
    action
}

fn create_dv_table_actions() -> Vec<serde_json::Value> {
    vec![
        commit_info("CREATE", None),
        protocol(protocol_b()),
        metadata(metadata_dv_enabled()),
    ]
}

/// [`metadata_a`] with deletion vectors enabled, so the CRC tracks DV statistics.
fn metadata_dv_enabled() -> Metadata {
    Metadata::new_unchecked(
        "aaa",
        None,
        None,
        Format::default(),
        SCHEMA_STRING,
        vec![],
        Some(1587968585495),
        HashMap::from([(
            "delta.enableDeletionVectors".to_string(),
            "true".to_string(),
        )]),
    )
}

fn domain_metadata(domain: &str, configuration: &str) -> serde_json::Value {
    json!({"domainMetadata": {
        "domain": domain,
        "configuration": configuration,
        "removed": false,
    }})
}

fn domain_metadata_tombstone(domain: &str) -> serde_json::Value {
    json!({"domainMetadata": {
        "domain": domain,
        "configuration": "",
        "removed": true,
    }})
}

fn set_txn(app_id: &str, version: i64, last_updated: Option<i64>) -> serde_json::Value {
    let mut obj = json!({"txn": {"appId": app_id, "version": version}});
    if let Some(lu) = last_updated {
        obj["txn"]["lastUpdated"] = json!(lu);
    }
    obj
}

fn crc_json(
    protocol: &Protocol,
    metadata: &Metadata,
    ict: Option<i64>,
    file_sizes: &[i64],
    last_manifest_commit: Option<Value>,
) -> serde_json::Value {
    let total_bytes: i64 = file_sizes.iter().sum();
    let num_files = file_sizes.len() as i64;
    let mut obj = json!({
        "tableSizeBytes": total_bytes,
        "numFiles": num_files,
        "numMetadata": 1,
        "numProtocol": 1,
        "metadata": serde_json::to_value(metadata).unwrap(),
        "protocol": serde_json::to_value(protocol).unwrap(),
    });
    if !file_sizes.is_empty() {
        let mut hist = FileSizeHistogram::create_default();
        for &s in file_sizes {
            hist.insert(s).unwrap();
        }
        obj["fileSizeHistogram"] = serde_json::to_value(&hist).unwrap();
    }
    if let Some(ict) = ict {
        obj["inCommitTimestampOpt"] = json!(ict);
    }
    if let Some(last_manifest_commit) = last_manifest_commit {
        obj["lastManifestCommit"] = last_manifest_commit;
    }
    obj
}

// ============================================================================
// CrcReadTest builder
// ============================================================================

/// Operations that can be applied to an in-memory Delta log.
enum Op {
    V2Checkpoint {
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        actions: Vec<serde_json::Value>,
    },
    Commit {
        version: u64,
        actions: Vec<serde_json::Value>,
    },
    Crc {
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        ict: Option<i64>,
        file_sizes: Vec<i64>,
        last_manifest_commit: Option<Value>,
    },
    CorruptCrc {
        version: u64,
    },
}

/// Declarative test builder: accumulate log operations, then build and assert.
struct CrcReadTest {
    ops: Vec<Op>,
}

impl CrcReadTest {
    fn new() -> Self {
        Self { ops: vec![] }
    }

    fn v2_checkpoint(self, version: u64, protocol: Protocol, metadata: Metadata) -> Self {
        self.v2_checkpoint_with_actions(version, protocol, metadata, [])
    }

    /// Write a V2 checkpoint that also holds `actions`, such as the live Add actions.
    fn v2_checkpoint_with_actions(
        mut self,
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        actions: impl IntoIterator<Item = serde_json::Value>,
    ) -> Self {
        self.ops.push(Op::V2Checkpoint {
            version,
            protocol,
            metadata,
            actions: actions.into_iter().collect(),
        });
        self
    }

    /// Write a commit file containing exactly the given actions, in order.
    fn commit(
        mut self,
        version: u64,
        actions: impl IntoIterator<Item = serde_json::Value>,
    ) -> Self {
        let actions: Vec<serde_json::Value> = actions.into_iter().collect();
        self.ops.push(Op::Commit { version, actions });
        self
    }

    /// Write a manifest commit: a `commitInfo` whose `lastManifestCommit` names this commit and
    /// `content_root_version`, then `actions`, then a checkpoint action at `content_root_version`
    /// carrying `protocol` and `metadata`. A commit that changes P&M must also pass them in
    /// `actions`, as top-level actions.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn manifest_commit(
        self,
        version: u64,
        content_root_version: i64,
        protocol: Protocol,
        metadata: Metadata,
        actions: impl IntoIterator<Item = serde_json::Value>,
    ) -> Self {
        self.commit(
            version,
            manifest_commit_actions(version, content_root_version, protocol, metadata, actions),
        )
    }

    fn crc(
        self,
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        ict: impl Into<Option<i64>>,
    ) -> Self {
        self.crc_with_files(version, protocol, metadata, ict, &[])
    }

    /// Write a CRC file whose on-disk `fileSizeHistogram` is built from `file_sizes`.
    fn crc_with_files(
        self,
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        ict: impl Into<Option<i64>>,
        file_sizes: &[i64],
    ) -> Self {
        self.push_crc(version, protocol, metadata, ict.into(), file_sizes, None)
    }

    /// Write a CRC file that also carries `last_manifest_commit`.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn crc_with_last_manifest_commit(
        self,
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        ict: impl Into<Option<i64>>,
        last_manifest_commit: LastManifestCommit,
    ) -> Self {
        let last_manifest_commit = serde_json::to_value(last_manifest_commit).unwrap();
        self.push_crc(
            version,
            protocol,
            metadata,
            ict.into(),
            &[],
            Some(last_manifest_commit),
        )
    }

    fn push_crc(
        mut self,
        version: u64,
        protocol: Protocol,
        metadata: Metadata,
        ict: Option<i64>,
        file_sizes: &[i64],
        last_manifest_commit: Option<Value>,
    ) -> Self {
        self.ops.push(Op::Crc {
            version,
            protocol,
            metadata,
            ict,
            file_sizes: file_sizes.to_vec(),
            last_manifest_commit,
        });
        self
    }

    fn corrupt_crc(mut self, version: u64) -> Self {
        self.ops.push(Op::CorruptCrc { version });
        self
    }

    /// Execute all operations, returning a built test that can be asserted against.
    async fn build(self) -> BuiltCrcTest {
        Self::validate_ops(&self.ops);

        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///").unwrap();
        let engine = SyncEngine::new_with_store(store.clone());

        for op in self.ops {
            match op {
                Op::Commit { version, actions } => {
                    let content = actions
                        .iter()
                        .map(|a| a.to_string())
                        .collect::<Vec<_>>()
                        .join("\n");
                    put(&store, version, "json", &content).await;
                }
                Op::Crc {
                    version,
                    ref protocol,
                    ref metadata,
                    ict,
                    ref file_sizes,
                    last_manifest_commit,
                } => {
                    let crc = crc_json(protocol, metadata, ict, file_sizes, last_manifest_commit);
                    put(&store, version, "crc", &crc.to_string()).await;
                }
                Op::CorruptCrc { version } => {
                    put(&store, version, "crc", "CORRUPT_CRC_DATA").await;
                }
                Op::V2Checkpoint {
                    version,
                    protocol: p,
                    metadata: m,
                    actions,
                } => {
                    const V2_CKPT_SUFFIX: &str =
                        "checkpoint.00000000-0000-0000-0000-000000000000.json";
                    let content = [protocol(p), metadata(m)]
                        .into_iter()
                        .chain(actions)
                        .chain([json!({"checkpointMetadata": {"version": 2}})])
                        .map(|action| action.to_string())
                        .collect::<Vec<_>>()
                        .join("\n");
                    put(&store, version, V2_CKPT_SUFFIX, &content).await;
                }
            }
        }

        BuiltCrcTest { engine, url }
    }

    /// Asserts the accumulated ops are valid before `build()` writes anything.
    fn validate_ops(ops: &[Op]) {
        let mut prev: Option<u64> = None;
        for op in ops {
            if let Op::Commit { version, actions } = op {
                // Each commit must contain at least one action.
                assert!(
                    !actions.is_empty(),
                    "commit(v{version}, []): a commit must contain at least one action",
                );
                // Commit versions must be strictly increasing (and therefore unique).
                if let Some(p) = prev {
                    assert!(
                        *version > p,
                        "commit(v{version}): commits must be added in strictly increasing \
                         version order (previous commit was at v{p})",
                    );
                }
                prev = Some(*version);
            }
        }
    }
}

struct BuiltCrcTest {
    engine: SyncEngine,
    url: Url,
}

impl BuiltCrcTest {
    /// Construct a `LogSegment` directly from the store state (no `Snapshot`) and run
    /// `build_crc_from_base` against `base`.
    fn incrementally_build_crc(&self, base: &Crc) -> KernelResult<Crc> {
        let storage = self.engine.storage_handler();
        let log_root = self.url.join("_delta_log/").unwrap();
        let log_segment =
            LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], None, None).unwrap();
        log_segment.build_crc_from_base(&self.engine, base)
    }

    /// List with the fixture engine, then read the CRC with `engine` and `in_memory_base`.
    fn pick_latest_base_crc(
        &self,
        engine: &dyn Engine,
        in_memory_base: Option<&Arc<Crc>>,
    ) -> KernelResult<Option<Version>> {
        let storage = self.engine.storage_handler();
        let log_root = self.url.join("_delta_log/").unwrap();
        let log_segment =
            LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], None, None).unwrap();
        Ok(log_segment
            .pick_latest_base_crc(
                engine,
                in_memory_base,
                &crate::metrics::SnapshotLoadMetricContext::for_test(),
            )?
            .map(|c| c.version))
    }

    /// Read the on-disk CRC at `version` from this test's log.
    fn read_crc_at(&self, version: u64) -> KernelResult<Crc> {
        try_read_crc_file(
            &self.engine,
            &ParsedLogPath::create_parsed_crc(&self.url, version),
            &crate::metrics::SnapshotLoadMetricContext::for_test(),
        )
    }

    /// Build a snapshot at `version` (or latest if `None`) under `mode`, returning it
    /// alongside a human-readable label like `"v2"` or `"latest"`.
    fn snapshot_at_with_replay(
        &self,
        version: Option<u64>,
        mode: IncrementalReplay,
    ) -> (SnapshotRef, String) {
        let snapshot = Snapshot::builder_for(self.url.clone())
            .with_incremental_crc_replay(mode)
            .fold_with(version, SnapshotBuilder::at_version)
            .build(&self.engine)
            .unwrap();
        let label = version.map_or("latest".to_string(), |v| format!("v{v}"));
        (snapshot, label)
    }

    /// Build a snapshot at `version` with no incremental CRC replay (the `Disabled` default).
    fn snapshot_at(&self, version: Option<u64>) -> (SnapshotRef, String) {
        self.snapshot_at_with_replay(version, IncrementalReplay::Disabled)
    }

    fn snapshot_latest_with_replay(&self, mode: IncrementalReplay) -> SnapshotRef {
        self.snapshot_at_with_replay(None, mode).0
    }

    /// Build a snapshot at `from_version`, then incrementally advance it to latest under `mode`.
    fn snapshot_from(&self, from_version: u64, mode: IncrementalReplay) -> SnapshotRef {
        let base = Snapshot::builder_for(self.url.clone())
            .at_version(from_version)
            .build(&self.engine)
            .unwrap();
        Snapshot::builder_from(base)
            .with_incremental_crc_replay(mode)
            .build(&self.engine)
            .unwrap()
    }

    fn assert_p_m(
        &self,
        version: impl Into<Option<u64>>,
        expected_protocol: &Protocol,
        expected_metadata: &Metadata,
    ) {
        let version = version.into();
        // Protocol and Metadata must resolve identically regardless of the CRC replay budget
        // (no advance / bounded advance / unbounded advance), so assert across the spectrum.
        for mode in [
            IncrementalReplay::Disabled,
            IncrementalReplay::UpToCommits(2),
            IncrementalReplay::Unlimited,
        ] {
            let (snapshot, label) = self.snapshot_at_with_replay(version, mode);
            let table_config = snapshot.table_configuration();
            assert_eq!(
                table_config.protocol(),
                expected_protocol,
                "Protocol mismatch at {label} ({mode:?})"
            );
            assert_eq!(
                table_config.metadata(),
                expected_metadata,
                "Metadata mismatch at {label} ({mode:?})"
            );
        }
    }

    fn assert_ict(&self, version: impl Into<Option<u64>>, expected_ict: Option<i64>) {
        let (snapshot, label) = self.snapshot_at(version.into());
        let ict = snapshot
            .reader()
            .get_in_commit_timestamp(&self.engine)
            .unwrap();
        assert_eq!(ict, expected_ict, "ICT mismatch at {label}");
    }

    /// Lists the log, reads the latest on-disk CRC, and runs the unchecked P&M replay, returning
    /// the latest AMT `checkpoint` action it captured, if any.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    fn captured_checkpoint_action(&self) -> Option<Arc<CheckpointAction>> {
        let storage = self.engine.storage_handler();
        let log_root = self.url.join("_delta_log/").unwrap();
        let log_segment =
            LogSegment::for_snapshot_impl(storage.as_ref(), log_root, vec![], None, None).unwrap();
        let crc = log_segment
            .read_latest_crc(&self.engine, &SnapshotLoadMetricContext::for_test())
            .unwrap();
        log_segment
            .read_protocol_metadata_opt(&self.engine, crc.as_ref())
            .unwrap()
            .captured_checkpoint_action
    }
}

async fn put(store: &InMemory, version: u64, suffix: &str, content: &str) {
    store
        .put(
            &delta_path_for_version(version, suffix),
            content.as_bytes().to_vec().into(),
        )
        .await
        .unwrap();
}

// TODO: Time travel tests
// TODO: Log compaction tests
// TODO: build_from tests
// TODO: _last_checkpoint tests

// ============================================================================
// Tests: Baseline (no CRC)
// ============================================================================

#[tokio::test]
async fn test_get_p_m_from_delta_no_checkpoint() {
    CrcReadTest::new()
        .commit(
            0, // <-- P & M from here
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(protocol_a()),
                metadata(metadata_a()),
            ],
        )
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_a(), &metadata_a());
}

#[tokio::test]
async fn test_get_p_and_m_from_different_deltas() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(
            1, // <-- P from here
            [commit_info(DEFAULT_OPERATION, None), protocol(protocol_b())],
        )
        .commit(
            2, // <-- M from here
            [commit_info(DEFAULT_OPERATION, None), metadata(metadata_b())],
        )
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_b());
}

#[tokio::test]
async fn test_get_p_m_from_checkpoint() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a()) // <-- P & M from here
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_a(), &metadata_a());
}

#[tokio::test]
async fn test_get_p_m_from_delta_after_checkpoint() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(
            1, // <-- P & M from here
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(protocol_b()),
                metadata(metadata_b()),
            ],
        )
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_b());
}

// ============================================================================
// Tests: CRC at target version
// ============================================================================

#[tokio::test]
async fn test_get_p_m_from_crc_at_target() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .crc(2, protocol_b(), metadata_b(), None) // <-- P & M from here
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_b());
}

#[tokio::test]
async fn test_crc_preferred_over_delta_at_target() {
    // The P & M for the 002.crc and 002.json should NOT be different in practice.
    // We only do this for this test so we can differentiate which P & M is used.
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(
            2, // <-- P from here
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(protocol_b()),
                metadata(metadata_a()),
            ],
        )
        .crc(2, protocol_c(), metadata_b(), None) // <-- P & M from here
        .build()
        .await
        .assert_p_m(None, &protocol_c(), &metadata_b());
}

#[tokio::test]
async fn test_corrupt_crc_at_target_falls_back() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a()) // <-- P & M from here
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .corrupt_crc(2) // <-- Corrupt! Fall back to replay.
        .build()
        .await
        .assert_p_m(None, &protocol_a(), &metadata_a());
}

#[tokio::test]
async fn test_crc_wins_over_checkpoint() {
    // The P & M for the 002.crc and the v2 checkpoint should NOT be different in practice.
    // We only do this for this test so we can differentiate which P & M is used.
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .v2_checkpoint(2, protocol_a(), metadata_a())
        .crc(2, protocol_b(), metadata_b(), None) // <-- P & M from here
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_b());
}

#[tokio::test]
async fn test_checkpoint_on_corrupt_crc() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .v2_checkpoint(2, protocol_a(), metadata_a()) // <-- P & M from here
        .corrupt_crc(2) // <-- Corrupt! Fall back to replay.
        .build()
        .await
        .assert_p_m(None, &protocol_a(), &metadata_a());
}

// ============================================================================
// Tests: CRC at version < target
// ============================================================================

#[tokio::test]
async fn test_crc_at_earlier_version() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .crc(1, protocol_b(), metadata_b(), None) // <-- P & M from here
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_b());
}

#[tokio::test]
async fn test_get_p_from_newer_delta_over_older_crc() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .crc(1, protocol_b(), metadata_b(), None) // <-- M from here
        .commit(
            2,
            [commit_info(DEFAULT_OPERATION, None), protocol(protocol_c())],
        )
        .build()
        .await
        .assert_p_m(None, &protocol_c(), &metadata_b());
}

#[tokio::test]
async fn test_get_m_from_newer_delta_over_older_crc() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .crc(1, protocol_b(), metadata_b(), None) // <-- P from here
        .commit(
            2, // <-- M from here
            [commit_info(DEFAULT_OPERATION, None), metadata(metadata_a())],
        )
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_a());
}

// A lagging checkpoint action (nested version below the CRC) must not override the CRC's newer
// P&M in a CRC-seeded pruned replay. v1 changes P&M via top-level actions (matching the CRC); v2
// is a manifest commit whose checkpoint action snapshots the older v0 P&M.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn test_lagging_checkpoint_action_defers_to_crc_pm() {
    let crc_config =
        adaptive_metadata_table_configuration(test_schema_flat_with_column_mapping(), &[]);
    let checkpoint_config = adaptive_metadata_table_configuration(
        test_schema_flat_with_column_mapping(),
        &[TableFeature::TimestampWithoutTimezone],
    );
    CrcReadTest::new()
        .commit(
            0,
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(checkpoint_config.protocol().clone()),
                metadata(checkpoint_config.metadata().clone()),
            ],
        )
        .commit(
            1,
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(crc_config.protocol().clone()),
                metadata(crc_config.metadata().clone()),
            ],
        )
        .crc(
            1,
            crc_config.protocol().clone(),
            crc_config.metadata().clone(),
            None,
        )
        .manifest_commit(
            2,
            0,
            checkpoint_config.protocol().clone(),
            checkpoint_config.metadata().clone(),
            [],
        )
        .build()
        .await
        .assert_p_m(None, crc_config.protocol(), crc_config.metadata());
}

// A CRC-seeded pruned replay captures the latest checkpoint action only when it reads the pointed
// manifest commit, which must be after the CRC. Otherwise the snapshot follows the newest commit's
// pointer.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest]
#[case::pointed_commit_after_crc(pm_commit_actions(), self_pointing_manifest_commit(1), 1)]
#[case::pointed_commit_at_crc(
    self_pointing_manifest_commit(0),
    vec![last_manifest_commit_info(0, 0)],
    0
)]
#[tokio::test]
async fn test_crc_seeded_replay_follows_pointer_to_checkpoint_action(
    #[case] v0: Vec<Value>,
    #[case] v1: Vec<Value>,
    #[case] pointed_version: i64,
) {
    let config = &*POINTER_TEST_CONFIG;
    let test = CrcReadTest::new()
        .commit(0, v0)
        .crc(
            0,
            config.protocol().clone(),
            config.metadata().clone(),
            1000, // AMT config enables ICT, so the CRC must carry an inCommitTimestampOpt.
        )
        .commit(1, v1)
        .build()
        .await;
    test.assert_p_m(None, config.protocol(), config.metadata());
    // Replay projects checkpoint actions only from the commits after the CRC.
    let expected_captured_version = (pointed_version > 0).then_some(pointed_version);
    assert_eq!(
        test.captured_checkpoint_action()
            .map(|action| action.version),
        expected_captured_version,
    );
    let (snapshot, _) = test.snapshot_at(None);
    let action = snapshot.latest_checkpoint_action(&test.engine).unwrap();
    assert_eq!(action.map(|action| action.version), Some(pointed_version));
}

// One config shared by a test's cases and body, since each new config gets a fresh Metadata id.
#[cfg(feature = "adaptive-metadata-in-dev")]
static POINTER_TEST_CONFIG: LazyLock<TableConfiguration> = LazyLock::new(|| {
    adaptive_metadata_table_configuration(test_schema_flat_with_column_mapping(), &[])
});

// A commit carrying commitInfo and [`POINTER_TEST_CONFIG`]'s P&M as top-level actions.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn pm_commit_actions() -> Vec<Value> {
    let config = &*POINTER_TEST_CONFIG;
    vec![
        commit_info(DEFAULT_OPERATION, None),
        protocol(config.protocol().clone()),
        metadata(config.metadata().clone()),
    ]
}

// A manifest commit at `version` whose content root is at `version` too, carrying
// [`POINTER_TEST_CONFIG`]'s P&M as top-level actions and in its checkpoint action.
#[cfg(feature = "adaptive-metadata-in-dev")]
fn self_pointing_manifest_commit(version: i64) -> Vec<Value> {
    let config = &*POINTER_TEST_CONFIG;
    manifest_commit_actions(
        version as u64,
        version,
        config.protocol().clone(),
        config.metadata().clone(),
        [
            protocol(config.protocol().clone()),
            metadata(config.metadata().clone()),
        ],
    )
}

// A CRC at the target version short-circuits before any replay, so no checkpoint action is
// captured; the accessor follows the CRC's `lastManifestCommit` instead.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn test_crc_at_target_captures_no_checkpoint_action() {
    let config = adaptive_metadata_table_configuration(test_schema_flat_with_column_mapping(), &[]);
    let test = CrcReadTest::new()
        .manifest_commit(
            0,
            0,
            config.protocol().clone(),
            config.metadata().clone(),
            [
                protocol(config.protocol().clone()),
                metadata(config.metadata().clone()),
            ],
        )
        .crc_with_last_manifest_commit(
            0,
            config.protocol().clone(),
            config.metadata().clone(),
            1000, // AMT config enables ICT, so the CRC must carry an inCommitTimestampOpt.
            LastManifestCommit::new(0, 0).unwrap(),
        )
        .build()
        .await;
    assert!(test.captured_checkpoint_action().is_none());
    let (snapshot, _) = test.snapshot_at(None);
    let action = snapshot.latest_checkpoint_action(&test.engine).unwrap();
    assert_eq!(action.map(|action| action.version), Some(0));
}

// A CRC-seeded pruned replay that resolves P&M from standalone actions but finds no checkpoint
// action after the CRC captures none: the latest action may sit at or below the CRC version, which
// the pruned replay never reads.
#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn test_crc_seeded_replay_without_checkpoint_action_captures_none() {
    let crc_config =
        adaptive_metadata_table_configuration(test_schema_flat_with_column_mapping(), &[]);
    let newer_config = adaptive_metadata_table_configuration(
        test_schema_flat_with_column_mapping(),
        &[TableFeature::TimestampWithoutTimezone],
    );
    let resolution = CrcReadTest::new()
        .commit(
            0,
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(crc_config.protocol().clone()),
                metadata(crc_config.metadata().clone()),
            ],
        )
        .crc(
            0,
            crc_config.protocol().clone(),
            crc_config.metadata().clone(),
            1000, // AMT config enables ICT, so the CRC must carry an inCommitTimestampOpt.
        )
        .commit(
            1,
            [
                protocol(newer_config.protocol().clone()),
                metadata(newer_config.metadata().clone()),
            ],
        )
        .build()
        .await
        .captured_checkpoint_action();
    assert!(resolution.is_none());
}

#[tokio::test]
async fn test_corrupt_crc_at_non_target_version_falls_back() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a()) // <-- P & M from here
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .corrupt_crc(1) // <-- Corrupt! Fall back to replay.
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_a(), &metadata_a());
}

#[tokio::test]
async fn test_crc_before_checkpoint_is_ignored() {
    CrcReadTest::new()
        .commit(
            0,
            [
                commit_info(DEFAULT_OPERATION, None),
                protocol(protocol_a()),
                metadata(metadata_a()),
            ],
        )
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .crc(1, protocol_c(), metadata_b(), None)
        .v2_checkpoint(2, protocol_b(), metadata_a()) // <-- P & M from here
        .commit(3, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await
        .assert_p_m(None, &protocol_b(), &metadata_a());
}

// ============================================================================
// Tests: ICT from CRC
// ============================================================================

#[tokio::test]
async fn test_ict_from_crc_at_snapshot_version() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_ict(), metadata_ict())
        .commit(1, [commit_info(DEFAULT_OPERATION, Some(2000))])
        .crc(1, protocol_ict(), metadata_ict(), 1000) // <-- ICT from here
        .build()
        .await
        .assert_ict(None, Some(1000));
}

#[tokio::test]
async fn test_ict_enabled_crc_without_ict_is_rejected() {
    CrcReadTest::new()
        .v2_checkpoint(0, protocol_ict(), metadata_ict())
        .commit(1, [commit_info(DEFAULT_OPERATION, Some(2000))])
        .crc(1, protocol_ict(), metadata_ict(), None)
        .build()
        .await
        .assert_ict(None, Some(2000));
}

// ============================================================================
// Tests: CrcReadTest framework itself
// ============================================================================

/// Build a `CrcReadTest` containing one commit per version, in the given order.
async fn build_with_commit_versions(versions: &[u64]) -> BuiltCrcTest {
    let mut t = CrcReadTest::new();
    for &v in versions {
        t = t.commit(v, [commit_info(DEFAULT_OPERATION, None)]);
    }
    t.build().await
}

#[rstest::rstest]
#[case::single(&[0])]
#[case::consecutive(&[0, 1, 2])]
#[case::with_gaps(&[0, 5, 88, 1000])]
#[tokio::test]
async fn test_commit_versions_strictly_increasing_succeeds(#[case] versions: &[u64]) {
    build_with_commit_versions(versions).await;
}

#[rstest::rstest]
#[case::immediate_duplicate(&[0, 0])]
#[case::later_duplicate(&[0, 1, 1])]
#[case::immediate_decrease(&[5, 3])]
#[case::later_decrease(&[0, 5, 4])]
#[case::decrease_to_zero(&[2, 0])]
#[tokio::test]
#[should_panic(expected = "strictly increasing")]
async fn test_commit_versions_not_increasing_panics(#[case] versions: &[u64]) {
    build_with_commit_versions(versions).await;
}

#[tokio::test]
#[should_panic(expected = "at least one action")]
async fn test_commit_empty_actions_panics() {
    CrcReadTest::new().commit(0, []).build().await;
}

// ============================================================================
// Integration tests for incremental CRC replay
// ============================================================================

fn crc_with_dm_and_txn_states(dm: DomainMetadataState, txn: SetTransactionState) -> Crc {
    Crc {
        domain_metadata_state: dm,
        set_transaction_state: txn,
        ..Default::default()
    }
}

fn crc_complete_empty_dm_set_txn() -> Crc {
    crc_with_dm_and_txn_states(
        DomainMetadataState::Complete(HashMap::new()),
        SetTransactionState::Complete(HashMap::new()),
    )
}

fn dm_entry(domain: &str, configuration: &str) -> (String, DomainMetadata) {
    (
        domain.to_string(),
        DomainMetadata::new(domain.to_string(), configuration.to_string()),
    )
}

fn txn_entry(app_id: &str, version: i64, last_updated: Option<i64>) -> (String, SetTransaction) {
    (
        app_id.to_string(),
        SetTransaction::new(app_id.to_string(), version, last_updated),
    )
}

// === Protocol / metadata ===

#[rstest]
#[case::newest_p_wins(vec![protocol(protocol_b()), commit_info("WRITE", None)], protocol_b(), metadata_a())]
#[case::newest_m_wins(vec![metadata(metadata_b()), commit_info("WRITE", None)], protocol_a(), metadata_b())]
#[case::base_preserved_when_segment_has_none(vec![commit_info("WRITE", None)], protocol_a(), metadata_a())]
#[tokio::test]
async fn test_p_m_propagation(
    #[case] v1_actions: Vec<Value>,
    #[case] expected_p: Protocol,
    #[case] expected_m: Metadata,
) {
    let base = Crc {
        protocol: protocol_a(),
        metadata: metadata_a(),
        ..crc_complete_empty_dm_set_txn()
    };
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, v1_actions)
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    assert_eq!(crc.protocol, expected_p);
    assert_eq!(crc.metadata, expected_m);
}

// === ICT ===

#[rstest]
#[case::captures_newest(vec![commit_info("WRITE", Some(2000))], Some(2000))]
#[case::none_when_newest_has_no_commit_info(vec![set_txn("app", 1, None)], None)]
#[tokio::test]
async fn test_ict_from_newest_commit_only_replaces_base(
    #[case] v2_actions: Vec<Value>,
    #[case] expected_ict: Option<i64>,
) {
    // Base carries an ICT so each case proves the delta's ICT replaces the base's
    let base = Crc {
        in_commit_timestamp_opt: Some(500),
        ..crc_complete_empty_dm_set_txn()
    };
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions_with_ict())
        .commit(1, [commit_info("WRITE", Some(1000))])
        .commit(2, v2_actions)
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    assert_eq!(crc.in_commit_timestamp_opt, expected_ict);
}

// === Domain metadata ===

#[rstest]
#[case::complete_base(DomainMetadataState::Complete(
    HashMap::from([dm_entry("a", "base_a"), dm_entry("b", "base_b")])
))]
#[case::partial_base(DomainMetadataState::Partial(
    HashMap::from([dm_entry("a", "base_a"), dm_entry("b", "base_b")])
))]
#[tokio::test]
async fn test_dm_overrides_base_and_preserves_completeness(#[case] base_dm: DomainMetadataState) {
    let base = crc_with_dm_and_txn_states(base_dm, SetTransactionState::Complete(HashMap::new()));
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(
            1, // <-- updates "a"; "b" stays at base value
            [commit_info("WRITE", None), domain_metadata("a", "new_a")],
        )
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    // Variant preservation: `expect_*` panics if the base's variant did not survive.
    let map = match &base.domain_metadata_state {
        DomainMetadataState::Complete(_) => crc.domain_metadata_state.expect_complete(),
        DomainMetadataState::Partial(_) => crc.domain_metadata_state.expect_partial(),
    };
    assert_eq!(map["a"].configuration(), "new_a");
    assert_eq!(map["b"].configuration(), "base_b");
}

#[rstest]
#[case::complete_base(DomainMetadataState::Complete(
    HashMap::from([dm_entry("a", "base_a"), dm_entry("b", "base_b")])
))]
#[case::partial_base(DomainMetadataState::Partial(
    HashMap::from([dm_entry("a", "base_a"), dm_entry("b", "base_b")])
))]
#[tokio::test]
async fn test_dm_tombstone_removes_entry_from_base(#[case] base_dm: DomainMetadataState) {
    let base = crc_with_dm_and_txn_states(base_dm, SetTransactionState::Complete(HashMap::new()));
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(
            1, // <-- tombstone removes "a" from the base map
            [commit_info("WRITE", None), domain_metadata_tombstone("a")],
        )
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    let map = match &base.domain_metadata_state {
        DomainMetadataState::Complete(_) => crc.domain_metadata_state.expect_complete(),
        DomainMetadataState::Partial(_) => crc.domain_metadata_state.expect_partial(),
    };
    assert!(!map.contains_key("a"));
    assert_eq!(map["b"].configuration(), "base_b"); // <-- untouched entry preserved
}

#[tokio::test]
async fn test_dm_newer_commit_wins_over_older_commit_for_same_domain() {
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, [commit_info("WRITE", None), domain_metadata("d", "old")])
        .commit(
            2, // <-- same domain in two commits; newest wins
            [commit_info("WRITE", None), domain_metadata("d", "new")],
        )
        .build()
        .await
        .incrementally_build_crc(&crc_complete_empty_dm_set_txn())
        .unwrap();
    let map = crc.domain_metadata_state.expect_complete();
    assert_eq!(map["d"].configuration(), "new");
}

// === SetTransaction ===

#[rstest]
#[case::complete_base(SetTransactionState::Complete(HashMap::from([
    txn_entry("app_a", 1, Some(100)),
    txn_entry("app_b", 2, Some(200)),
])))]
#[case::partial_base(SetTransactionState::Partial(HashMap::from([
    txn_entry("app_a", 1, Some(100)),
    txn_entry("app_b", 2, Some(200)),
])))]
#[tokio::test]
async fn test_txn_overrides_base_and_preserves_completeness(#[case] base_txn: SetTransactionState) {
    let base = crc_with_dm_and_txn_states(DomainMetadataState::Complete(HashMap::new()), base_txn);
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(
            1,
            [set_txn("app_a", 42, Some(999)), commit_info("WRITE", None)],
        )
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    let map = match &base.set_transaction_state {
        SetTransactionState::Complete(_) => crc.set_transaction_state.expect_complete(),
        SetTransactionState::Partial(_) => crc.set_transaction_state.expect_partial(),
    };
    assert_eq!(map["app_a"].version, 42);
    assert_eq!(map["app_a"].last_updated, Some(999));
    assert_eq!(map["app_b"].version, 2);
    assert_eq!(map["app_b"].last_updated, Some(200));
}

#[tokio::test]
async fn test_txn_newer_commit_wins_over_older_commit_for_same_app() {
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(
            1,
            [set_txn("app", 1, Some(100)), commit_info("WRITE", None)],
        )
        .commit(
            2, // <-- same app in two commits; newest wins
            [set_txn("app", 42, Some(999)), commit_info("WRITE", None)],
        )
        .build()
        .await
        .incrementally_build_crc(&crc_complete_empty_dm_set_txn())
        .unwrap();
    let map = crc.set_transaction_state.expect_complete();
    assert_eq!(map["app"].version, 42);
    assert_eq!(map["app"].last_updated, Some(999));
}

// === File stats (in-memory base) ===

#[tokio::test]
async fn test_adds_and_removes_accumulate() {
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, [commit_info("WRITE", None), add("a", 100)])
        .commit(2, [commit_info("WRITE", None), add("b", 200)])
        .commit(3, [commit_info("WRITE", None), add("c", 300)])
        .commit(4, [remove("a", Some(100)), commit_info("WRITE", None)])
        .commit(5, [commit_info("WRITE", None), add("d", 400)])
        .commit(6, [remove("b", Some(200)), commit_info("WRITE", None)])
        .build()
        .await
        .incrementally_build_crc(&crc_complete_empty_dm_set_txn())
        .unwrap();
    assert!(crc.file_stats_state().is_complete());
    let stats = crc.file_stats().unwrap();
    assert_eq!(stats.num_files(), 2); // a and b removed; c and d remain
    assert_eq!(stats.table_size_bytes(), 700); // c (300) + d (400)
}

// === Indeterminate trips ===

// Three distinct ways a single commit can lose incremental safety.
#[rstest]
#[case::remove_no_size(vec![commit_info("WRITE", None), remove("orphan", None)])]
#[case::add_with_unsafe_op(vec![commit_info("ANALYZE STATS", None), add("a", 100)])]
#[case::add_with_no_commit_info(vec![add("a", 100)])]
#[tokio::test]
async fn test_trips_indeterminate(#[case] v1_actions: Vec<Value>) {
    // Base carries DM + txn entries so we can verify the indeterminate trip is scoped
    // to file stats and leaves other state alone.
    let base = crc_with_dm_and_txn_states(
        DomainMetadataState::Complete(HashMap::from([dm_entry("d", "base_d")])),
        SetTransactionState::Complete(HashMap::from([txn_entry("app", 5, Some(100))])),
    );
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, v1_actions)
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    assert!(crc.file_stats_state().is_indeterminate());
    assert_eq!(
        crc.domain_metadata_state.expect_complete()["d"].configuration(),
        "base_d",
    );
    assert_eq!(
        crc.set_transaction_state.expect_complete()["app"].version,
        5
    );
}

// === Deletion-vector totals ===

/// Base totals: one live file, `a`, carries a 5-row deletion vector.
const BASE_DV_TOTALS: (Option<i64>, Option<i64>) = (Some(1), Some(5));

fn deletion_vector_totals(crc: &Crc) -> (Option<i64>, Option<i64>) {
    (crc.num_deletion_vectors(), crc.num_deleted_records())
}

#[rstest]
#[case::no_dv_change(vec![commit_info("WRITE", None), add("b", 100)], BASE_DV_TOTALS)]
#[case::no_file_actions(vec![commit_info("UNKNOWN", None), set_txn("app", 1, None)], BASE_DV_TOTALS)]
#[case::new_file_with_dv(
    vec![commit_info("WRITE", None), add_with_dv("b", 100, 3)],
    (Some(2), Some(8))
)]
#[case::remove_file_with_dv(
    vec![commit_info("DELETE", None), remove_extended("a", 100, Some(5))],
    (Some(0), Some(0))
)]
#[case::remove_file_without_dv(
    vec![commit_info("DELETE", None), remove_extended("c", 100, None)],
    BASE_DV_TOTALS
)]
#[case::dv_replaced_on_same_path(
    vec![
        commit_info("DELETE", None),
        remove_extended("a", 100, Some(5)),
        add_with_dv("a", 100, 7),
    ],
    (Some(1), Some(7))
)]
#[case::first_dv_on_existing_file(
    vec![
        commit_info("DELETE", None),
        remove_extended("c", 100, None),
        add_with_dv("c", 100, 2),
    ],
    (Some(2), Some(7))
)]
#[case::stats_only_readd_is_ignored(
    vec![commit_info("COMPUTE STATS", None), add_with_dv("a", 100, 5)],
    BASE_DV_TOTALS
)]
#[case::dv_tombstone_removes_are_ignored(
    vec![commit_info("Deletion Vector Tombstones", None), remove("dv.bin", None)],
    BASE_DV_TOTALS
)]
#[case::remove_without_extended_file_metadata(
    vec![commit_info("DELETE", None), remove("a", Some(100))],
    (None, None)
)]
#[case::malformed_dv(
    vec![commit_info("WRITE", None), json!({"add": {
        "path": "b", "size": 100, "partitionValues": {}, "modificationTime": 0,
        "dataChange": true, "deletionVector": {"storageType": "u"},
    }})],
    (None, None)
)]
#[case::unsafe_operation(
    vec![commit_info("ANALYZE STATS", None), add_with_dv("b", 100, 3)],
    (None, None)
)]
#[tokio::test]
async fn test_replay_advances_deletion_vector_totals(
    #[case] v1_actions: Vec<Value>,
    #[case] expected: (Option<i64>, Option<i64>),
) {
    // The base holds the files the cases remove: `a` with a DV of 5 rows and `c` without one.
    let base = Crc {
        file_stats_state: FileStatsState::Complete(FileStats::try_new(2, 200, None).unwrap()),
        num_deletion_vectors_opt: BASE_DV_TOTALS.0,
        num_deleted_records_opt: BASE_DV_TOTALS.1,
        ..crc_complete_empty_dm_set_txn()
    };
    let crc = CrcReadTest::new()
        .commit(0, create_dv_table_actions())
        .commit(1, v1_actions)
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();
    assert_eq!(deletion_vector_totals(&crc), expected);
}

#[tokio::test]
async fn test_missing_deletion_vector_baseline_is_not_written_as_zero() {
    // GIVEN: an on-disk CRC without deletion-vector totals, then a commit that adds a DV file.
    let built = CrcReadTest::new()
        .commit(0, create_dv_table_actions())
        .crc(0, protocol_b(), metadata_a(), None)
        .commit(1, [commit_info("WRITE", None), add_with_dv("a", 100, 5)])
        .build()
        .await;

    // WHEN: the latest snapshot advances that CRC and writes the next one.
    let snapshot = built.snapshot_latest_with_replay(IncrementalReplay::Unlimited);
    snapshot.write_checksum(&built.engine).unwrap();

    // THEN: the totals stay unknown and are omitted from the written CRC.
    assert_eq!(
        deletion_vector_totals(snapshot.crc_at_version().unwrap()),
        (None, None)
    );
    let written = built.read_crc_at(1).unwrap();
    assert_eq!(deletion_vector_totals(&written), (None, None));
}

#[rstest]
#[tokio::test]
async fn test_write_checksum_from_table_state_derives_deletion_vector_totals(
    #[values(false, true)] from_checkpoint: bool,
    #[values(false, true)] with_tail: bool,
) {
    // GIVEN: at v1 file `a` has a 5-row DV and `b` has none, optionally in a v1 checkpoint. The
    // optional v2 gives `b` a 2-row DV.
    let v1_files = [add_with_dv("a", 100, 5), add("b", 200)];
    let mut test = CrcReadTest::new()
        .commit(0, create_dv_table_actions())
        .commit(
            1,
            [commit_info("WRITE", None)]
                .into_iter()
                .chain(v1_files.clone()),
        );
    if from_checkpoint {
        test = test.v2_checkpoint_with_actions(1, protocol_b(), metadata_dv_enabled(), v1_files);
    }
    if with_tail {
        test = test.commit(
            2,
            [
                commit_info("DELETE", None),
                remove_extended("b", 200, None),
                add_with_dv("b", 200, 2),
            ],
        );
    }
    let built = test.build().await;

    // WHEN: the CRC is resolved from a full replay or the checkpoint, and written.
    let snapshot = built.snapshot_latest_with_replay(IncrementalReplay::Unlimited);
    snapshot.write_checksum(&built.engine).unwrap();

    // THEN: the written CRC carries the totals of the live files.
    let written = built.read_crc_at(snapshot.version()).unwrap();
    let expected = if with_tail {
        (Some(2), Some(7))
    } else {
        (Some(1), Some(5))
    };
    assert_eq!(deletion_vector_totals(&written), expected);
}

#[tokio::test]
async fn test_deletion_vector_totals_survive_advance_and_write() {
    // GIVEN: at v1 file `a` has a 5-row DV and `b` has none. Later commits replace `a`'s DV,
    // give `b` a DV, change only a set transaction, and remove `a`.
    let built = CrcReadTest::new()
        .commit(0, create_dv_table_actions())
        .commit(
            1,
            [
                commit_info("WRITE", None),
                add_with_dv("a", 100, 5),
                add("b", 200),
            ],
        )
        .commit(
            2,
            [
                commit_info("DELETE", None),
                remove_extended("a", 100, Some(5)),
                add_with_dv("a", 100, 7),
            ],
        )
        .commit(
            3,
            [
                commit_info("UPDATE", None),
                remove_extended("b", 200, None),
                add_with_dv("b", 200, 2),
            ],
        )
        .commit(4, [commit_info("WRITE", None), set_txn("app", 1, None)])
        .commit(
            5,
            [
                commit_info("DELETE", None),
                remove_extended("a", 100, Some(7)),
            ],
        )
        .build()
        .await;

    // WHEN: the v1 CRC is written from a full replay.
    let (snapshot_v1, _) = built.snapshot_at(Some(1));
    snapshot_v1.write_checksum(&built.engine).unwrap();

    // THEN: it carries the v1 totals.
    assert_eq!(
        deletion_vector_totals(&built.read_crc_at(1).unwrap()),
        (Some(1), Some(5))
    );

    // WHEN: the latest snapshot advances the v1 CRC over v2..=v5 and writes the v5 CRC.
    let snapshot = built.snapshot_latest_with_replay(IncrementalReplay::Unlimited);
    assert_eq!(snapshot.crc_at_version().map(|crc| crc.version), Some(5));
    snapshot.write_checksum(&built.engine).unwrap();

    // THEN: the v5 CRC read back from disk carries `b`'s 2-row DV only.
    assert_eq!(
        deletion_vector_totals(&built.read_crc_at(5).unwrap()),
        (Some(1), Some(2))
    );
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn test_replay_rejects_last_manifest_commit_newer_than_newest_commit() {
    let mut v1 = commit_info("WRITE", None);
    v1["commitInfo"]["lastManifestCommit"] = json!({"version": 5, "contentRootVersion": 5});
    let err = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, vec![v1])
        .build()
        .await
        .incrementally_build_crc(&crc_complete_empty_dm_set_txn())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("lastManifestCommit version 5 exceeds commit version 1"),
        "unexpected error: {err}"
    );
}

// === On-disk base CRC (exercises serde round-trip) ===

#[tokio::test]
async fn test_from_disk_advances_file_stats() {
    let built = CrcReadTest::new()
        .commit(0, create_table_actions())
        // Base CRC: a (100 B, bin 0) + b (10_000 B, bin 1).
        .crc_with_files(0, protocol_a(), metadata_a(), None, &[100, 10_000])
        .commit(1, [commit_info("WRITE", None), add("c", 20_000)]) // c lands in bin 2
        .commit(2, [remove("a", Some(100)), commit_info("WRITE", None)]) // a removed from bin 0
        .build()
        .await;
    let base = built.read_crc_at(0).unwrap();
    let crc = built.incrementally_build_crc(&base).unwrap();
    assert!(crc.file_stats_state().is_complete());
    let stats = crc.file_stats().unwrap();
    assert_eq!(stats.num_files(), 2);
    assert_eq!(stats.table_size_bytes(), 30_000); // b (10_000) + c (20_000)

    let hist = stats.file_size_histogram().unwrap();
    assert_eq!(hist.file_counts()[0], 0); // a was removed
    assert_eq!(hist.file_counts()[1], 1); // b
    assert_eq!(hist.total_bytes()[1], 10_000);
    assert_eq!(hist.file_counts()[2], 1); // c
    assert_eq!(hist.total_bytes()[2], 20_000);
}

#[tokio::test]
async fn test_from_disk_no_histogram_means_no_result_histogram() {
    // Empty file_sizes => no histogram persisted on disk.
    let built = CrcReadTest::new()
        .commit(0, create_table_actions())
        .crc(0, protocol_a(), metadata_a(), None)
        .commit(1, [commit_info("WRITE", None), add("a", 100)])
        .build()
        .await;
    let base = built.read_crc_at(0).unwrap();
    let crc = built.incrementally_build_crc(&base).unwrap();
    assert!(crc.file_stats().unwrap().file_size_histogram().is_none());
}

#[tokio::test]
async fn test_from_disk_with_non_zero_crc_version() {
    // Stale CRC is at v2, not v0. Replay covers (2, 3].
    let built = CrcReadTest::new()
        .commit(0, create_table_actions())
        .commit(1, [commit_info("WRITE", None), add("a", 100)])
        .commit(2, [commit_info("WRITE", None), add("b", 200)])
        .crc_with_files(2, protocol_a(), metadata_a(), None, &[100, 200])
        .commit(3, [commit_info("WRITE", None), add("c", 300)])
        .build()
        .await;
    let base = built.read_crc_at(2).unwrap();
    let crc = built.incrementally_build_crc(&base).unwrap();
    assert!(crc.file_stats_state().is_complete());
    let stats = crc.file_stats().unwrap();
    // Base CRC at v=2 has a (100), b (200); replay over (2, 3] adds c (300).
    assert_eq!(stats.num_files(), 3); // a, b, c
    assert_eq!(stats.table_size_bytes(), 600); // a (100) + b (200) + c (300)
}

#[tokio::test]
async fn test_full_replay_across_two_commits_propagates_all_state() {
    // Realistic shape: a table evolves over two commits. v=1 initial activity; v=2 adds
    // more, removes an older file, updates metadata, and stamps an ICT. The create_table_actions
    // (and the base) use an ICT-enabled protocol so the v=2 ICT is well-formed.
    let base = Crc {
        protocol: protocol_ict(),
        metadata: metadata_a(),
        ..crc_complete_empty_dm_set_txn()
    };
    let crc = CrcReadTest::new()
        .commit(0, create_table_actions_with_ict())
        .commit(
            1,
            [
                commit_info("WRITE", None),
                add("a", 100),
                domain_metadata("kept", "v1_value"),
                set_txn("app_a", 1, Some(100)),
            ],
        )
        .commit(
            2,
            [
                commit_info("WRITE", Some(9999)),
                metadata(metadata_b()),
                add("b", 200),
                remove("a", Some(100)),
                domain_metadata("d", "x"),
                set_txn("app_b", 5, Some(200)),
            ],
        )
        .build()
        .await
        .incrementally_build_crc(&base)
        .unwrap();

    // Newest commit's M and ICT win; protocol stays at create_table_actions's ICT-enabled choice.
    assert_eq!(crc.protocol, protocol_ict());
    assert_eq!(crc.metadata, metadata_b());
    assert_eq!(crc.in_commit_timestamp_opt, Some(9999));

    // File stats accumulated across both commits: a added then removed; b remains.
    assert!(crc.file_stats_state().is_complete());
    let stats = crc.file_stats().unwrap();
    assert_eq!(stats.num_files(), 1); // only b remains
    assert_eq!(stats.table_size_bytes(), 200); // b (200)

    // DM and txn entries from BOTH commits land in the result map.
    let dm = crc.domain_metadata_state.expect_complete();
    assert_eq!(dm["kept"].configuration(), "v1_value");
    assert_eq!(dm["d"].configuration(), "x");
    let txn = crc.set_transaction_state.expect_complete();
    assert_eq!(txn["app_a"].version, 1);
    assert_eq!(txn["app_b"].version, 5);
}

// ============================================================================
// Tests: incremental-replay budget gate
// ============================================================================

// Commits 0-3 (target v3) with a CRC at `crc_version`, so distance = 3 - crc_version.
#[rstest]
// CRC already at the target (distance 0): used regardless of mode, even Disabled.
#[case::at_target_disabled(3, IncrementalReplay::Disabled, Some(3))]
// Stale CRC (distance >= 1): advancement depends on the budget.
#[case::disabled_stale(1, IncrementalReplay::Disabled, None)]
#[case::up_to_zero(1, IncrementalReplay::UpToCommits(0), None)]
#[case::interior(2, IncrementalReplay::UpToCommits(5), Some(3))] // distance 1 < 5
#[case::at_budget(1, IncrementalReplay::UpToCommits(2), Some(3))] // distance 2 == 2
#[case::over_budget(1, IncrementalReplay::UpToCommits(1), None)] // distance 2 > 1
#[case::unlimited(0, IncrementalReplay::Unlimited, Some(3))] // distance 3
#[tokio::test]
async fn test_stale_crc_advanced_only_within_replay_budget(
    #[case] crc_version: u64,
    #[case] mode: IncrementalReplay,
    #[case] expected_crc_version: Option<u64>,
) {
    let built = CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .commit(1, [commit_info(DEFAULT_OPERATION, None)])
        .commit(2, [commit_info(DEFAULT_OPERATION, None)])
        .commit(3, [commit_info(DEFAULT_OPERATION, None)])
        .crc(crc_version, protocol_a(), metadata_a(), None)
        .build()
        .await;
    let snapshot = built.snapshot_latest_with_replay(mode);
    assert_eq!(snapshot.version(), 3);
    assert_eq!(
        snapshot.crc_at_version().map(|c| c.version),
        expected_crc_version
    );
}

// Without adaptiveMetadata, CRC replay ignores `commitInfo.lastManifestCommit`, so a value of any
// shape there cannot break advancing a stale CRC.
#[cfg(not(feature = "adaptive-metadata-in-dev"))]
#[tokio::test]
async fn test_stale_crc_advances_past_foreign_last_manifest_commit() {
    let mut info = commit_info(DEFAULT_OPERATION, None);
    info["commitInfo"]["lastManifestCommit"] = json!("not-a-struct");
    let built = CrcReadTest::new()
        .v2_checkpoint(0, protocol_a(), metadata_a())
        .crc(0, protocol_a(), metadata_a(), None)
        .commit(1, [info])
        .build()
        .await;
    let snapshot = built.snapshot_latest_with_replay(IncrementalReplay::Unlimited);
    assert_eq!(snapshot.crc_at_version().map(|c| c.version), Some(1));
}

#[rstest]
#[tokio::test]
async fn pick_latest_base_crc_preserves_cancellation_with_in_memory_base(
    #[values(false, true)] corrupt: bool,
    #[values(false, true)] cancelled: bool,
) {
    let test = CrcReadTest::new()
        .commit(0, create_table_actions())
        .crc(0, protocol_a(), metadata_a(), None)
        .commit(1, [commit_info(DEFAULT_OPERATION, None)]);
    let test = if corrupt {
        test.corrupt_crc(1)
    } else {
        test.crc(1, protocol_a(), metadata_a(), None)
    };
    let built = test.build().await;
    let base = Arc::new(built.read_crc_at(0).unwrap());
    let token = Arc::new(TestCancellationToken::default());
    if cancelled {
        token.cancel();
    }
    let engine = CancellableEngine::new(&built.engine, token);
    let result = built.pick_latest_base_crc(&engine, Some(&base));
    if cancelled {
        assert!(matches!(result, Err(KernelError::Cancelled)), "{result:?}");
    } else {
        assert_eq!(result.unwrap(), Some(if corrupt { 0 } else { 1 }));
    }
}

// A base exactly at the checkpoint version is kept (its tail is (ckpt, end]); a base below it is
// dropped. Guards the `>=` vs `>` seam in `pick_latest_base_crc`.
#[tokio::test]
async fn test_pick_latest_base_crc_keeps_base_at_checkpoint_drops_below() {
    let built = CrcReadTest::new()
        .v2_checkpoint(2, protocol_a(), metadata_a())
        .commit(3, [commit_info(DEFAULT_OPERATION, None)])
        .build()
        .await;
    let base_at_ckpt = Arc::new(Crc {
        version: 2,
        ..Default::default()
    });
    let base_below_ckpt = Arc::new(Crc {
        version: 1,
        ..Default::default()
    });
    assert_eq!(
        built
            .pick_latest_base_crc(&built.engine, Some(&base_at_ckpt))
            .unwrap(),
        Some(2),
        "a base exactly at the checkpoint version must be retained"
    );
    assert_eq!(
        built
            .pick_latest_base_crc(&built.engine, Some(&base_below_ckpt))
            .unwrap(),
        None,
        "a base below the checkpoint version must be dropped"
    );
}

// ============================================================================
// Tests: incremental build (builder_from) reads P&M from the CRC
// ============================================================================

// `builder_from` (incremental snapshot) Protocol resolution.
// - CRC layouts: no new CRC / CRC below a json change / CRC above a json change / CRC at latest.
// - Replay modes: normal CRC replay / incremental CRC replay (Unlimited).
// The JSON protocol change is `protocol_b`; the CRC carries `protocol_c`, which matches no JSON
// version, so the result traces its source. The newer JSON change wins when it is above the CRC;
// otherwise the CRC supersedes it.
#[rstest]
#[case::no_crc(6, None, protocol_b())] // change found by replay
#[case::crc_below_change(8, Some(6), protocol_b())] // newer JSON change wins
#[case::crc_above_change(6, Some(8), protocol_c())] // CRC supersedes the change
#[case::crc_at_latest(6, Some(10), protocol_c())] // CRC at end version
#[tokio::test]
async fn test_incremental_build_from_reads_protocol_from_crc(
    #[case] protocol_change_version: u64,
    #[case] crc_version: Option<u64>,
    #[case] expected_protocol: Protocol,
    // Protocol & Metadata must resolve identically regardless of the CRC replay strategy or
    // budget.
    #[values(
        IncrementalReplay::Disabled,
        IncrementalReplay::UpToCommits(2),
        IncrementalReplay::Unlimited
    )]
    mode: IncrementalReplay,
) {
    // ====== GIVEN =====
    // v0 sets protocol_a; v5 is the "from" Snapshot version.
    let mut setup = CrcReadTest::new().commit(
        0,
        [
            commit_info(DEFAULT_OPERATION, None),
            protocol(protocol_a()),
            metadata(metadata_a()),
        ],
    );
    // `protocol_change_version` has a JSON commit changing the protocol to protocol_b.
    for v in 1..=10 {
        let mut actions = vec![commit_info(DEFAULT_OPERATION, None)];
        if v == protocol_change_version {
            actions.push(protocol(protocol_b()));
        }
        setup = setup.commit(v, actions);
    }
    if let Some(v) = crc_version {
        // Hack: the CRC carries protocol_c, matching no JSON version.
        setup = setup.crc(v, protocol_c(), metadata_a(), None);
    }
    let built = setup.build().await;

    // ====== WHEN =====
    let snapshot = built.snapshot_from(5, mode);

    // ====== THEN =====
    assert_eq!(snapshot.version(), 10);
    assert_eq!(
        snapshot.table_configuration().protocol(),
        &expected_protocol,
        "protocol_change@{protocol_change_version} crc={crc_version:?} mode={mode:?}"
    );
}
