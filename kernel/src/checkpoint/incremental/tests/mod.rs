mod admission;
mod base;
mod eligibility;
mod metrics;
mod reconciliation;
mod schema;
mod streaming;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::SIDECAR_REUSE_WINDOW_MS;
use super::eligibility::SidecarReuseTailValidator;
use crate::actions::{Add, CommitInfo, DomainMetadata, Protocol, Remove, SetTransaction};
use crate::checkpoint::tests::{
    create_metadata_action_with_config, new_in_memory_store, parquet_rows,
    write_commit_to_store as write_actions_to_store, write_crc_to_store,
};
use crate::checkpoint::{
    CheckpointIneligibility, CheckpointMode, CheckpointOutcome, CheckpointSpec, V2CheckpointOptions,
};
use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::log_replay::ActionsBatch;
use crate::metrics::{
    CheckpointWriteMode, CheckpointWriteOutcome, CheckpointWriteSuccess, MetricEvent,
};
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::schema::SchemaRef;
use crate::unit_test_utils::{
    Action, CapturingReporter, create_add_action, create_remove_action,
    install_thread_local_metrics_reporter,
};
use crate::{
    Engine, EngineData, Error, FileDataReadResultIterator, FileMeta, FileSize, FileSlice,
    JsonHandler, KernelError, KernelResult, KernelResultIterator, ParquetFooter, ParquetHandler,
    PredicateRef, Snapshot, SnapshotRef, StorageHandler,
};

fn create_metadata_action() -> Action {
    create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]))
}

fn create_v2_checkpoint_protocol_action() -> Action {
    Action::Protocol(
        Protocol::try_new_modern(
            ["v2Checkpoint"],
            ["v2Checkpoint", "domainMetadata", "rowTracking"],
        )
        .unwrap(),
    )
}

fn sidecar_spec(mode: CheckpointMode, hint: Option<usize>) -> CheckpointSpec {
    CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
        mode,
        ..V2CheckpointOptions::with_sidecars(hint.map(|n| NonZeroUsize::new(n).unwrap()))
    })
}

fn active_paths(rows: &[Value]) -> Vec<&str> {
    let mut paths: Vec<_> = rows
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    paths.sort_unstable();
    paths
}

async fn write_base_checkpoint(
    store: &Arc<InMemory>,
    engine: &dyn Engine,
    paths: &[&str],
) -> crate::Result<()> {
    let mut actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
    ];
    actions.extend(paths.iter().map(|path| create_add_action(path)));
    write_commit_to_store(store, actions, 0).await?;
    let writer = Snapshot::builder_for("memory:///")
        .build(engine)?
        .create_checkpoint_writer(engine)?;
    let info = writer.write_v2_checkpoint_with_sidecars(engine, 1, Default::default())?;
    writer.finalize(engine, &info.last_checkpoint_stats)?;
    Ok(())
}

async fn latest_with_crc(store: &Arc<InMemory>, num_files: usize) -> crate::Result<SnapshotRef> {
    let engine = SyncEngine::new_with_store(store.clone());
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    write_crc_to_store(store, &snapshot, num_files).await?;
    Snapshot::builder_for("memory:///").build(&engine)
}

fn commit_info(operation: Option<&str>) -> Action {
    Action::CommitInfo(CommitInfo::new(
        0,
        None,
        operation.map(str::to_owned),
        None,
        false,
    ))
}

async fn write_commit_to_store(
    store: &Arc<InMemory>,
    mut actions: Vec<Action>,
    version: u64,
) -> KernelResult<()> {
    for action in &mut actions {
        match action {
            Action::Add(add) => {
                add.default_row_commit_version.get_or_insert(version as i64);
                add.base_row_id.get_or_insert(0);
            }
            Action::Remove(remove) => {
                remove.default_row_commit_version.get_or_insert(0);
            }
            _ => {}
        }
    }
    if !actions
        .iter()
        .any(|action| matches!(action, Action::CommitInfo(_)))
    {
        actions.push(commit_info(Some("WRITE")));
    }
    write_actions_to_store(store, actions, version).await
}

fn txn(version: i64) -> Action {
    Action::Txn(SetTransaction::new("checkpoint-test".into(), version, None))
}

fn stats_only_add_a() -> Action {
    Action::Add(Add {
        path: "A".into(),
        default_row_commit_version: Some(0),
        data_change: false,
        stats: Some(r#"{"numRecords":7}"#.into()),
        ..Default::default()
    })
}

#[derive(Clone, Default)]
struct TailReadAndSidecarWrites {
    base_root_reads: usize,
    tail_batches: usize,
    written_sidecars: Vec<String>,
    partial_tail: bool,
    fail_on_inherited_read: bool,
}

struct TrackTailJson {
    inner: Arc<dyn JsonHandler>,
    state: Arc<Mutex<TailReadAndSidecarWrites>>,
    fail_on_older_batch: bool,
}

impl JsonHandler for TrackTailJson {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        assert_eq!(self.state.lock().unwrap().base_root_reads, 0);
        assert_eq!(
            files.len(),
            2,
            "expected the two tail commits in one ordered read"
        );
        assert!(files[0].location.path() > files[1].location.path());
        let mut batches = self
            .inner
            .read_json_files(files, physical_schema, predicate)?;
        let state = self.state.clone();
        let fail_on_older_batch = self.fail_on_older_batch;
        Ok(Box::new(std::iter::from_fn(move || {
            let mut state = state.lock().unwrap();
            // The sync reader returns one batch per commit. A one-row hint flushes the newest
            // Add before the writer requests the older commit.
            if state.tail_batches == 1 {
                assert!(state.partial_tail || !state.written_sidecars.is_empty());
                if fail_on_older_batch {
                    return Some(Err(KernelError::generic("injected older-tail JSON error")));
                }
            }
            let batch = batches.next();
            if matches!(batch, Some(Ok(_))) {
                state.tail_batches += 1;
                assert!(state.tail_batches <= 2, "tail read more than once");
            }
            batch
        })))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        self.inner.write_json_file(path, data, overwrite)
    }
}

struct TrackSidecarWrites {
    inner: Arc<dyn ParquetHandler>,
    state: Arc<Mutex<TailReadAndSidecarWrites>>,
}

impl ParquetHandler for TrackSidecarWrites {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        if files
            .iter()
            .any(|file| file.location.path().contains("/_sidecars/"))
        {
            let state = self.state.lock().unwrap();
            if state.fail_on_inherited_read {
                return Err(KernelError::generic(
                    "injected inherited-sidecar read failure",
                ));
            }
            assert!(
                state.base_root_reads > 0,
                "inspect the root before reading inherited sidecars"
            );
        } else {
            let mut state = self.state.lock().unwrap();
            assert!(
                matches!(state.tail_batches, 0 | 2),
                "tail still in progress"
            );
            assert!(
                !state.written_sidecars.is_empty(),
                "expected tail output before root I/O"
            );
            state.base_root_reads += files.len();
        }
        self.inner
            .read_parquet_files(files, physical_schema, predicate)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        let size = self.inner.write_parquet_file(location.clone(), data)?;
        if location.path().contains("/_sidecars/") {
            self.state
                .lock()
                .unwrap()
                .written_sidecars
                .push(location.to_string());
        }
        Ok(size)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        if file.location.path().contains("/_sidecars/") {
            assert!(self.state.lock().unwrap().base_root_reads > 0);
        } else {
            let state = self.state.lock().unwrap();
            assert!(
                matches!(state.tail_batches, 0 | 2),
                "tail still in progress"
            );
            assert!(!state.written_sidecars.is_empty());
        }
        self.inner.read_parquet_footer(file)
    }
}

fn tracked_tail_engine(
    engine: Arc<dyn Engine>,
    state: Arc<Mutex<TailReadAndSidecarWrites>>,
    fail_on_older_batch: bool,
) -> DelegatingEngine {
    DelegatingEngine::new(engine.clone())
        .with_json_handler(Arc::new(TrackTailJson {
            inner: engine.json_handler(),
            state: state.clone(),
            fail_on_older_batch,
        }))
        .with_parquet_handler(Arc::new(TrackSidecarWrites {
            inner: engine.parquet_handler(),
            state,
        }))
}

fn forbid_inherited_sidecar_input(path: &Url, inherited: &HashSet<String>) {
    assert!(
        !inherited.contains(path.path().rsplit('/').next().unwrap()),
        "inherited sidecar I/O during no-read reuse: {path}"
    );
}

struct NoSidecarReadsParquet {
    inner: Arc<dyn ParquetHandler>,
    inherited: Arc<HashSet<String>>,
}

impl ParquetHandler for NoSidecarReadsParquet {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        for file in files {
            forbid_inherited_sidecar_input(&file.location, &self.inherited);
        }
        self.inner
            .read_parquet_files(files, physical_schema, predicate)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        self.inner.write_parquet_file(location, data)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        forbid_inherited_sidecar_input(&file.location, &self.inherited);
        self.inner.read_parquet_footer(file)
    }
}

struct NoSidecarReadsStorage {
    inner: Arc<dyn StorageHandler>,
    inherited: Arc<HashSet<String>>,
}

impl StorageHandler for NoSidecarReadsStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.inner.list_from(path, end)
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        for (path, _) in &files {
            forbid_inherited_sidecar_input(path, &self.inherited);
        }
        self.inner.read_files(files)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        forbid_inherited_sidecar_input(path, &self.inherited);
        self.inner.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

async fn checkpoint_rows(store: &InMemory, version: u64) -> (Vec<Value>, Vec<Value>) {
    let root = parquet_rows(
        store,
        &format!("_delta_log/{version:020}.checkpoint.parquet"),
    )
    .await;
    let mut leaves = Vec::new();
    for path in sidecars(&root) {
        leaves.extend(parquet_rows(store, &format!("_delta_log/_sidecars/{path}")).await);
    }
    (root, leaves)
}

fn sidecars(root: &[Value]) -> HashSet<String> {
    root.iter()
        .filter_map(|row| row["sidecar"]["path"].as_str().map(str::to_owned))
        .collect()
}

async fn replace_base_root_with_json(store: &InMemory, root: &[Value]) {
    let path = Path::from(
        "_delta_log/00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.json",
    );
    let lines = root
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
    store
        .put(&path, Bytes::from(format!("{lines}\n")).into())
        .await
        .unwrap();
    store
        .delete(&Path::from(
            "_delta_log/00000000000000000000.checkpoint.parquet",
        ))
        .await
        .unwrap();
}

fn guarded_engine(store: Arc<InMemory>, inherited: &HashSet<String>) -> DelegatingEngine {
    let engine = Arc::new(SyncEngine::new_with_store(store));
    let inherited = Arc::new(inherited.clone());
    DelegatingEngine::new(engine.clone())
        .with_parquet_handler(Arc::new(NoSidecarReadsParquet {
            inner: engine.parquet_handler(),
            inherited: inherited.clone(),
        }))
        .with_storage_handler(Arc::new(NoSidecarReadsStorage {
            inner: engine.storage_handler(),
            inherited,
        }))
}

async fn assert_unpublished(store: &InMemory, version: u64, previous: u64) {
    let path = Path::from(format!("_delta_log/{version:020}.checkpoint.parquet"));
    assert!(matches!(
        store.head(&path).await,
        Err(crate::object_store::Error::NotFound { .. })
    ));
    let hint = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&hint).unwrap()["version"],
        previous
    );
}

async fn assert_hint_counts(store: &InMemory, version: u64) {
    let (root, leaves) = checkpoint_rows(store, version).await;
    let hint: Value = serde_json::from_slice(
        &store
            .get(&Path::from("_delta_log/_last_checkpoint"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(hint["version"], version);
    let mut total_bytes = store
        .head(&Path::from(format!(
            "_delta_log/{version:020}.checkpoint.parquet"
        )))
        .await
        .unwrap()
        .size;
    for path in sidecars(&root) {
        total_bytes += store
            .head(&Path::from(format!("_delta_log/_sidecars/{path}")))
            .await
            .unwrap()
            .size;
    }
    assert_eq!(hint["size"], json!(root.len() + leaves.len()));
    assert_eq!(hint["sizeInBytes"], json!(total_bytes));
    assert_eq!(
        hint["numOfAddFiles"],
        json!(leaves.iter().filter(|row| row.get("add").is_some()).count())
    );
}

fn single_checkpoint_success(reporter: &CapturingReporter) -> CheckpointWriteSuccess {
    let events: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::CheckpointWriteSuccess(event) => Some(event),
            _ => None,
        })
        .collect();
    let [event] = events.as_slice() else {
        panic!("expected one checkpoint success event, got {events:?}");
    };
    event.clone()
}

#[tokio::test]
async fn reuse_reads_each_tail_batch_once_before_the_root() -> crate::Result<()> {
    // GIVEN: A small sidecar target flushes the newest Add before reading the older commit.
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let writer = Snapshot::builder_for("memory:///")
        .build(engine.as_ref())?
        .create_checkpoint_writer(engine.as_ref())?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites {
        fail_on_inherited_read: true,
        ..Default::default()
    }));
    let tracked = tracked_tail_engine(engine, state.clone(), false);

    // WHEN: The writer processes two commits and validates reuse against the base root.
    let info = writer
        .write_incremental_checkpoint(
            &tracked,
            CheckpointMode::PreferIncremental,
            1,
            None,
            Default::default(),
            &mut Default::default(),
        )?
        .unwrap();

    // THEN: Both commits were consumed exactly once and only the new Add needed a sidecar.
    let observed = state.lock().unwrap();
    assert_eq!(observed.tail_batches, 2);
    assert_eq!(observed.base_root_reads, 1);
    assert_eq!(observed.written_sidecars.len(), 1);
    assert_eq!(info.num_reused_sidecars, 1);
    assert_eq!(info.num_sidecars, 2);
    assert_eq!(info.last_checkpoint_stats.num_of_add_files, 3);
    Ok(())
}
