mod admission;
mod base;
mod eligibility;
mod metrics;
mod reconciliation;
mod schema;
mod streaming;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::SIDECAR_REUSE_WINDOW_MS;
use super::eligibility::SidecarReuseTailValidator;
use crate::actions::{Add, CommitInfo, DomainMetadata, Protocol, Remove, SetTransaction, Sidecar};
use crate::checkpoint::tests::{
    create_metadata_action_with_config, new_in_memory_store, parquet_rows,
    write_commit_to_store as write_actions_to_store, write_crc_to_store,
};
use crate::checkpoint::{
    CheckpointIneligibility, CheckpointMode, CheckpointOutcome, CheckpointSpec, V2CheckpointOptions,
};
use crate::engine::DelegatingEngine;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::log_replay::ActionsBatch;
use crate::metrics::{
    CheckpointWriteMode, CheckpointWriteOutcome, CheckpointWriteSuccess, MetricEvent,
};
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::path::ParsedLogPath;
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
    Snapshot::builder_for("memory:///")
        .build(engine)?
        .checkpoint(engine, &sidecar_spec(CheckpointMode::Full, Some(1)))?;
    Ok(())
}

async fn latest_with_crc(store: &Arc<InMemory>, num_files: usize) -> crate::Result<SnapshotRef> {
    let engine = SyncEngine::new_with_store(store.clone());
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    write_crc_to_store(store, &snapshot, num_files).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    assert!(snapshot.is_built_as_latest());
    assert_eq!(
        snapshot
            .crc_at_version()
            .unwrap()
            .file_stats()
            .unwrap()
            .num_files(),
        num_files as i64
    );
    Ok(snapshot)
}

fn commit_info(operation: Option<&str>) -> Action {
    let mut info = CommitInfo::new(0, None, operation.map(str::to_owned), None, false);
    info.operation = operation.map(str::to_owned);
    Action::CommitInfo(info)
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
        let operation = if actions.iter().any(
            |action| matches!(action, Action::Add(add) if !add.data_change && add.stats.is_some()),
        ) {
            "COMPUTE STATS"
        } else {
            "WRITE"
        };
        actions.push(commit_info(Some(operation)));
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
    tail_requests: HashMap<String, usize>,
    tail_batches: HashMap<String, usize>,
    written_sidecars: Vec<String>,
    partial_tail: bool,
    fail_on_inherited_read: HashSet<String>,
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
        assert!(
            self.state.lock().unwrap().base_root_reads > 0,
            "inspect the base root before replaying the tail"
        );
        assert_eq!(
            files.len(),
            2,
            "expected the two tail commits in one ordered read"
        );
        let filenames: Vec<_> = files
            .iter()
            .map(|file| file.location.path().rsplit('/').next().unwrap().to_owned())
            .collect();
        assert!(
            filenames[0] > filenames[1],
            "tail commits must be newest-first"
        );
        {
            let mut state = self.state.lock().unwrap();
            for filename in &filenames {
                *state.tail_requests.entry(filename.clone()).or_default() += 1;
            }
        }
        let mut batches = self
            .inner
            .read_json_files(files, physical_schema, predicate)?;
        let state = self.state.clone();
        let fail_on_older_batch = self.fail_on_older_batch;
        let mut emitted = 0;
        Ok(Box::new(std::iter::from_fn(move || {
            // SyncJsonHandler yields one batch per commit, including its commitInfo row.
            // The newest batch reaches the hint, flushing Add D before the older commit.
            if emitted == 1 {
                let observed = state.lock().unwrap();
                assert!(
                    observed.partial_tail || !observed.written_sidecars.is_empty(),
                    "newest Add D was not flushed before the older tail batch"
                );
                if fail_on_older_batch {
                    return Some(Err(KernelError::generic("injected older-tail JSON error")));
                }
            }
            let batch = batches.next();
            if matches!(&batch, Some(Ok(_))) {
                assert!(emitted < filenames.len(), "unexpected extra JSON batch");
                *state
                    .lock()
                    .unwrap()
                    .tail_batches
                    .entry(filenames[emitted].clone())
                    .or_default() += 1;
            }
            if batch.is_some() {
                emitted += 1;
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
            if files.iter().any(|file| {
                file.location
                    .path()
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| state.fail_on_inherited_read.contains(name))
            }) {
                assert!(
                    !state.written_sidecars.is_empty(),
                    "expected a completed tail write"
                );
                return Err(KernelError::generic(
                    "injected inherited-sidecar read failure",
                ));
            }
            assert!(
                state.base_root_reads > 0,
                "inspect the root before reading inherited sidecars"
            );
        } else {
            self.state.lock().unwrap().base_root_reads += files.len();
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
        !inherited.contains(path.as_str()),
        "inherited sidecar I/O during no-read reuse: {path}"
    );
}

struct NoSidecarReadsParquet {
    inner: Arc<dyn ParquetHandler>,
    inherited: Arc<HashSet<String>>,
}

struct FailBaseRootParquet {
    inner: Arc<dyn ParquetHandler>,
}

impl ParquetHandler for FailBaseRootParquet {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        if files.iter().any(|file| {
            file.location
                .path()
                .ends_with("00000000000000000000.checkpoint.parquet")
        }) {
            return Err(KernelError::generic("injected base-root read failure"));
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
        self.inner.read_parquet_footer(file)
    }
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

fn guarded_engine(
    store: Arc<InMemory>,
    inherited: &HashSet<String>,
) -> KernelResult<DelegatingEngine> {
    let engine = SyncEngine::new_with_store(store.clone());
    let log_root = Url::parse("memory:///_delta_log/")?;
    let inherited_urls: Arc<HashSet<String>> = Arc::new(
        inherited
            .iter()
            .map(|path| {
                Sidecar {
                    path: path.clone(),
                    size_in_bytes: 0,
                    modification_time: 0,
                    tags: None,
                }
                .to_filemeta(&log_root)
                .map(|meta| meta.location.to_string())
            })
            .collect::<KernelResult<_>>()?,
    );
    Ok(DelegatingEngine::new(Arc::new(engine))
        .with_parquet_handler(Arc::new(NoSidecarReadsParquet {
            inner: SyncEngine::new_with_store(store.clone()).parquet_handler(),
            inherited: inherited_urls.clone(),
        }))
        .with_storage_handler(Arc::new(NoSidecarReadsStorage {
            inner: SyncEngine::new_with_store(store).storage_handler(),
            inherited: inherited_urls,
        })))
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

#[tokio::test(flavor = "multi_thread")]
async fn inherited_sidecar_guard_rejects_full_checkpoint_reads()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    assert_eq!(inherited.len(), 1);
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let guarded = guarded_engine(store, &inherited)?;
    let panic = match catch_unwind(AssertUnwindSafe(|| {
        target.checkpoint(&guarded, &sidecar_spec(CheckpointMode::Full, Some(1)))
    })) {
        Err(panic) => panic,
        Ok(_) => panic!("full checkpoint must read an inherited sidecar"),
    };
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(message.contains("inherited sidecar I/O"), "{message}");
    Ok(())
}

#[rstest]
#[case::full(CheckpointMode::Full, false)]
#[case::cold(CheckpointMode::PreferIncremental, false)]
#[case::warm(CheckpointMode::PreferIncremental, true)]
#[tokio::test]
async fn base_root_read_error_does_not_publish_a_checkpoint(
    #[case] mode: CheckpointMode,
    #[case] warm: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let guarded = DelegatingEngine::new(Arc::new(SyncEngine::new_with_store(store.clone())))
        .with_parquet_handler(Arc::new(FailBaseRootParquet {
            inner: engine.parquet_handler(),
        }));
    if warm {
        // Cached discovery must not mask a failed writer read.
        let summary = target.reader().get_checkpoint_summary(&engine)?.unwrap();
        let cached = target.reader().get_checkpoint_summary(&guarded)?.unwrap();
        assert!(Arc::ptr_eq(&summary, &cached));
    }
    let error = target
        .checkpoint(&guarded, &sidecar_spec(mode, Some(1)))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("injected base-root read failure")
    );
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000001.checkpoint.parquet"
            ))
            .await
            .is_err()
    );
    let hint: Value = serde_json::from_slice(
        &store
            .get(&Path::from("_delta_log/_last_checkpoint"))
            .await?
            .bytes()
            .await?,
    )?;
    assert_eq!(hint["version"], 0);
    Ok(())
}
