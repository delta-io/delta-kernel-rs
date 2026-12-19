use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::SIDECAR_REUSE_WINDOW_MS;
use super::eligibility::SidecarReuseTailValidator;
use crate::actions::{Add, CommitInfo, DomainMetadata, Protocol, Remove, SetTransaction, Sidecar};
use crate::arrow::array::{Array, MapArray, StringArray, StructArray};
use crate::checkpoint::tests::{
    create_metadata_action_with_config, new_in_memory_store, parquet_rows,
    write_commit_to_store as write_actions_to_store, write_crc_to_store,
};
use crate::checkpoint::{
    CheckpointIneligibility, CheckpointSpec, SidecarOptions, V2CheckpointConfig,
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
use crate::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use crate::path::ParsedLogPath;
use crate::schema::SchemaRef;
use crate::snapshot::CheckpointWriteResult;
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

fn full_spec() -> CheckpointSpec {
    full_spec_with_hint(Some(1))
}

fn full_spec_with_hint(file_actions_per_sidecar_hint: Option<usize>) -> CheckpointSpec {
    CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint,
    })
}

fn incremental_options() -> SidecarOptions {
    SidecarOptions {
        file_actions_per_sidecar_hint: NonZeroUsize::new(1),
    }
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
        .checkpoint(engine, Some(&full_spec()))?;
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
    tail_requests: HashMap<String, usize>,
    tail_batches: HashMap<String, usize>,
    written_sidecars: Vec<String>,
    partial_tail: bool,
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
        assert!(
            !self.state.lock().unwrap().written_sidecars.is_empty(),
            "the tail must close before reading the base"
        );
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
        assert!(!self.state.lock().unwrap().written_sidecars.is_empty());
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

struct FailInheritedSidecarParquet {
    inner: Arc<dyn ParquetHandler>,
    inherited: HashSet<String>,
    state: Arc<Mutex<TailReadAndSidecarWrites>>,
}

impl ParquetHandler for FailInheritedSidecarParquet {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        if files.iter().any(|file| {
            file.location.path().contains("/_sidecars/")
                && file
                    .location
                    .path()
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| self.inherited.contains(name))
        }) {
            assert!(
                !self.state.lock().unwrap().written_sidecars.is_empty(),
                "inherited sidecar read began before Add D sidecar was written"
            );
            return Err(KernelError::generic(
                "injected inherited-sidecar read failure",
            ));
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

async fn sidecar_tags_in_root(
    store: &InMemory,
    version: u64,
) -> Vec<HashMap<String, Option<String>>> {
    let bytes = store
        .get(&Path::from(format!(
            "_delta_log/{version:020}.checkpoint.parquet"
        )))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let batches = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let mut result = Vec::new();
    for batch in batches {
        let sidecar = batch
            .column_by_name("sidecar")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let tags = sidecar
            .column_by_name("tags")
            .unwrap()
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if !sidecar.is_valid(row) {
                continue;
            }
            let entries = tags.value(row);
            let entries = entries.as_any().downcast_ref::<StructArray>().unwrap();
            let keys = entries
                .column_by_name("key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = entries
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            result.push(
                (0..entries.len())
                    .map(|index| {
                        (
                            keys.value(index).to_owned(),
                            values
                                .is_valid(index)
                                .then(|| values.value(index).to_owned()),
                        )
                    })
                    .collect(),
            );
        }
    }
    result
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

#[rstest]
#[case::append(vec![vec![create_add_action("D")]], true, false, vec!["A", "B", "D"], vec![])]
#[case::tail_compaction(
    vec![vec![create_add_action("D")],
         vec![
             Action::Remove(crate::actions::Remove {
                 path: "D".into(), deletion_timestamp: Some(i64::MAX), data_change: false,
                 default_row_commit_version: Some(1),
                 ..Default::default()
             }),
             Action::Add(Add { path: "E".into(), data_change: false, ..Default::default() }),
             commit_info(Some("OPTIMIZE")),
         ]],
    true,
    false,
    vec!["A", "B", "E"],
    vec![("D", Some(i64::MAX))]
)]
#[case::inherited_remove(
    vec![vec![create_remove_action("A"), create_add_action("D")]],
    false,
    false,
    vec!["B", "D"],
    vec![("A", Some(i64::MAX))]
)]
#[case::expired_inherited_remove(
    vec![vec![Action::Remove(crate::actions::Remove {
        path: "A".into(), deletion_timestamp: Some(0), ..Default::default()
    })]], false, false, vec!["B"], vec![]
)]
#[case::metadata_readd(
    vec![vec![stats_only_add_a()]],
    false,
    false,
    vec!["A", "B"],
    vec![]
)]
#[case::inherited_tombstone_readd(
    vec![vec![Action::Add(Add {
        path: "old".into(), default_row_commit_version: Some(0), ..Default::default()
    }), commit_info(Some("RESTORE"))]],
    false,
    true,
    vec!["A", "B", "old"],
    vec![]
)]
#[case::metadata_change(vec![vec![create_metadata_action()]], true, false, vec!["A", "B"], vec![])]
#[case::txn_only(vec![vec![txn(1)]], true, false, vec!["A", "B"], vec![])]
#[case::base_tombstone(
    vec![vec![txn(1)]], true, true, vec!["A", "B"], vec![("old", Some(i64::MAX))]
)]
#[tokio::test]
async fn all_or_nothing_reuses_only_unchanged_base(
    #[case] commits: Vec<Vec<Action>>,
    #[case] expect_reuse: bool,
    #[case] base_tombstone: bool,
    #[case] expected_active: Vec<&str>,
    #[case] expected_removed: Vec<(&str, Option<i64>)>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut base_actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
        create_add_action("B"),
    ];
    if base_tombstone {
        base_actions.push(create_remove_action("old"));
    }
    write_commit_to_store(&store, base_actions, 0).await?;
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    base.checkpoint(&engine, Some(&full_spec()))?;
    let (root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let version = commits.len() as u64;
    for (index, actions) in commits.into_iter().enumerate() {
        write_commit_to_store(&store, actions, index as u64 + 1).await?;
    }
    let target = latest_with_crc(&store, expected_active.len()).await?;
    if expect_reuse {
        target.checkpoint_incremental(
            &guarded_engine(store.clone(), &inherited)?,
            incremental_options(),
        )?;
    } else {
        target.checkpoint_incremental(&engine, incremental_options())?;
    }
    let (root, leaves) = checkpoint_rows(&store, version).await;
    let reused = inherited.intersection(&sidecars(&root)).count();
    assert_eq!(reused, if expect_reuse { inherited.len() } else { 0 });
    let mut active: Vec<&str> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, expected_active);
    let mut removed: Vec<_> = leaves
        .iter()
        .filter_map(|row| {
            row["remove"]["path"]
                .as_str()
                .map(|path| (path, row["remove"]["deletionTimestamp"].as_i64()))
        })
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, expected_removed);
    assert_hint_counts(&store, version).await;
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    assert_eq!(fresh.log_segment().checkpoint_version, Some(version));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn successive_compactions_merge_inherited_and_tail_remove_summaries(
    #[values(false, true)] tail_is_older: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let original = crate::utils::current_time_ms()? - 3_600_000;
    let first = if tail_is_older {
        original - 20
    } else {
        original + 20
    };
    let remove = |path: &str, timestamp, origin| {
        Action::Remove(crate::actions::Remove {
            path: path.into(),
            deletion_timestamp: Some(timestamp),
            default_row_commit_version: Some(origin),
            data_change: false,
            ..Default::default()
        })
    };
    let mut actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        remove("old", original, 0),
    ];
    actions.extend(["A", "B", "C", "D"].map(create_add_action));
    write_commit_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (mut previous_root, _) = checkpoint_rows(&store, 0).await;
    let mut expected = vec![("old".to_owned(), Some(original))];
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    for (generation, (path, timestamp)) in [("tail-1", first), ("tail-2", original - 30)]
        .into_iter()
        .enumerate()
    {
        let version = 2 * (generation as u64 + 1);
        write_commit_to_store(&store, vec![create_add_action(path)], version - 1).await?;
        write_commit_to_store(
            &store,
            vec![
                remove(path, timestamp, version as i64 - 1),
                commit_info(Some("OPTIMIZE")),
            ],
            version,
        )
        .await?;
        let inherited = sidecars(&previous_root);
        let target = latest_with_crc(&store, 4).await?;
        target.checkpoint_incremental(
            &guarded_engine(store.clone(), &inherited)?,
            incremental_options(),
        )?;
        let events: Vec<_> = reporter
            .events()
            .into_iter()
            .filter_map(|event| match event {
                MetricEvent::CheckpointWriteSuccess(event) if event.version == version => {
                    Some(event)
                }
                _ => None,
            })
            .collect();
        let [event] = events.as_slice() else {
            panic!("expected one checkpoint success for version {version}, got {events:?}");
        };
        let CheckpointWriteOutcome::Written { stats } = &event.outcome else {
            panic!("expected a written checkpoint");
        };
        let (root, leaves) = checkpoint_rows(&store, version).await;
        assert!(inherited.is_subset(&sidecars(&root)));
        assert_eq!(stats.num_reused_sidecars, inherited.len() as u64);
        assert_eq!(sidecars(&root).len(), inherited.len() + 1);
        expected.push((path.to_owned(), Some(timestamp)));
        expected.sort_unstable();
        let mut actual: Vec<_> = leaves
            .iter()
            .filter_map(|row| {
                row["remove"]["path"]
                    .as_str()
                    .map(|path| (path.to_owned(), row["remove"]["deletionTimestamp"].as_i64()))
            })
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        let mut adds: Vec<_> = leaves
            .iter()
            .filter_map(|row| row["add"]["path"].as_str())
            .collect();
        adds.sort_unstable();
        assert_eq!(adds, ["A", "B", "C", "D"]);
        let tags = &root
            .iter()
            .find_map(|row| row.get("checkpointMetadata"))
            .unwrap()["tags"];
        assert!(tags.get("kernel.removeRowVersionsComplete").is_none());
        assert!(tags.get("delta.minRemoveDeletionTimestamp").is_none());
        assert_eq!(tags["numOfAddFiles"], "4");
        assert_eq!(tags["sidecarNumActions"], (4 + expected.len()).to_string());
        assert_eq!(stats.num_remove_files, expected.len() as u64);
        assert_eq!(stats.num_actions, (root.len() + leaves.len()) as u64);
        assert_hint_counts(&store, version).await;
        previous_root = root;
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_appends_reuse_unversioned_tombstones() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let original_timestamp = crate::utils::current_time_ms()? - 3_600_000;
    let actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        Action::Remove(Remove {
            path: "old".into(),
            deletion_timestamp: Some(original_timestamp),
            ..Default::default()
        }),
    ];
    write_actions_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (mut previous_root, _) = checkpoint_rows(&store, 0).await;
    for (version, path) in [(1, "A"), (2, "B")] {
        let previous = sidecars(&previous_root);
        let summary = previous_root
            .iter()
            .find_map(|row| row.get("checkpointMetadata"))
            .unwrap();
        assert!(
            summary["tags"]
                .get("kernel.removeRowVersionsComplete")
                .is_none()
        );
        write_commit_to_store(&store, vec![create_add_action(path)], version).await?;
        let target = Snapshot::builder_for("memory:///").build(&engine)?;
        let result = target.checkpoint_incremental(
            &guarded_engine(store.clone(), &previous)?,
            SidecarOptions::default(),
        )?;
        let stats = result.report.completed.unwrap();
        assert_eq!(stats.num_reused_sidecars, previous.len() as u64);
        assert_eq!(stats.num_add_files, version);
        assert_eq!(stats.num_remove_files, 1);
        let (root, leaves) = checkpoint_rows(&store, version).await;
        assert!(previous.is_subset(&sidecars(&root)));
        let removed: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0]["path"], "old");
        assert_eq!(removed[0]["deletionTimestamp"], original_timestamp);
        assert!(removed[0]["defaultRowCommitVersion"].is_null());
        assert_hint_counts(&store, version).await;
        previous_root = root;
    }
    Ok(())
}

#[rstest]
#[case::missing_action_count("sidecarNumActions", None)]
#[case::inconsistent_add_count("numOfAddFiles", Some("999"))]
#[case::malformed_action_count("sidecarNumActions", Some("not-a-number"))]
#[case::inconsistent_size("sidecarSizeInBytes", Some("999"))]
#[case::incompatible_schema("sidecarFileSchema", Some("{}"))]
#[tokio::test]
async fn invalid_base_proof_falls_back_to_full_checkpoint(
    #[case] tag: &str,
    #[case] replacement: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let tags = root
        .iter_mut()
        .find_map(|row| row.get_mut("checkpointMetadata"))
        .unwrap()["tags"]
        .as_object_mut()
        .unwrap();
    if let Some(value) = replacement {
        tags.insert(tag.into(), json!(value));
    } else {
        tags.remove(tag);
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    latest_with_crc(&store, 1)
        .await?
        .checkpoint_incremental(&engine, incremental_options())?;
    let (new_root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.intersection(&sidecars(&new_root)).count(), 0);
    assert_eq!(
        leaves
            .iter()
            .filter(|row| row["add"]["path"] == "A")
            .count(),
        1
    );
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::reuse(false, false)]
#[case::missing_summary_fallback(true, false)]
#[case::inherited_removes(false, true)]
#[case::inherited_removes_fallback(true, true)]
#[tokio::test(flavor = "multi_thread")]
async fn reuse_checkpoint_metrics_count_input_work_and_published_rows(
    #[case] missing_summary: bool,
    #[case] inherited_removes: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut base_actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
        create_add_action("B"),
    ];
    if inherited_removes {
        base_actions.extend([create_remove_action("old-1"), create_remove_action("old-2")]);
    }
    write_commit_to_store(&store, base_actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (mut base_root, base_leaves) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    assert!(!inherited.is_empty());
    assert_eq!(base_leaves.len(), if inherited_removes { 4 } else { 2 });
    let root_rows = base_root.len() as u64;
    let sidecar_rows = base_leaves.len() as u64;
    if missing_summary {
        base_root
            .iter_mut()
            .find_map(|row| row.get_mut("checkpointMetadata"))
            .unwrap()["tags"]
            .as_object_mut()
            .unwrap()
            .remove("sidecarNumActions");
        replace_base_root_with_json(&store, &base_root).await;
    }
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let reporter = Arc::new(CapturingReporter::default());
    let event = {
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let target = latest_with_crc(&store, 2).await?;
        let result = target.checkpoint_incremental(&engine, incremental_options())?;
        let event = single_checkpoint_success(&reporter);
        assert_eq!(event.fallback, result.report.fallback);
        event
    };
    assert_eq!(
        event.fallback,
        missing_summary.then_some(CheckpointIneligibility::IncompleteSummary)
    );
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    let final_sidecars = sidecars(&root);
    let reused = inherited.intersection(&final_sidecars).count() as u64;
    assert_eq!(
        reused,
        if missing_summary {
            0
        } else {
            inherited.len() as u64
        }
    );
    assert_eq!(event.mode, CheckpointWriteMode::V2ReusingEligibleSidecars);
    assert_eq!(event.version, 1);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(stats.num_reused_sidecars, reused);
    assert_eq!(stats.num_sidecars, final_sidecars.len() as u64);
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(
        stats.num_remove_files,
        if inherited_removes { 2 } else { 0 }
    );
    assert_eq!(stats.num_actions, (root.len() + leaves.len()) as u64);
    assert_eq!(event.processing_stats.num_actions_from_log_tail, 2);
    // Fallback reads the root during preflight, then reads it and its sidecars again.
    assert_eq!(
        event.processing_stats.num_actions_from_checkpoint,
        if missing_summary {
            2 * root_rows + sidecar_rows
        } else {
            root_rows
        }
    );
    assert_eq!(
        event.output_stats.num_sidecars_written,
        if missing_summary {
            final_sidecars.len() as u64
        } else {
            0
        }
    );
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[tokio::test]
async fn many_retained_transactions_do_not_force_full_replay() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let mut actions = vec![
        create_metadata_action(),
        create_v2_checkpoint_protocol_action(),
        create_add_action("A"),
    ];
    // One sidecar, but enough distinct application IDs to exceed the former root row limit.
    let transactions = 10_001;
    actions.extend(
        (0..transactions).map(|i| Action::Txn(SetTransaction::new(format!("app-{i}"), 0, None))),
    );
    write_commit_to_store(&store, actions, 0).await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);
    write_commit_to_store(&store, vec![create_add_action("B")], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let result = latest_with_crc(&store, 2)
        .await?
        .checkpoint_incremental(&guarded, SidecarOptions::default())?;
    assert_eq!(result.report.fallback, None);
    let stats = result.report.completed.unwrap();
    assert_eq!((stats.num_add_files, stats.num_reused_sidecars), (2, 1));
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_subset(&sidecars(&root)));
    let app_ids: HashSet<_> = root
        .iter()
        .filter_map(|row| row["txn"]["appId"].as_str())
        .collect();
    assert_eq!(app_ids.len(), transactions);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[tokio::test]
async fn blind_append_with_row_tracking_supported_but_disabled_falls_back() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "false".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]));
    write_commit_to_store(
        &store,
        vec![
            metadata,
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);

    // Even a fresh file version and an explicit blind append cannot replace enablement.
    let append = CommitInfo::new(1, None, Some("WRITE".into()), None, true);
    write_commit_to_store(
        &store,
        vec![Action::CommitInfo(append), create_add_action("B")],
        1,
    )
    .await?;
    let result = latest_with_crc(&store, 2)
        .await?
        .checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::Written);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::RowTracking)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    Ok(())
}

#[rstest]
#[case::first_checkpoint(false)]
#[case::inline_no_sidecar_base(true)]
#[tokio::test(flavor = "multi_thread")]
async fn missing_or_inline_base_writes_full_sidecar_checkpoint(
    #[case] inline_base: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    if inline_base {
        Snapshot::builder_for("memory:///")
            .build(&engine)?
            .checkpoint(
                &engine,
                Some(&CheckpointSpec::V2(V2CheckpointConfig::NoSidecar)),
            )?;
        let (base_root, _) = checkpoint_rows(&store, 0).await;
        assert!(sidecars(&base_root).is_empty());
        assert!(base_root.iter().any(|row| row["add"]["path"] == "A"));
        write_commit_to_store(&store, vec![txn(1)], 1).await?;
    }
    let version = u64::from(inline_base);
    latest_with_crc(&store, 1)
        .await?
        .checkpoint_incremental(&engine, incremental_options())?;
    let (root, leaves) = checkpoint_rows(&store, version).await;
    assert_eq!(sidecars(&root).len(), 1);
    assert!(root.iter().all(|row| row["add"]["path"].is_null()));
    assert_eq!(
        leaves
            .iter()
            .filter(|row| row["add"]["path"] == "A")
            .count(),
        1
    );
    assert_hint_counts(&store, version).await;
    Ok(())
}

#[rstest]
#[case::full(V2CheckpointConfig::WithSidecar {
    file_actions_per_sidecar_hint: Some(0),
})]
#[tokio::test(flavor = "multi_thread")]
async fn full_spec_rejects_zero_sidecar_hint_without_publication(
    #[case] config: V2CheckpointConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let hint_before = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let no_base_reads = DelegatingEngine::new(Arc::new(SyncEngine::new_with_store(store.clone())))
        .with_parquet_handler(Arc::new(FailBaseRootParquet {
            inner: engine.parquet_handler(),
        }));
    assert!(matches!(
        target.checkpoint(&no_base_reads, Some(&CheckpointSpec::V2(config))),
        Err(Error::Kernel(KernelError::CheckpointWrite(_)))
    ));
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000001.checkpoint.parquet"
            ))
            .await
            .is_err()
    );
    let hint_after = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    assert_eq!(hint_after, hint_before);
    Ok(())
}

#[derive(Clone, Copy)]
enum RootEdit {
    NullTags,
    MissingCheckpointMetadata,
    WrongCheckpointVersion,
    DuplicateSidecar,
}

#[rstest]
#[case::null_tags(RootEdit::NullTags, false)]
#[case::missing_checkpoint_metadata(RootEdit::MissingCheckpointMetadata, true)]
#[case::wrong_checkpoint_version(RootEdit::WrongCheckpointVersion, true)]
#[case::duplicate_sidecar(RootEdit::DuplicateSidecar, true)]
#[tokio::test(flavor = "multi_thread")]
async fn malformed_base_root_falls_back_or_errors_before_publication(
    #[case] edit: RootEdit,
    #[case] expect_error: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let hint_before = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    match edit {
        RootEdit::NullTags => {
            root.iter_mut()
                .find_map(|row| row.get_mut("checkpointMetadata"))
                .unwrap()["tags"] = Value::Null;
        }
        RootEdit::MissingCheckpointMetadata => {
            root.retain(|row| row["checkpointMetadata"].is_null());
        }
        RootEdit::WrongCheckpointVersion => {
            root.iter_mut()
                .find_map(|row| row.get_mut("checkpointMetadata"))
                .unwrap()["version"] = json!(99);
        }
        RootEdit::DuplicateSidecar => {
            root.push(
                root.iter()
                    .find(|row| row["sidecar"]["path"].is_string())
                    .unwrap()
                    .clone(),
            );
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    let result = target.checkpoint_incremental(&engine, incremental_options());
    if expect_error {
        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::InvalidCheckpoint(_)))
        ));
        assert!(
            store
                .head(&Path::from(
                    "_delta_log/00000000000000000001.checkpoint.parquet"
                ))
                .await
                .is_err()
        );
        let hint_after = store
            .get(&Path::from("_delta_log/_last_checkpoint"))
            .await?
            .bytes()
            .await?;
        assert_eq!(hint_after, hint_before);
    } else {
        result?;
        let (new_root, leaves) = checkpoint_rows(&store, 1).await;
        assert!(inherited.is_disjoint(&sidecars(&new_root)));
        assert_eq!(
            leaves
                .iter()
                .filter(|row| row["add"]["path"] == "A")
                .count(),
            1
        );
        assert_hint_counts(&store, 1).await;
    }
    Ok(())
}

#[tokio::test]
async fn ordinary_reuse_preserves_nullable_sidecar_tags_without_reading_sidecars()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    for row in &mut root {
        if row["sidecar"]["path"].is_string() {
            row["sidecar"]["tags"] = json!({"keep": "value", "nullable": null});
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    target.checkpoint_incremental(
        &guarded_engine(store.clone(), &inherited)?,
        incremental_options(),
    )?;
    let (new_root, _) = checkpoint_rows(&store, 1).await;
    assert_eq!(sidecars(&new_root), inherited);
    assert_eq!(
        sidecar_tags_in_root(&store, 1).await,
        vec![HashMap::from([
            ("keep".into(), Some("value".into())),
            ("nullable".into(), None)
        ])]
    );
    assert_hint_counts(&store, 1).await;
    Ok(())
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
        target.checkpoint(&guarded, Some(&full_spec()))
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
#[case::full(false, false)]
#[case::cold(true, false)]
#[case::warm(true, true)]
#[tokio::test]
async fn base_root_read_error_does_not_publish_a_checkpoint(
    #[case] incremental: bool,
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
    let error = if incremental {
        target
            .checkpoint_incremental(&guarded, incremental_options())
            .unwrap_err()
    } else {
        target.checkpoint(&guarded, Some(&full_spec())).unwrap_err()
    };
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

#[tokio::test]
async fn fresh_append_skips_inherited_sidecar_io() -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A", "B"]).await?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    write_commit_to_store(&store, vec![create_add_action("fresh-D")], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let reporter = Arc::new(CapturingReporter::default());
    let event = {
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let target = latest_with_crc(&store, 3).await?;
        let checkpointed = target
            .checkpoint_incremental(&guarded, incremental_options())?
            .snapshot;
        assert_eq!(
            checkpointed.known_checkpoint_type(),
            Some(crate::checkpoint::SelectedCheckpointType::V2)
        );
        single_checkpoint_success(&reporter)
    };
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_subset(&sidecars(&root)));
    assert_eq!(sidecars(&root).len(), inherited.len() + 1);
    assert_eq!(event.mode, CheckpointWriteMode::V2ReusingEligibleSidecars);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(stats.num_reused_sidecars, inherited.len() as u64);
    assert_eq!(stats.num_sidecars, sidecars(&root).len() as u64);
    assert_eq!(event.output_stats.num_sidecars_written, 1);
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, ["A", "B", "fresh-D"]);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::inherited_remove(vec![create_remove_action("A")], vec![], None)]
#[case::analyze_readd(
    vec![stats_only_add_a()],
    vec!["A"],
    Some(r#"{"numRecords":7}"#)
)]
#[case::protocol_with_fresh_add(
    vec![create_v2_checkpoint_protocol_action(), create_add_action("D")],
    vec!["A", "D"],
    None
)]
#[tokio::test]
async fn reuse_rejects_unsafe_tail_actions(
    #[case] tail: Vec<Action>,
    #[case] expected_active: Vec<&str>,
    #[case] expected_a_stats: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    write_commit_to_store(&store, tail, 1).await?;
    latest_with_crc(&store, expected_active.len())
        .await?
        .checkpoint_incremental(&engine, incremental_options())?;
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.intersection(&sidecars(&root)).count(), 0);
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, expected_active);
    let actual_a_stats = leaves
        .iter()
        .find(|row| row["add"]["path"] == "A")
        .and_then(|row| row["add"]["stats"].as_str());
    assert_eq!(actual_a_stats, expected_a_stats);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[case::older_remove_a(create_remove_action("A"), vec!["B", "D"], None)]
#[case::older_stats_only_add_a(
    stats_only_add_a(),
    vec!["A", "B", "D"],
    Some(r#"{"numRecords":7}"#)
)]
#[tokio::test(flavor = "multi_thread")]
async fn late_tail_fallback_keeps_already_written_add_sidecar(
    #[case] older_action: Action,
    #[case] expected_active: Vec<&str>,
    #[case] expected_a_stats: Option<&str>,
    #[values(1, 50_000)] hint: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A"]).await?;
    write_commit_to_store(
        &store,
        vec![
            create_add_action("B"),
            txn(0),
            Action::DomainMetadata(DomainMetadata::new("app.test".into(), "old".into())),
        ],
        1,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(engine.as_ref())?
        .checkpoint(engine.as_ref(), Some(&full_spec()))?;
    let (base_root, base_leaves) = checkpoint_rows(&store, 1).await;
    let inherited = sidecars(&base_root);
    assert_eq!(inherited.len(), 2);
    write_commit_to_store(
        &store,
        vec![
            older_action,
            txn(1),
            Action::DomainMetadata(DomainMetadata::remove("app.test".into(), "old".into())),
        ],
        2,
    )
    .await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 3).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites {
        partial_tail: hint > 1,
        ..Default::default()
    }));
    let tracked = tracked_tail_engine(engine.clone(), state.clone(), false);
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = latest_with_crc(&store, expected_active.len()).await?;
    let options = SidecarOptions {
        file_actions_per_sidecar_hint: NonZeroUsize::new(hint),
    };
    let result = target.checkpoint_incremental(&tracked, options)?;
    let event = single_checkpoint_success(&reporter);
    assert_eq!(event.fallback, result.report.fallback);
    assert!(event.to_string().contains("fallback=inherited_file"));
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::InheritedFile)
    );
    assert_eq!(
        result.report.completed_mode(),
        Some(CheckpointWriteMode::V2WithSidecars)
    );
    assert_eq!(result.outcome, CheckpointWriteResult::Written);

    let observed = state.lock().unwrap().clone();
    let expected_reads = HashMap::from([
        ("00000000000000000003.json".to_owned(), 1),
        ("00000000000000000002.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
    let (root, leaves) = checkpoint_rows(&store, 3).await;
    let final_sidecars = sidecars(&root);
    assert!(inherited.is_disjoint(&final_sidecars));
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_reused_sidecars, 0);
    assert_eq!(stats.num_sidecars, final_sidecars.len() as u64);
    assert_eq!(
        result.report.output.num_sidecars_written,
        final_sidecars.len() as u64
    );
    assert_eq!(
        result.report.processing.num_actions_from_checkpoint,
        (base_root.len() + base_leaves.len()) as u64
    );
    let mut written_names = HashSet::new();
    let mut d_sidecars = Vec::new();
    for path in &observed.written_sidecars {
        let url = Url::parse(path)?;
        let filename = url.path().rsplit('/').next().unwrap().to_owned();
        written_names.insert(filename.clone());
        let rows = parquet_rows(&store, url.path().trim_start_matches('/')).await;
        if rows.iter().any(|row| row["add"]["path"] == "D") {
            d_sidecars.push(filename);
        }
    }
    assert_eq!(d_sidecars.len(), 1, "Add D must be written to one sidecar");
    assert!(final_sidecars.contains(&d_sidecars[0]));
    assert_eq!(
        final_sidecars, written_names,
        "no written sidecar is abandoned"
    );
    assert_eq!(
        leaves
            .iter()
            .filter(|row| row["add"]["path"] == "D")
            .count(),
        1,
        "Add D must not be replayed into another sidecar"
    );
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, expected_active);
    let actual_a_stats = leaves
        .iter()
        .find(|row| row["add"]["path"] == "A")
        .and_then(|row| row["add"]["stats"].as_str());
    assert_eq!(actual_a_stats, expected_a_stats);
    let fresh = Snapshot::builder_for("memory:///").build(engine.as_ref())?;
    for view in [&result.snapshot, &fresh] {
        assert_eq!(view.log_segment().checkpoint_version, Some(3));
        assert!(view.log_segment().listed.ascending_commit_files.is_empty());
        assert_eq!(
            view.reader()
                .get_app_id_version("checkpoint-test", engine.as_ref())?,
            Some(1)
        );
        assert_eq!(
            view.reader()
                .get_domain_metadata("app.test", engine.as_ref())?,
            None
        );
    }
    let txns: Vec<_> = root
        .iter()
        .filter(|row| row["txn"]["appId"] == "checkpoint-test")
        .collect();
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0]["txn"]["version"], 1);
    assert!(
        root.iter()
            .all(|row| row["domainMetadata"]["domain"] != "app.test")
    );
    assert_hint_counts(&store, 3).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn reuse_reads_each_tail_json_once_without_inherited_sidecar_io()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    let (base_root, base_leaves) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    assert!(base_leaves.iter().all(|row| row["add"]["path"] != "D"));
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let target = latest_with_crc(&store, 3).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let guarded = guarded_engine(store.clone(), &inherited)?;
    let tracked = tracked_tail_engine(Arc::new(guarded), state.clone(), false);
    target.checkpoint_incremental(&tracked, incremental_options())?;

    let observed = state.lock().unwrap().clone();
    let expected_reads = HashMap::from([
        ("00000000000000000002.json".to_owned(), 1),
        ("00000000000000000001.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
    let (root, leaves) = checkpoint_rows(&store, 2).await;
    let final_sidecars = sidecars(&root);
    assert!(inherited.is_subset(&final_sidecars));
    assert_eq!(final_sidecars.len(), inherited.len() + 1);
    assert_eq!(observed.written_sidecars.len(), 1);
    let written = Url::parse(&observed.written_sidecars[0])?;
    assert!(final_sidecars.contains(written.path().rsplit('/').next().unwrap()));
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, ["A", "B", "D"]);
    assert_hint_counts(&store, 2).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn late_tail_json_error_after_sidecar_flush_does_not_publish_root_or_hint()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A"]).await?;
    write_commit_to_store(&store, vec![create_remove_action("A")], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let target = latest_with_crc(&store, 1).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let tracked = tracked_tail_engine(engine, state.clone(), true);
    let result = target.checkpoint_incremental(&tracked, incremental_options());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("injected older-tail JSON error")
    );
    assert!(
        !state.lock().unwrap().written_sidecars.is_empty(),
        "error must follow a completed Add D sidecar write"
    );
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000002.checkpoint.parquet"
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

#[tokio::test(flavor = "multi_thread")]
async fn inherited_sidecar_read_error_after_tail_flush_preserves_base_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    write_base_checkpoint(&store, engine.as_ref(), &["A", "B"]).await?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let hint_before = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    write_commit_to_store(&store, vec![create_remove_action("A")], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("D")], 2).await?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let tracked: Arc<dyn Engine> =
        Arc::new(tracked_tail_engine(engine.clone(), state.clone(), false));
    let failing = DelegatingEngine::new(tracked.clone()).with_parquet_handler(Arc::new(
        FailInheritedSidecarParquet {
            inner: tracked.parquet_handler(),
            inherited: inherited.clone(),
            state: state.clone(),
        },
    ));
    let reporter = Arc::new(CapturingReporter::default());
    let (version, error) = {
        // The snapshot and its child checkpoint span must use the same tracing subscriber.
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let target = latest_with_crc(&store, 2).await?;
        let error = target
            .checkpoint_incremental(&failing, incremental_options())
            .unwrap_err();
        (target.version(), error)
    };
    assert!(
        error
            .to_string()
            .contains("injected inherited-sidecar read failure")
    );
    let observed = state.lock().unwrap().clone();
    assert!(
        !observed.written_sidecars.is_empty(),
        "late failure must follow a completed Add D sidecar write"
    );
    let events = reporter.events();
    let mut writes = events.iter().filter(|event| {
        matches!(
            event,
            MetricEvent::CheckpointWriteFailure(_) | MetricEvent::CheckpointWriteSuccess(_)
        )
    });
    let Some(MetricEvent::CheckpointWriteFailure(failure)) = writes.next() else {
        panic!("expected a checkpoint failure event, got {events:?}");
    };
    assert!(writes.next().is_none());
    assert_eq!(failure.version, version);
    assert!(failure.processing_stats.num_actions_from_log_tail > 0);
    assert_eq!(
        failure.output_stats.num_sidecars_written,
        observed.written_sidecars.len() as u64
    );
    assert!(failure.output_stats.bytes_written > 0);
    let expected_reads = HashMap::from([
        ("00000000000000000002.json".to_owned(), 1),
        ("00000000000000000001.json".to_owned(), 1),
    ]);
    assert_eq!(observed.tail_requests, expected_reads);
    assert_eq!(observed.tail_batches, expected_reads);
    assert!(
        store
            .head(&Path::from(
                "_delta_log/00000000000000000002.checkpoint.parquet"
            ))
            .await
            .is_err()
    );
    let hint_after = store
        .get(&Path::from("_delta_log/_last_checkpoint"))
        .await?
        .bytes()
        .await?;
    assert_eq!(hint_after, hint_before);

    let prior = Snapshot::builder_for("memory:///")
        .at_version(0)
        .build(engine.as_ref())?;
    assert_eq!(prior.log_segment().checkpoint_version, Some(0));
    let (root, leaves) = checkpoint_rows(&store, 0).await;
    assert_eq!(sidecars(&root), inherited);
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, ["A", "B"]);
    Ok(())
}

fn output_schema(writer: &super::CheckpointWriter) -> KernelResult<SchemaRef> {
    let context = &writer.schema_context;
    crate::action_reconciliation::file_metadata::build_checkpoint_transform(
        &context.stats_config,
        &writer.read_schema,
        &context.stats_schema,
        context.partition_schema.as_ref(),
    )
    .map(|(schema, _)| schema)
}

#[rstest]
#[case::short_checkpoint("delta.checkpointRetentionDuration", "interval 47 hours", false)]
#[case::short_log("delta.logRetentionDuration", "interval 1 day", false)]
#[case::exact_boundary("delta.logRetentionDuration", "interval 48 hours", true)]
#[case::malformed("delta.logRetentionDuration", "interval 2 days -1 hour", false)]
#[case::overflow(
    "delta.checkpointRetentionDuration",
    "interval 9223372036854775807 days",
    false
)]
fn retention_is_conservative(#[case] key: &str, #[case] value: &str, #[case] allowed: bool) {
    assert_eq!(
        super::cleanup_retention_allows_reuse(&HashMap::from([(key.to_owned(), value.to_owned())])),
        allowed
    );
}

#[rstest]
#[case::unknown_policy("other")]
#[case::v2_without_support("v2")]
#[tokio::test(flavor = "multi_thread")]
async fn policy_cannot_grant_v2_support(#[case] policy: &str) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let metadata = create_metadata_action_with_config(HashMap::from([(
        "delta.checkpointPolicy".into(),
        policy.into(),
    )]));
    let protocol = Action::Protocol(Protocol::try_new_legacy(1, 2)?);
    write_commit_to_store(&store, vec![metadata, protocol], 0).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::Written);
    assert_eq!(
        result.report.completed_mode(),
        Some(CheckpointWriteMode::V1)
    );
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::V2Unsupported)
    );
    assert_eq!(result.report.output.num_sidecars_written, 0);
    Ok(())
}

#[tokio::test]
async fn duplicate_checkpoint_skips_all_io_for_every_request() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let engine = crate::engine::CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    for spec in [None, Some(full_spec())] {
        let (outcome, existing) = snapshot.checkpoint(&engine, spec.as_ref())?;
        assert_eq!(outcome, CheckpointWriteResult::AlreadyExists);
        assert!(Arc::ptr_eq(&existing, &snapshot));
    }
    let result = snapshot.checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::AlreadyExists);
    assert!(Arc::ptr_eq(&result.snapshot, &snapshot));
    assert_eq!(result.report.format, None);
    assert_eq!(result.report.completed_mode(), None);
    assert!(result.report.completed.is_none());
    assert!(result.report.fallback.is_none());
    assert_eq!(result.report.processing, Default::default());
    assert_eq!(result.report.output, Default::default());
    Ok(())
}

#[tokio::test]
async fn unrelated_tail_protocol_upgrade_forces_full_checkpoint() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    assert_eq!(inherited.len(), 1);

    // Adding support for appendOnly leaves Row Tracking enabled.
    let protocol = Protocol::try_new_modern(
        ["v2Checkpoint"],
        [
            "v2Checkpoint",
            "domainMetadata",
            "rowTracking",
            "appendOnly",
        ],
    )?;
    write_commit_to_store(&store, vec![Action::Protocol(protocol)], 1).await?;
    write_commit_to_store(&store, vec![create_add_action("B")], 2).await?;
    let result = latest_with_crc(&store, 2)
        .await?
        .checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::Written);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::ProtocolChange)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(stats.num_add_files, 2);
    assert_eq!(stats.num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 2).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    assert_hint_counts(&store, 2).await;
    Ok(())
}

#[tokio::test]
async fn restore_repeating_protocol_blocks_reuse_of_legacy_tombstone() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_actions_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            Action::Remove(Remove {
                path: "old".into(),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec_with_hint(None)))?;
    // The restored Add gets the current version. Only the repeated protocol disqualifies it.
    write_commit_to_store(
        &store,
        vec![
            commit_info(Some("RESTORE")),
            create_add_action("old"),
            create_v2_checkpoint_protocol_action(),
        ],
        1,
    )
    .await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = snapshot.checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::Written);
    assert_eq!(result.report.selected_tail_actions, Some(2));
    assert_eq!(result.report.output.num_sidecars_written, 1);
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::ProtocolChange)
    );
    let stats = result.report.completed.unwrap();
    assert_eq!(
        (
            stats.num_add_files,
            stats.num_remove_files,
            stats.num_reused_sidecars
        ),
        (1, 0, 0)
    );
    let (_, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0]["add"]["path"], "old");
    assert_eq!(leaves[0]["add"]["defaultRowCommitVersion"], 1);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[tokio::test]
async fn tail_compaction_matches_full_checkpoint() -> crate::Result<()> {
    let Action::Metadata(metadata) = create_metadata_action() else {
        panic!("expected metadata");
    };
    let mut results = Vec::new();
    for incremental in [false, true] {
        let (store, _) = new_in_memory_store();
        let engine = SyncEngine::new_with_store(store.clone());
        write_commit_to_store(
            &store,
            vec![
                Action::Metadata(metadata.clone()),
                create_v2_checkpoint_protocol_action(),
                create_add_action("A"),
                create_remove_action("old"),
                txn(0),
            ],
            0,
        )
        .await?;
        Snapshot::builder_for("memory:///")
            .build(&engine)?
            .checkpoint(&engine, Some(&full_spec_with_hint(None)))?;
        let (base, _) = checkpoint_rows(&store, 0).await;
        write_commit_to_store(&store, vec![create_add_action("D"), txn(1)], 1).await?;
        let remove = Action::Remove(Remove {
            path: "D".into(),
            deletion_timestamp: Some(i64::MAX),
            default_row_commit_version: Some(1),
            ..Default::default()
        });
        write_commit_to_store(&store, vec![remove, create_add_action("E"), txn(2)], 2).await?;
        let target = Snapshot::builder_for("memory:///").build(&engine)?;
        if incremental {
            let guard = guarded_engine(store.clone(), &sidecars(&base))?;
            let result = target.checkpoint_incremental(&guard, SidecarOptions::default())?;
            let stats = result.report.completed.unwrap();
            assert_eq!(stats.num_reused_sidecars, 1);
            assert_eq!((stats.num_add_files, stats.num_remove_files), (2, 2));
        } else {
            let (outcome, _) = target.checkpoint(&engine, Some(&full_spec_with_hint(None)))?;
            assert_eq!(outcome, CheckpointWriteResult::Written);
        }
        assert_hint_counts(&store, 2).await;
        let (root, mut actions) = checkpoint_rows(&store, 2).await;
        actions.extend(
            root.into_iter()
                .filter(|row| row["sidecar"].is_null() && row["checkpointMetadata"].is_null()),
        );
        actions.sort_by_cached_key(Value::to_string);
        results.push(actions);
    }
    assert_eq!(results[0], results[1]);
    Ok(())
}

#[rstest]
#[case::backfill(false, CheckpointIneligibility::MetadataTransition)]
#[case::protocol(true, CheckpointIneligibility::IncompatibleBase)]
#[tokio::test]
async fn target_tracking_cannot_prove_base_tracking(
    #[case] change_protocol: bool,
    #[case] reason: CheckpointIneligibility,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    let original = Snapshot::builder_for("memory:///").build(&engine)?;
    let updated = Action::Metadata(original.table_configuration().metadata().clone());
    write_commit_to_store(&store, vec![updated, create_add_action("A")], 1).await?;
    let latest = Snapshot::builder_for("memory:///").build(&engine)?;
    write_crc_to_store(&store, &latest, 1).await?;
    if change_protocol {
        base.iter_mut()
            .find_map(|row| row.get_mut("protocol"))
            .unwrap()["writerFeatures"] = json!(["v2Checkpoint", "domainMetadata"]);
    } else {
        base.iter_mut()
            .find_map(|row| row.get_mut("metaData"))
            .unwrap()["configuration"]["delta.enableRowTracking"] = json!("false");
    }
    replace_base_root_with_json(&store, &base).await;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let result = target.checkpoint_incremental(&engine, SidecarOptions::default())?;
    assert_eq!(result.outcome, CheckpointWriteResult::Written);
    assert_eq!(result.report.fallback, Some(reason));
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn expired_inherited_removes_are_retained_only_on_reuse(
    #[values(false, true)] incremental: bool,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let timestamp = crate::utils::current_time_ms()? - 3_600_000;
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
            Action::Remove(Remove {
                path: "old".into(),
                deletion_timestamp: Some(timestamp),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec_with_hint(None)))?;
    let (base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    let metadata = create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
        (
            "delta.deletedFileRetentionDuration".into(),
            "interval 1 minute".into(),
        ),
    ]));
    write_commit_to_store(&store, vec![metadata, create_add_action("B")], 1).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    if incremental {
        let result = snapshot.checkpoint_incremental(&guarded, SidecarOptions::default())?;
        let stats = result.report.completed.unwrap();
        assert_eq!(stats.num_remove_files, 1);
        assert_eq!(stats.num_add_files, 2);
    } else {
        snapshot.checkpoint(&engine, Some(&full_spec_with_hint(None)))?;
    }
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.is_subset(&sidecars(&root)), incremental);
    let removes: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
    assert_eq!(removes.len(), usize::from(incremental));
    if incremental {
        assert_eq!(removes[0]["deletionTimestamp"], timestamp);
    }
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    let info = fresh
        .reader()
        .get_checkpoint_info(&guarded.without_plan_executor())?
        .unwrap();
    assert_eq!(info.num_remove_files(), Some(u64::from(incremental)));
    assert_eq!(info.num_add_files(), Some(2));
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[rstest]
#[tokio::test]
async fn checkpoint_summary_skips_commits_and_sidecars(
    #[values(false, true)] missing_adds: bool,
    #[values(false, true)] missing_total: bool,
    #[values(false, true)] missing_schema: bool,
) -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A", "B"]).await?;
    let (mut base, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base);
    if missing_adds || missing_total || missing_schema {
        let tags = base
            .iter_mut()
            .find_map(|row| row.get_mut("checkpointMetadata"))
            .unwrap()["tags"]
            .as_object_mut()
            .unwrap();
        if missing_adds {
            assert!(tags.remove("numOfAddFiles").is_some());
            // A retained hint could independently supply the Add count.
            store
                .delete(&Path::from("_delta_log/_last_checkpoint"))
                .await
                .unwrap();
        }
        if missing_total {
            assert!(tags.remove("sidecarNumActions").is_some());
        }
        if missing_schema {
            tags.remove("sidecarFileSchema");
        }
        replace_base_root_with_json(&store, &base).await;
    }
    write_commit_to_store(&store, vec![create_add_action("C")], 1).await?;
    let snapshot = Snapshot::builder_for("memory:///").build(&engine)?;
    store
        .delete(&Path::from("_delta_log/00000000000000000001.json"))
        .await
        .unwrap();
    let guarded = guarded_engine(store.clone(), &inherited)?.without_plan_executor();
    let summary = snapshot.reader().get_checkpoint_summary(&guarded)?.unwrap();
    assert_eq!(snapshot.version(), 1);
    assert_eq!(summary.version(), 0);
    assert_eq!(summary.num_add_files(), (!missing_adds).then_some(2));
    let counts_known = !missing_adds && !missing_total;
    assert_eq!(summary.num_remove_files(), counts_known.then_some(0));
    assert_eq!(
        summary.average_file_actions_per_sidecar(),
        counts_known.then_some(2.0)
    );
    assert_eq!(summary.num_sidecars(), 1);
    let sidecar = base.iter().find_map(|row| row.get("sidecar")).unwrap();
    assert_eq!(
        summary.sidecar_size_in_bytes(),
        sidecar["sizeInBytes"].as_u64().unwrap()
    );
    assert_eq!(
        summary.oldest_sidecar_modification_time(),
        sidecar["modificationTime"].as_i64()
    );
    if missing_schema {
        assert!(snapshot.cached_checkpoint_info().is_none());
        return Ok(());
    }
    let info = snapshot.reader().get_checkpoint_info(&guarded)?.unwrap();
    assert!(Arc::ptr_eq(info.summary(), &summary));
    let cached = snapshot
        .reader()
        .get_checkpoint_info(&crate::engine::CountingEngine::new_no_io(Arc::new(
            SyncEngine::new(),
        )))?
        .unwrap();
    assert!(Arc::ptr_eq(&info, &cached));
    Ok(())
}

#[rstest]
#[case::new(Some(1), true)]
#[case::base(Some(0), false)]
#[case::negative(Some(-1), false)]
#[case::missing(None, false)]
#[case::future_in_older_commit(Some(2), false)]
#[tokio::test]
async fn versions_checked_before_suppression_and_expiry(
    #[case] origin: Option<i64>,
    #[case] eligible: bool,
    #[values("add", "remove")] action: &str,
    #[values(1, 10)] batch: usize,
) -> KernelResult<()> {
    let older = vec![
        json!({(action): {"path":"same", "defaultRowCommitVersion":origin, "deletionTimestamp":0,
            "dataChange":true, "modificationTime":1, "size":1, "partitionValues":{}}}),
        json!({"commitInfo":{"operation":"UNRECOGNIZED"}}),
    ];
    let newer = vec![json!({"add":{"path":"same", "defaultRowCommitVersion":1,
        "dataChange":true, "modificationTime":1, "size":1, "partitionValues":{}}})];
    assert_eq!(
        classify_tail(vec![older, newer], batch, false).await?,
        eligible
    );
    Ok(())
}

#[rstest]
#[case::enabled("true", "false", true)]
#[case::disabled("false", "false", false)]
#[case::suspended("false", "true", false)]
#[case::ambiguous("true", "true", false)]
#[tokio::test]
async fn intermediate_metadata_cannot_be_hidden_by_reenablement(
    #[case] enabled: &str,
    #[case] suspended: &str,
    #[case] eligible: bool,
) -> KernelResult<()> {
    let new = json!(create_metadata_action());
    let mut old = new.clone();
    old["metaData"]["configuration"]["delta.enableRowTracking"] = json!(enabled);
    old["metaData"]["configuration"]["delta.rowTrackingSuspended"] = json!(suspended);
    assert_eq!(
        classify_tail(vec![vec![old], vec![new]], 1, true).await?,
        eligible
    );
    Ok(())
}

async fn classify_tail(
    commits: Vec<Vec<Value>>,
    rows_per_batch: usize,
    staged: bool,
) -> KernelResult<bool> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let table_root = Url::parse("memory:///")?;
    let paths: Vec<_> = (1..=commits.len() as u64)
        .map(|version| {
            if staged {
                ParsedLogPath::create_parsed_staged_commit(&table_root, version)
            } else {
                ParsedLogPath::create_parsed_published_commit(&table_root, version)
            }
        })
        .collect();
    for (path, rows) in paths.iter().zip(commits) {
        let contents = rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        store
            .put(
                &Path::from(path.location.location.path().trim_start_matches('/')),
                contents.into(),
            )
            .await?;
    }
    let mut tail = SidecarReuseTailValidator::new(
        &engine,
        super::super::CHECKPOINT_ACTIONS_SCHEMA_V2.clone(),
        paths.iter(),
        0,
    )?;
    let files: Vec<_> = paths
        .iter()
        .rev()
        .map(|path| path.location.clone())
        .collect();
    for batch in engine
        .json_handler()
        .read_json_files(&files, tail.read_schema().clone(), None)?
    {
        let batch = ArrowEngineData::try_from_engine_data(batch?)?;
        let batch = batch.record_batch();
        for start in (0..batch.num_rows()).step_by(rows_per_batch) {
            let slice = batch.slice(start, rows_per_batch.min(batch.num_rows() - start));
            tail.process_batch(ActionsBatch::new(
                Box::new(ArrowEngineData::new(slice)),
                true,
            ))?;
        }
    }
    Ok(tail.rejection.is_none())
}

#[rstest]
#[case::recent(100_000, 100_001, true)]
#[case::exactly_now(100_000, 100_000, true)]
#[case::just_inside(1, SIDECAR_REUSE_WINDOW_MS, true)]
#[case::boundary(1, SIDECAR_REUSE_WINDOW_MS + 1, false)]
#[case::old(1, SIDECAR_REUSE_WINDOW_MS + 2, false)]
#[case::zero(0, 100_000, false)]
#[case::negative(-1, 100_000, false)]
#[case::future(100_001, 100_000, false)]
#[case::overflow(i64::MAX, i64::MIN, false)]
fn sidecar_age_is_measured_from_original_modification_time(
    #[case] modification_time: i64,
    #[case] now: i64,
    #[case] eligible: bool,
) {
    assert_eq!(super::sidecar_is_recent(modification_time, now), eligible);
}

#[rstest]
#[case::inside_window(Some(86_401_001), true)]
#[case::at_expiry(Some(86_401_000), false)]
#[case::missing(None, false)]
#[case::zero(Some(0), false)]
#[case::negative(Some(-1), false)]
#[case::future(Some(172_801_001), false)]
#[tokio::test]
async fn base_gate_uses_original_sidecar_timestamps_without_sidecar_reads(
    #[case] modification_time: Option<i64>,
    #[case] eligible: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(modification_time);
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let writer = latest_with_crc(&store, 1)
        .await?
        .create_checkpoint_writer(&engine)?;
    let guarded = guarded_engine(store, &inherited)?;
    let reusable = writer.read_reusable_base(
        &guarded,
        &super::CheckpointMetrics::disabled(),
        &output_schema(&writer)?,
        || Ok(172_801_000),
    );
    if modification_time.is_none() {
        // The protocol requires this field; malformed sidecar actions fail decoding.
        assert!(
            reusable
                .err()
                .expect("missing sidecar timestamp must fail decoding")
                .to_string()
                .contains("modificationTime")
        );
    } else {
        assert_eq!(reusable?.is_ok(), eligible);
    }
    Ok(())
}

#[rstest]
#[tokio::test]
async fn nested_reuse_preserves_sidecar_age(
    #[values(false, true)] long_retention: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_base_checkpoint(&store, &engine, &["A"]).await?;
    let (mut root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&root);
    let original_time = crate::utils::current_time_ms()? - 23 * 60 * 60 * 1_000;
    for row in &mut root {
        if row["sidecar"].is_object() {
            row["sidecar"]["modificationTime"] = json!(original_time);
        }
        if long_retention && row["metaData"].is_object() {
            let config = &mut row["metaData"]["configuration"];
            config["delta.checkpointRetentionDuration"] = json!("interval 7 days");
            config["delta.logRetentionDuration"] = json!("interval 30 days");
        }
    }
    replace_base_root_with_json(&store, &root).await;
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let guarded = guarded_engine(store.clone(), &inherited)?;
    latest_with_crc(&store, 1)
        .await?
        .checkpoint_incremental(&guarded, incremental_options())?;
    let (root, _) = checkpoint_rows(&store, 1).await;
    assert_eq!(sidecars(&root), inherited);
    assert!(
        root.iter()
            .filter(|row| row["sidecar"].is_object())
            .all(|row| row["sidecar"]["modificationTime"] == original_time)
    );
    write_commit_to_store(&store, vec![txn(2)], 2).await?;
    let writer = latest_with_crc(&store, 1)
        .await?
        .create_checkpoint_writer(&engine)?;
    // Longer cleanup retention must not extend the 24-hour window.
    let result = writer.read_reusable_base(
        &guarded,
        &super::CheckpointMetrics::disabled(),
        &output_schema(&writer)?,
        || Ok(original_time + 24 * 60 * 60 * 1_000),
    )?;
    assert!(matches!(result, Err(CheckpointIneligibility::SidecarAge)));
    Ok(())
}

#[rstest]
#[case::unknown_source(99, "Unlisted tail commit source")]
#[case::out_of_order(1, "not in newest-first order")]
#[tokio::test]
async fn invalid_tail_provenance_is_an_error(
    #[case] second_version: u64,
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let table_root = Url::parse("memory:///")?;
    let expected: Vec<_> = [1, 2]
        .into_iter()
        .map(|v| ParsedLogPath::create_parsed_published_commit(&table_root, v))
        .collect();
    let mut tail = SidecarReuseTailValidator::new(
        &engine,
        super::super::CHECKPOINT_ACTIONS_SCHEMA_V2.clone(),
        expected.iter(),
        0,
    )?;
    // version 1 followed by version 2 violates the JSON reader's ordering contract.
    let versions = if second_version == 1 {
        vec![1, 2]
    } else {
        vec![2, second_version]
    };
    for version in &versions {
        write_commit_to_store(&store, vec![], *version).await?;
    }
    let files: Vec<_> = versions
        .into_iter()
        .map(|v| ParsedLogPath::create_parsed_published_commit(&table_root, v).location)
        .collect();
    let mut error = None;
    for batch in engine
        .json_handler()
        .read_json_files(&files, tail.read_schema().clone(), None)?
    {
        if let Err(err) = tail.process_batch(ActionsBatch::new(batch?, true)) {
            error = Some(err);
            break;
        }
    }
    assert!(error.unwrap().to_string().contains(expected_error));
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Admission {
    MissingCrc,
    StaleCrc,
    IndeterminateCrc,
    UnrelatedCrcCount,
    ExplicitVersion,
}

#[rstest]
#[case::missing_crc(Admission::MissingCrc, true)]
#[case::stale_crc(Admission::StaleCrc, true)]
#[case::indeterminate_crc(Admission::IndeterminateCrc, true)]
#[case::unrelated_crc_count(Admission::UnrelatedCrcCount, true)]
#[case::explicit_at_latest_version(Admission::ExplicitVersion, false)]
#[tokio::test]
async fn reuse_admission_requires_latest_snapshot_but_not_crc_statistics(
    #[case] admission: Admission,
    #[case] expect_reuse: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            create_add_action("A"),
        ],
        0,
    )
    .await?;
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    base.checkpoint(&engine, Some(&full_spec()))?;
    if matches!(admission, Admission::StaleCrc | Admission::IndeterminateCrc) {
        write_crc_to_store(&store, &base, 1).await?;
    }
    let mut tail = vec![create_add_action("B")];
    if matches!(admission, Admission::IndeterminateCrc) {
        tail.push(create_add_action("D"));
    }
    write_commit_to_store(&store, tail, 1).await?;
    let target_version = if matches!(admission, Admission::IndeterminateCrc) {
        // Remove.size is optional; CRC replay cannot count its bytes, but reuse can prove locality.
        write_commit_to_store(
            &store,
            vec![Action::Remove(Remove {
                path: "D".into(),
                default_row_commit_version: Some(1),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            })],
            2,
        )
        .await?;
        2
    } else {
        1
    };
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let target = match admission {
        Admission::ExplicitVersion => {
            latest_with_crc(&store, 2).await?;
            let target = Snapshot::builder_for("memory:///")
                .at_version(1)
                .build(&engine)?;
            assert!(!target.is_built_as_latest());
            assert!(target.crc_at_version().unwrap().file_stats().is_some());
            target
        }
        Admission::IndeterminateCrc => {
            let target = Snapshot::builder_for("memory:///")
                .with_incremental_crc_replay(crate::snapshot::IncrementalReplay::Unlimited)
                .build(&engine)?;
            assert!(target.crc_at_version().unwrap().file_stats().is_none());
            target
        }
        Admission::UnrelatedCrcCount => latest_with_crc(&store, 0).await?,
        Admission::MissingCrc | Admission::StaleCrc => {
            let target = Snapshot::builder_for("memory:///").build(&engine)?;
            assert!(target.crc_at_version().is_none());
            assert_eq!(
                target.base_crc().is_some(),
                matches!(admission, Admission::StaleCrc)
            );
            target
        }
    };
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let guarded;
    let output_engine: &dyn Engine = if expect_reuse {
        guarded = guarded_engine(store.clone(), &inherited)?;
        &guarded
    } else {
        &engine
    };
    let result = target.checkpoint_incremental(output_engine, incremental_options())?;
    assert_eq!(
        result.report.fallback,
        matches!(admission, Admission::ExplicitVersion)
            .then_some(CheckpointIneligibility::HistoricalSnapshot)
    );
    let event = single_checkpoint_success(&reporter);
    assert_eq!(event.fallback, result.report.fallback);
    let CheckpointWriteOutcome::Written { stats } = event.outcome else {
        panic!("expected a written checkpoint");
    };
    assert_eq!(
        stats.num_reused_sidecars,
        if expect_reuse {
            inherited.len() as u64
        } else {
            0
        }
    );
    let (root, leaves) = checkpoint_rows(&store, target_version).await;
    assert_eq!(
        inherited.intersection(&sidecars(&root)).count(),
        if expect_reuse { inherited.len() } else { 0 }
    );
    let mut active: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    active.sort_unstable();
    assert_eq!(active, ["A", "B"]);
    assert_hint_counts(&store, target_version).await;
    Ok(())
}

#[rstest]
#[tokio::test]
async fn inherited_remove_and_live_add_with_different_dvs_keep_both_identities(
    #[values(false, true)] reuse: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let dv = |id| {
        serde_json::from_value(json!({
            "storageType": "i", "pathOrInlineDv": id, "sizeInBytes": 1, "cardinality": 1,
        }))
        .unwrap()
    };
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            Action::Protocol(crate::actions::Protocol::try_new_modern(
                ["v2Checkpoint", "deletionVectors"],
                [
                    "v2Checkpoint",
                    "deletionVectors",
                    "domainMetadata",
                    "rowTracking",
                ],
            )?),
            Action::Add(Add {
                path: "same-path".into(),
                deletion_vector: Some(dv("new-dv")),
                ..Default::default()
            }),
            Action::Remove(crate::actions::Remove {
                path: "same-path".into(),
                deletion_vector: Some(dv("old-dv")),
                deletion_timestamp: Some(i64::MAX),
                ..Default::default()
            }),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    write_commit_to_store(&store, vec![txn(1)], 1).await?;
    let target = latest_with_crc(&store, 1).await?;
    if reuse {
        target.checkpoint_incremental(
            &guarded_engine(store.clone(), &inherited)?,
            incremental_options(),
        )?;
    } else {
        target.checkpoint(&engine, Some(&full_spec()))?;
    }
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert_eq!(inherited.is_subset(&sidecars(&root)), reuse);
    let adds: Vec<_> = leaves.iter().filter_map(|row| row.get("add")).collect();
    let removes: Vec<_> = leaves.iter().filter_map(|row| row.get("remove")).collect();
    assert_eq!(adds.len(), 1);
    assert_eq!(removes.len(), 1);
    assert_eq!(adds[0]["path"], "same-path");
    assert_eq!(removes[0]["path"], "same-path");
    assert_eq!(adds[0]["deletionVector"]["pathOrInlineDv"], "new-dv");
    assert_eq!(removes[0]["deletionVector"]["pathOrInlineDv"], "old-dv");
    assert_eq!(removes[0]["deletionTimestamp"], i64::MAX);
    assert_hint_counts(&store, 1).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stats_schema_change_falls_back_and_updates_both_snapshot_views() -> crate::Result<()> {
    let (store, _) = new_in_memory_store();
    let engine = SyncEngine::new_with_store(store.clone());
    let add_with_stats = |path: &str, value: i32| {
        Action::Add(Add {
            path: path.into(),
            data_change: true,
            stats: Some(
                json!({
                    "numRecords": 1,
                    "minValues": { "value": value },
                    "maxValues": { "value": value },
                    "nullCount": { "value": 0 },
                })
                .to_string(),
            ),
            ..Default::default()
        })
    };
    write_commit_to_store(
        &store,
        vec![
            create_metadata_action(),
            create_v2_checkpoint_protocol_action(),
            add_with_stats("A", 7),
        ],
        0,
    )
    .await?;
    Snapshot::builder_for("memory:///")
        .build(&engine)?
        .checkpoint(&engine, Some(&full_spec()))?;
    let (base_root, _) = checkpoint_rows(&store, 0).await;
    let inherited = sidecars(&base_root);
    let base = Snapshot::builder_for("memory:///").build(&engine)?;
    let metadata = base
        .table_configuration()
        .metadata()
        .clone()
        .with_configuration_entry("delta.checkpoint.writeStatsAsStruct", "true");
    write_commit_to_store(
        &store,
        vec![Action::Metadata(metadata), add_with_stats("B", 11)],
        1,
    )
    .await?;
    let target = Snapshot::builder_for("memory:///").build(&engine)?;
    let expected = output_schema(&target.clone().create_checkpoint_writer(&engine)?)?
        .project(&["add", "remove"])?;
    let state = Arc::new(Mutex::new(TailReadAndSidecarWrites::default()));
    let tracked = DelegatingEngine::new(Arc::new(SyncEngine::new_with_store(store.clone())))
        .with_parquet_handler(Arc::new(TrackSidecarWrites {
            inner: engine.parquet_handler(),
            state: state.clone(),
        }));
    let result = target.checkpoint_incremental(&tracked, incremental_options())?;
    assert_eq!(
        result.report.fallback,
        Some(CheckpointIneligibility::SchemaMismatch)
    );
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 0);
    let (root, leaves) = checkpoint_rows(&store, 1).await;
    assert!(inherited.is_disjoint(&sidecars(&root)));
    let mut paths: Vec<_> = leaves
        .iter()
        .filter_map(|row| row["add"]["path"].as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, ["A", "B"]);
    for (path, value) in [("A", 7), ("B", 11)] {
        let add = &leaves
            .iter()
            .find(|row| row["add"]["path"] == path)
            .unwrap()["add"];
        assert_eq!(add["stats_parsed"]["numRecords"], 1);
        assert_eq!(add["stats_parsed"]["minValues"]["value"], value);
        assert_eq!(add["stats_parsed"]["maxValues"]["value"], value);
        assert_eq!(add["stats_parsed"]["nullCount"]["value"], 0);
    }
    let observed = state.lock().unwrap().clone();
    let references = sidecars(&root);
    assert_eq!(observed.written_sidecars.len(), 2);
    for location in observed.written_sidecars {
        let location = Url::parse(&location).unwrap();
        assert!(references.contains(location.path().rsplit('/').next().unwrap()));
    }
    let fresh = Snapshot::builder_for("memory:///").build(&engine)?;
    for view in [&result.snapshot, &fresh] {
        assert_eq!(view.log_segment().checkpoint_version, Some(1));
        assert!(view.log_segment().listed.ascending_commit_files.is_empty());
        let info = view.reader().get_checkpoint_info(&engine)?.unwrap();
        assert_eq!(info.leaf_schema(), &expected);
        assert_eq!(info.num_add_files(), Some(2));
    }
    assert_hint_counts(&store, 1).await;
    Ok(())
}
