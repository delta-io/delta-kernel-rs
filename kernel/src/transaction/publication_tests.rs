use std::sync::{Arc, Mutex};

use ::test_utils::{
    LoggingTest, TestAction, actions_to_string, actions_to_string_catalog_managed, add_commit,
    add_staged_commit, compacted_log_path_for_versions, test_all_txn_modes,
};
use bytes::Bytes;
use itertools::Itertools;
use rstest::rstest;
use rstest_reuse::apply;
use url::Url;

use super::test_utils::TransactionTestHelper;
use super::{CommitResult, Transaction, UpdateTable, UpdateTableOperation, create_table};
use crate::actions::Protocol;
use crate::committer::{
    CatalogCommit, CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::engine::DelegatingEngine;
#[cfg(feature = "declarative-plans")]
use crate::engine::plans::storage::PlanBasedStorageHandler;
use crate::engine::sync::SyncEngine;
use crate::engine_data::FilteredEngineData;
use crate::log_path::LogPath;
use crate::log_replay::HasSelectionVector;
use crate::object_store::memory::InMemory;
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
use crate::schema::schema_ref;
use crate::snapshot::{PublicationWatermark, SnapshotHint};
use crate::table_features::TableFeature;
use crate::{
    DeltaErrorCondition, Engine, Error, FileMeta, FileSlice, KernelError, KernelResult,
    KernelResultIterator, Result, Snapshot, SnapshotRef, StorageHandler, Version,
};

#[derive(Clone, Copy, Debug)]
enum Source {
    Full,
    Incremental,
    Cached,
    Hint(Option<Version>),
}

fn commit_actions(version: Version, downgrade: bool) -> KernelResult<String> {
    let mut actions = serde_json::json!({"commitInfo": {
        "timestamp": 1_587_968_586_155_u64 + version,
        "inCommitTimestamp": 1_587_968_586_155_u64 + version,
        "txnId": format!("test-txn-{version}"), "operation": "WRITE"
    }})
    .to_string();
    if downgrade {
        actions.push('\n');
        actions.push_str(
            &serde_json::json!({"protocol": Protocol::try_new_modern(
            std::iter::empty::<TableFeature>(), [TableFeature::InCommitTimestamp],
        )?})
            .to_string(),
        );
    }
    if version == 1 {
        actions.push('\n');
        actions.push_str(&actions_to_string(vec![TestAction::Add(
            "first.parquet".into(),
        )]));
    }
    Ok(actions)
}

async fn stage_commit(
    store: &InMemory,
    version: Version,
    actions: String,
) -> KernelResult<LogPath, Box<dyn std::error::Error>> {
    let size = actions.len() as u64;
    let path = add_staged_commit("memory:///", store, version, actions).await?;
    let location = Url::parse("memory:///")?.join(path.as_ref())?;
    Ok(LogPath::try_new(FileMeta::new(location, 0, size))?)
}

async fn read_snapshot(
    engine: &dyn Engine,
    store: &InMemory,
    source: Source,
    checkpointed: bool,
    downgrade: bool,
    publish_prefix: bool,
) -> KernelResult<SnapshotRef, Box<dyn std::error::Error>> {
    add_commit(
        "memory:///",
        store,
        0,
        actions_to_string_catalog_managed(vec![TestAction::Metadata]),
    )
    .await?;
    let base = Snapshot::builder_for("memory:///")
        .with_max_catalog_version(0)
        .build(engine)?;
    let base = if checkpointed {
        base.checkpoint(engine, None)?.1
    } else {
        base
    };
    let mut tail = Vec::new();
    for version in 1..=2 {
        let actions = commit_actions(version, downgrade && version == 2)?;
        if version == 1 && publish_prefix {
            add_commit("memory:///", store, version, actions.clone()).await?;
        }
        tail.push(stage_commit(store, version, actions).await?);
    }
    let snapshot = match source {
        Source::Incremental => Snapshot::builder_from(base)
            .with_log_tail(tail)
            .with_max_catalog_version(2)
            .build(engine)?,
        _ => Snapshot::builder_for("memory:///")
            .with_log_tail(tail)
            .with_max_catalog_version(2)
            .build(engine)?,
    };
    Ok(match source {
        Source::Full | Source::Incremental => Ok(snapshot),
        Source::Cached => Snapshot::builder_from(snapshot).at_version(2).build(engine),
        Source::Hint(watermark) => {
            let exported = snapshot.to_snapshot_hint()?;
            let paths = exported
                .log_segment_files()
                .iter_all_paths()
                .unique_by(|path| &path.location.location)
                .map(|path| LogPath::try_new(path.location.clone()))
                .collect::<KernelResult<_>>()?;
            let hint = SnapshotHint::try_new(
                "memory:///",
                2,
                watermark.map_or(
                    PublicationWatermark::NoPublishedCommits,
                    PublicationWatermark::PublishedThrough,
                ),
                paths,
                exported.protocol().clone(),
                exported.metadata().clone(),
                exported.last_checkpoint_hint().cloned(),
                None,
                exported.freshness(),
                exported.checkpoint_type(),
            )?;
            Snapshot::builder_for("memory:///")
                .at_version(2)
                .with_snapshot_hint(hint)
                .build(engine)
        }
    }?)
}

#[derive(Debug, PartialEq)]
enum Event {
    Head(Version),
    Copy(Version),
    List,
    ReadBytes,
    Commit,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    None,
    HeadIo,
    HeadOther,
    FallbackHeadIo,
    RebindHeadIo,
    CopyIo,
    CopyOther,
    CopySucceededButIo,
    PrefixCopyIo,
    CopyMissing,
    ConcurrentPublish,
    ConcurrentPublishAndDelete,
}

struct PublicationStorage {
    inner: Arc<dyn StorageHandler>,
    cleanup_storage: Arc<dyn StorageHandler>,
    events: Arc<Mutex<Vec<Event>>>,
    fault: Mutex<Fault>,
}

fn version(path: &Url) -> Version {
    path.path_segments().unwrap().next_back().unwrap()[..20]
        .parse()
        .unwrap()
}

impl StorageHandler for PublicationStorage {
    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        let version = version(path);
        self.events.lock().unwrap().push(Event::Head(version));
        let fault = *self.fault.lock().unwrap();
        let fail = match fault {
            Fault::HeadIo => true,
            Fault::HeadOther => return Err(KernelError::generic("terminal HEAD failure")),
            Fault::FallbackHeadIo => self.events.lock().unwrap().contains(&Event::Copy(version)),
            Fault::RebindHeadIo => version == 1,
            _ => false,
        };
        if fail {
            return Err(KernelError::IOError(std::io::Error::other("head failed")));
        }
        self.inner.head(path)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        let v = version(dest);
        self.events.lock().unwrap().push(Event::Copy(v));
        let fault = *self.fault.lock().unwrap();
        if v == 1 && fault == Fault::PrefixCopyIo {
            return Err(KernelError::IOError(std::io::Error::other(
                "prefix copy failed",
            )));
        }
        if v > 1 {
            self.inner.head(&Url::parse(&format!(
                "memory:///_delta_log/{:020}.json",
                v - 1,
            ))?)?;
        }
        if v == 2 {
            match fault {
                Fault::CopyIo => {
                    return Err(KernelError::IOError(std::io::Error::other("copy failed")));
                }
                Fault::CopyOther => return Err(KernelError::generic("terminal copy failure")),
                Fault::CopySucceededButIo => {
                    self.inner.copy_atomic(src, dest)?;
                    return Err(
                        KernelError::IOError(std::io::Error::other("copy response lost"))
                            .with_backtrace(),
                    );
                }
                Fault::CopyMissing | Fault::FallbackHeadIo => {
                    return Err(KernelError::FileNotFound(src.to_string()));
                }
                Fault::ConcurrentPublish => {
                    self.inner.copy_atomic(src, dest)?;
                    return Err(KernelError::FileAlreadyExists(dest.to_string()));
                }
                Fault::ConcurrentPublishAndDelete => {
                    self.inner.copy_atomic(src, dest)?;
                    self.cleanup_storage.delete(src)?;
                    return Err(KernelError::FileNotFound(src.to_string()));
                }
                Fault::None
                | Fault::HeadIo
                | Fault::HeadOther
                | Fault::RebindHeadIo
                | Fault::PrefixCopyIo => (),
            }
        }
        self.inner.copy_atomic(src, dest)
    }

    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.events.lock().unwrap().push(Event::List);
        self.inner.list_from(path, end)
    }
    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.events.lock().unwrap().push(Event::ReadBytes);
        self.inner.read_files(files)
    }
    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }
    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

struct ObservedCommitter {
    events: Arc<Mutex<Vec<Event>>>,
    catalog_managed: bool,
}

impl ObservedCommitter {
    fn new(storage: &PublicationStorage, catalog_managed: bool) -> Self {
        Self {
            events: storage.events.clone(),
            catalog_managed,
        }
    }

    fn observe(&self, metadata: &CommitMetadata) -> Option<CommitResponse> {
        self.events.lock().unwrap().push(Event::Commit);
        if self.catalog_managed {
            return Some(CommitResponse::Conflict {
                version: metadata.version(),
            });
        }
        assert_eq!(
            metadata.max_published_version(),
            Some(metadata.version() - 1)
        );
        None
    }
}

impl Committer for ObservedCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if let Some(response) = self.observe(&metadata) {
            return Ok(response);
        }
        FileSystemCommitter::new().commit(engine, actions, metadata)
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if let Some(response) = self.observe(&metadata) {
            return Ok(response);
        }
        FileSystemCommitter::new().commit_declarative(engine, actions, metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        self.catalog_managed
    }
    fn publish(&self, _: &dyn Engine, _: PublishMetadata) -> KernelResult<()> {
        panic!("path-based recovery does not require a catalog committer")
    }
}

fn observed_engine(
    engine: Arc<dyn Engine>,
    fault: Fault,
    helper: &impl TransactionTestHelper,
) -> (DelegatingEngine, Arc<PublicationStorage>) {
    let cleanup_storage = engine.storage_handler();
    let inner = if helper.uses_relations() {
        #[cfg(feature = "declarative-plans")]
        {
            Arc::new(PlanBasedStorageHandler::new(
                engine.require_plan_executor().unwrap(),
            )) as Arc<dyn StorageHandler>
        }
        #[cfg(not(feature = "declarative-plans"))]
        unreachable!("declarative plans are disabled");
    } else {
        cleanup_storage.clone()
    };
    let storage = Arc::new(PublicationStorage {
        inner,
        cleanup_storage,
        events: Arc::new(Mutex::new(Vec::new())),
        fault: Mutex::new(fault),
    });
    (
        DelegatingEngine::new(engine).with_storage_handler(storage.clone()),
        storage,
    )
}

fn transaction<H: TransactionTestHelper>(
    helper: &H,
    snapshot: SnapshotRef,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable, H>> {
    helper.build_txn(
        snapshot.update_table(UpdateTableOperation::Write, "test-engine", true),
        engine,
    )
}

#[apply(test_all_txn_modes)]
#[case::full(Source::Full)]
#[case::incremental(Source::Incremental)]
#[case::cached(Source::Cached)]
#[case::hint_no_watermark(Source::Hint(None))]
#[case::hint_stale_watermark(Source::Hint(Some(0)))]
#[case::hint_claims_published(Source::Hint(Some(2)))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filesystem_commit_publishes_downgrade(
    helper: impl TransactionTestHelper,
    #[case] source: Source,
    #[values(false, true)] checkpointed: bool,
    #[values(false, true)] already_published: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a ratified downgrade with a published prefix, staged paths and no cached timestamp.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        source,
        checkpointed,
        true, /* downgrade */
        true, /* publish_prefix */
    )
    .await?;
    let catalog_commits = snapshot
        .log_segment()
        .listed
        .staged_commits()
        .map(|p| CatalogCommit::try_new(&snapshot.log_segment().log_root, p))
        .collect::<KernelResult<Vec<_>>>()?;
    let downgrade = catalog_commits.last().unwrap();
    if already_published {
        engine
            .storage_handler()
            .copy_atomic(downgrade.location(), downgrade.published_location())?;
        for commit in &catalog_commits {
            engine.storage_handler().delete(commit.location())?;
        }
    }
    assert!(snapshot.crc_at_version().is_none());
    let original_watermark = snapshot.log_segment().listed.max_published_version;
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine.clone(), Fault::None, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot.clone(), &write_engine)?;

    // WHEN: a filesystem writer commits version 3 from the selected snapshot.
    let result = helper
        .commit(txn, &write_engine, &committer, &state)?
        .unwrap_post_commit_snapshot();

    // THEN: only an unpublished downgrade is copied and version 3 is readable from the filesystem.
    assert_eq!(result.version(), 3);
    assert!(!result.table_configuration().is_catalog_managed());
    let events = storage.events.lock().unwrap();
    let copies = events
        .iter()
        .filter_map(|event| match event {
            Event::Copy(v) => Some(*v),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(copies, if already_published { vec![] } else { vec![2] });
    assert_eq!(events.first(), Some(&Event::Head(2)));
    assert_eq!(events.last(), Some(&Event::Commit));
    assert_eq!(
        events
            .iter()
            .filter(|event| **event == Event::Head(2))
            .count(),
        if already_published { 1 } else { 2 }
    );
    assert!(!events.contains(&Event::List));
    assert!(!events.contains(&Event::ReadBytes));
    assert_eq!(
        snapshot.log_segment().listed.max_published_version,
        original_watermark
    );
    assert_eq!(result.log_segment().listed.max_published_version, Some(3));
    assert_eq!(
        Snapshot::builder_for("memory:///")
            .build(engine.as_ref())?
            .version(),
        3
    );

    // WHEN: the remaining staged files are cleaned up after publication.
    if !already_published {
        for commit in catalog_commits {
            engine.storage_handler().delete(commit.location())?;
        }
    }

    // THEN: the returned snapshot can still replay the published log.
    let batches = result
        .scan_builder()
        .build()?
        .scan_metadata(engine.as_ref())?
        .collect::<Result<Vec<_>>>()?;
    assert!(
        batches
            .iter()
            .any(|batch| batch.scan_files.has_selected_rows())
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::head_io(Fault::HeadIo, false)]
#[case::head_other(Fault::HeadOther, false)]
#[case::fallback_head_io(Fault::FallbackHeadIo, false)]
#[case::rebind_head_io(Fault::RebindHeadIo, false)]
#[case::copy_io(Fault::CopyIo, false)]
#[case::copy_other(Fault::CopyOther, false)]
#[case::copy_succeeded_but_io(Fault::CopySucceededButIo, false)]
#[case::missing_source(Fault::CopyMissing, false)]
#[case::concurrent_publication(Fault::ConcurrentPublish, true)]
#[case::concurrent_publication_source_removed(Fault::ConcurrentPublishAndDelete, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publication_failure_or_race(
    helper: impl TransactionTestHelper,
    #[case] fault: Fault,
    #[case] succeeds: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a retained staged downgrade and a publication failure or competing publisher.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        true,  /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let segment = snapshot.log_segment();
    let downgrade = segment.listed.staged_commits().last().unwrap();
    let staged_source = downgrade.location.location.to_string();
    if fault == Fault::RebindHeadIo {
        // Both destinations exist, so recovery reaches the older file only when replacing paths.
        let commit = CatalogCommit::try_new(&segment.log_root, downgrade)?;
        engine
            .storage_handler()
            .copy_atomic(commit.location(), commit.published_location())?;
    }
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine.clone(), fault, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot.clone(), &write_engine)?;

    // WHEN: the successor attempts to publish the downgrade before committing.
    let result = helper.commit(txn, &write_engine, &committer, &state);

    // THEN: only successful concurrent publication permits the successor commit.
    assert_eq!(
        storage.events.lock().unwrap().contains(&Event::Commit),
        succeeds
    );
    if fault == Fault::RebindHeadIo {
        assert_eq!(
            storage.events.lock().unwrap().as_slice(),
            &[Event::Head(2), Event::Head(1)]
        );
    }
    if succeeds {
        result?.unwrap_committed();
    } else {
        let successor = Url::parse("memory:///_delta_log/00000000000000000003.json")?;
        assert!(matches!(
            engine.storage_handler().head(&successor),
            Err(KernelError::FileNotFound(_))
        ));
        let terminal_failure: Option<(&str, &[Event])> = match fault {
            Fault::HeadOther => Some(("terminal HEAD failure", &[Event::Head(2)])),
            Fault::CopyOther => Some((
                "terminal copy failure",
                &[Event::Head(2), Event::Head(1), Event::Copy(2)],
            )),
            _ => None,
        };
        if let Some((message, expected_events)) = terminal_failure {
            assert!(matches!(result, Err(Error::Kernel(error))
                    if matches!(error.without_backtrace(), KernelError::Generic(actual)
                        if actual == message)));
            assert_eq!(storage.events.lock().unwrap().as_slice(), expected_events);
            return Ok(());
        }
        let retry = if fault == Fault::CopyMissing {
            assert!(matches!(result, Err(Error::Kernel(error))
                    if matches!(error.without_backtrace(), KernelError::FileNotFound(path)
                        if path == &staged_source)));
            transaction(&helper, snapshot, &write_engine)?
        } else {
            let CommitResult::Retryable(retryable) = result? else {
                panic!("expected retryable publication error")
            };
            assert!(matches!(
                retryable.error.without_backtrace(),
                KernelError::IOError(_)
            ));
            retryable.transaction
        };

        // WHEN: the injected failure is removed and the transaction is retried.
        *storage.fault.lock().unwrap() = Fault::None;
        storage.events.lock().unwrap().clear();

        // THEN: recovery avoids copying again if the previous copy succeeded.
        helper
            .commit(retry, &write_engine, &committer, &state)?
            .unwrap_committed();
        assert_eq!(
            storage.events.lock().unwrap().contains(&Event::Copy(2)),
            !matches!(fault, Fault::CopySucceededButIo | Fault::RebindHeadIo)
        );
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::full(Source::Full)]
#[case::incremental(Source::Incremental)]
#[case::cached(Source::Cached)]
#[case::hint(Source::Hint(None))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_write_does_not_publish(
    helper: impl TransactionTestHelper,
    #[case] source: Source,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a catalog-managed snapshot and a storage handler that rejects publication HEADs.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        source,
        false, /* checkpointed */
        false, /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::HeadIo, &helper);
    let committer = ObservedCommitter::new(&storage, true);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: the next write uses the catalog committer.
    let result = helper.commit(txn, &write_engine, &committer, &state)?;

    // THEN: the write reaches the committer without synchronous publication.
    assert!(matches!(result, CommitResult::Conflicted(_)));
    assert_eq!(*storage.events.lock().unwrap(), vec![Event::Commit]);
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_catalog_committer_before_publishing_downgrade(
    helper: impl TransactionTestHelper,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: an unpublished downgrade and a transaction with a catalog committer.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        true,  /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::HeadIo, &helper);
    let committer = ObservedCommitter::new(&storage, true);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: the writer tries to commit with the catalog committer.
    let result = helper.commit(txn, &write_engine, &committer, &state);

    // THEN: validation rejects the committer before checking or publishing the downgrade.
    assert!(result.unwrap_err().to_string().contains("path-based"));
    assert!(storage.events.lock().unwrap().is_empty());
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::incremental(false)]
#[case::hint(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_successor_covers_historical_staged_paths(
    helper: impl TransactionTestHelper,
    #[case] use_hint: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a snapshot containing a published filesystem successor and historical staged paths.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        true,  /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let staged = snapshot
        .log_segment()
        .listed
        .staged_commits()
        .map(|p| CatalogCommit::try_new(&snapshot.log_segment().log_root, p))
        .collect::<KernelResult<Vec<_>>>()?;
    let downgrade = staged.last().unwrap();
    engine
        .storage_handler()
        .copy_atomic(downgrade.location(), downgrade.published_location())?;
    add_commit("memory:///", store.as_ref(), 3, commit_actions(3, false)?).await?;
    let snapshot = Snapshot::builder_from(snapshot).build(engine.as_ref())?;
    assert_eq!(snapshot.version(), 3);
    assert_eq!(snapshot.log_segment().listed.staged_commits().count(), 2);
    let snapshot = if use_hint {
        Snapshot::builder_for("memory:///")
            .at_version(3)
            .with_snapshot_hint(snapshot.to_snapshot_hint()?)
            .build(engine.as_ref())?
    } else {
        snapshot
    };
    for commit in staged {
        engine.storage_handler().delete(commit.location())?;
    }
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::HeadIo, &helper);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: another filesystem write starts after staged source cleanup.
    helper
        .commit(txn, &write_engine, &FileSystemCommitter, &state)?
        .unwrap_committed();

    // THEN: the published successor proves the prefix was published without publication I/O.
    assert!(storage.events.lock().unwrap().is_empty());
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_only_history_does_not_publish(
    helper: impl TransactionTestHelper,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a path-based snapshot reconstructed from a checkpoint after commit cleanup.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = create_table::create_table(
        "memory:///",
        schema_ref! { nullable "id": INTEGER },
        "test-engine",
        true,
    )
    .build(engine.as_ref())?
    .commit(engine.as_ref(), &FileSystemCommitter)?
    .unwrap_post_commit_snapshot();
    snapshot.checkpoint(engine.as_ref(), None)?;
    engine.storage_handler().delete(&Url::parse(
        "memory:///_delta_log/00000000000000000000.json",
    )?)?;
    let snapshot = Snapshot::builder_for("memory:///").build(engine.as_ref())?;
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::HeadIo, &helper);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: a filesystem writer commits the next version.
    helper
        .commit(txn, &write_engine, &FileSystemCommitter, &state)?
        .unwrap_committed();

    // THEN: checkpoint-only history requires no publication I/O.
    assert!(storage.events.lock().unwrap().is_empty());
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_downgrade_with_crc_survives_staged_source_cleanup(
    helper: impl TransactionTestHelper,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a cached downgrade with a CRC and only the canonical files remaining on disk.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let snapshot = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        true,  /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let snapshot = snapshot.write_checksum(engine.as_ref())?.1;
    let staged = snapshot
        .log_segment()
        .listed
        .staged_commits()
        .map(|p| CatalogCommit::try_new(&snapshot.log_segment().log_root, p))
        .collect::<KernelResult<Vec<_>>>()?;
    let downgrade = staged.last().unwrap();
    engine
        .storage_handler()
        .copy_atomic(downgrade.location(), downgrade.published_location())?;
    for commit in staged {
        engine.storage_handler().delete(commit.location())?;
    }
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::CopyIo, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: a filesystem write uses the cached snapshot.
    helper
        .commit(txn, &write_engine, &committer, &state)?
        .unwrap_committed();

    // THEN: observing the published downgrade avoids copying deleted sources.
    assert!(
        !storage
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Event::Copy(_)))
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::cached(false)]
#[case::hint(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_prefix_cleanup_requires_checkpoint_to_reconstruct_snapshot(
    helper: impl TransactionTestHelper,
    #[case] use_hint: bool,
    #[values(false, true)] checkpoint_available: bool,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: an unpublished downgrade and a published prefix missing files after cleanup.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let base = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        false, /* downgrade */
        true,  /* publish_prefix */
    )
    .await?;
    let segment = base.log_segment();
    let retained = segment
        .listed
        .staged_commits()
        .map(|p| CatalogCommit::try_new(&segment.log_root, p))
        .collect::<KernelResult<Vec<_>>>()?;
    let last = retained.last().unwrap();
    engine
        .storage_handler()
        .copy_atomic(last.location(), last.published_location())?;
    let published = Snapshot::builder_for("memory:///")
        .with_max_catalog_version(2)
        .build(engine.as_ref())?;
    let tail = vec![stage_commit(store.as_ref(), 3, commit_actions(3, true)?).await?];
    let snapshot = Snapshot::builder_from(base)
        .skip_new_checkpoints()
        .with_log_tail(tail)
        .with_max_catalog_version(3)
        .build(engine.as_ref())?;
    let snapshot = snapshot.write_checksum(engine.as_ref())?.1;
    let snapshot = if use_hint {
        Snapshot::builder_for("memory:///")
            .at_version(3)
            .with_snapshot_hint(snapshot.to_snapshot_hint()?)
            .build(engine.as_ref())?
    } else {
        snapshot
    };
    if checkpoint_available {
        published.checkpoint(engine.as_ref(), None)?;
    }
    for commit in &retained {
        engine.storage_handler().delete(commit.location())?;
    }
    engine
        .storage_handler()
        .delete(retained[0].published_location())?;
    assert_eq!(snapshot.log_segment().listed.staged_commits().count(), 3);
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine.clone(), Fault::None, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: a filesystem writer attempts version 4 from the cached snapshot or its hint.
    let result = helper.commit(txn, &write_engine, &committer, &state);

    // THEN: only the downgrade is copied. A new checkpoint can cover the gap before committing.
    let events = storage.events.lock().unwrap();
    assert!(events.starts_with(&[
        Event::Head(3),
        Event::Head(2),
        Event::Copy(3),
        Event::Head(3),
        Event::Head(1),
    ]));
    assert!(events.contains(&Event::List));
    if checkpoint_available {
        let result = result?.unwrap_post_commit_snapshot();
        assert_eq!(result.version(), 4);
        assert_eq!(result.log_segment().checkpoint_version, Some(2));
        assert_eq!(events.last(), Some(&Event::Commit));
    } else {
        let error = result.unwrap_err();
        let Error::Delta(error) = error else {
            panic!("expected a version gap in the rebuilt log, got {error:?}");
        };
        assert_eq!(
            error.condition(),
            DeltaErrorCondition::DeltaVersionsNotContiguous
        );
        assert_eq!(error.parameters()[0].value(), "0,2,3");
        assert!(!events.contains(&Event::Commit));
        assert!(matches!(
            engine.storage_handler().head(&Url::parse(
                "memory:///_delta_log/00000000000000000004.json"
            )?),
            Err(KernelError::FileNotFound(_))
        ));
    }
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacted_hint_with_gapped_staged_suffix_cannot_publish(
    helper: impl TransactionTestHelper,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a downgrade hint with staged versions 1 and 4 and compacted replay of versions 2-3.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let base = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        false, /* downgrade */
        false, /* publish_prefix */
    )
    .await?;
    let tail = vec![
        stage_commit(store.as_ref(), 3, commit_actions(3, false)?).await?,
        stage_commit(store.as_ref(), 4, commit_actions(4, true)?).await?,
    ];
    let snapshot = Snapshot::builder_from(base)
        .with_log_tail(tail)
        .with_max_catalog_version(4)
        .build(engine.as_ref())?;
    let exported = snapshot.to_snapshot_hint()?;
    let mut paths = exported
        .log_segment_files()
        .ascending_commit_files()
        .iter()
        .filter(|file| !matches!(file.version, 2 | 3))
        .map(|file| LogPath::try_new(file.location.clone()))
        .collect::<KernelResult<Vec<_>>>()?;
    let compaction = snapshot
        .table_root()
        .join(compacted_log_path_for_versions(2, 3, "json").as_ref())?;
    // These versions contain only commitInfo, which compactions omit.
    engine
        .storage_handler()
        .put(&compaction, Bytes::new(), false /* overwrite */)?;
    paths.push(LogPath::try_new(FileMeta::new(compaction, 0, 0))?);
    let hint = SnapshotHint::try_new(
        snapshot.table_root(),
        4,
        PublicationWatermark::InferFromLogPaths,
        paths,
        exported.protocol().clone(),
        exported.metadata().clone(),
        None,
        None,
        exported.freshness(),
        None,
    )?;
    let snapshot = Snapshot::builder_for(snapshot.table_root())
        .at_version(4)
        .with_snapshot_hint(hint)
        .build(engine.as_ref())?;
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine, Fault::None, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: a filesystem writer attempts to recover publication from the compacted snapshot.
    let error = helper
        .commit(txn, &write_engine, &committer, &state)
        .unwrap_err();

    // THEN: the reader's replay cover is insufficient for publication and nothing is copied.
    let Error::Delta(error) = error else {
        panic!("expected a version gap in the staged suffix, got {error:?}");
    };
    assert_eq!(
        error.condition(),
        DeltaErrorCondition::DeltaVersionsNotContiguous
    );
    assert_eq!(error.parameters()[0].value(), "1,4");
    assert_eq!(
        storage.events.lock().unwrap().as_slice(),
        &[Event::Head(4), Event::Head(1)]
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::success(Fault::None)]
#[case::prefix_failure(Fault::PrefixCopyIo)]
#[case::middle_failure(Fault::CopyIo)]
#[case::middle_response_lost(Fault::CopySucceededButIo)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiple_pending_commits_publish_in_order_and_retry_partial_progress(
    helper: impl TransactionTestHelper,
    #[case] fault: Fault,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // Keep the snapshot and transaction spans on the same subscriber as the warning.
    let logging = LoggingTest::new();

    // GIVEN: a ratified downgrade and two unpublished predecessors.
    let store = Arc::new(InMemory::new());
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    let base = read_snapshot(
        engine.as_ref(),
        store.as_ref(),
        Source::Full,
        false, /* checkpointed */
        false, /* downgrade */
        false, /* publish_prefix */
    )
    .await?;
    let tail = vec![stage_commit(store.as_ref(), 3, commit_actions(3, true)?).await?];
    let snapshot = Snapshot::builder_from(base)
        .with_log_tail(tail)
        .with_max_catalog_version(3)
        .build(engine.as_ref())?;
    let pending = snapshot.log_segment().get_unpublished_catalog_commits()?;
    assert_eq!(pending.len(), 3);
    let state = helper.new_state(Some(store));
    let (write_engine, storage) = observed_engine(engine.clone(), fault, &helper);
    let committer = ObservedCommitter::new(&storage, false);
    let txn = transaction(&helper, snapshot, &write_engine)?;

    // WHEN: a filesystem writer attempts recovery, possibly failing during publication.
    let result = helper.commit(txn, &write_engine, &committer, &state)?;
    let logs = logging.logs();

    // THEN: the attempt warns once with the observed unpublished range.
    let warnings: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("More than one ratified commit appears unpublished"))
        .collect();
    let [warning] = warnings.as_slice() else {
        panic!("expected one publication warning, got {warnings:?}");
    };
    for field in ["num_pending_commits=3", "first_version=1", "last_version=3"] {
        assert!(warning.contains(field), "{warning}");
    }

    // THEN: publication proceeds in order and stops submitting copies after any failure.
    let expected_copies: &[Version] = match fault {
        Fault::None => &[1, 2, 3],
        Fault::PrefixCopyIo => &[1],
        _ => &[1, 2],
    };
    let copies = |events: &[Event]| {
        events
            .iter()
            .filter_map(|event| match event {
                Event::Copy(version) => Some(*version),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(copies(&storage.events.lock().unwrap()), expected_copies);
    if fault == Fault::None {
        result.unwrap_committed();
    } else {
        let CommitResult::Retryable(retryable) = result else {
            panic!("expected publication retry")
        };
        assert!(!storage.events.lock().unwrap().contains(&Event::Commit));
        assert_eq!(
            engine
                .storage_handler()
                .head(pending[0].published_location())
                .is_ok(),
            fault != Fault::PrefixCopyIo
        );
        assert_eq!(
            engine
                .storage_handler()
                .head(pending[1].published_location())
                .is_ok(),
            fault == Fault::CopySucceededButIo
        );
        assert!(matches!(
            engine
                .storage_handler()
                .head(pending[2].published_location()),
            Err(KernelError::FileNotFound(_))
        ));
        assert!(matches!(
            engine.storage_handler().head(&Url::parse(
                "memory:///_delta_log/00000000000000000004.json"
            )?),
            Err(KernelError::FileNotFound(_))
        ));
        // WHEN: the same transaction retries after the publication failure clears.
        *storage.fault.lock().unwrap() = Fault::None;
        storage.events.lock().unwrap().clear();

        // THEN: the retry copies only the remaining suffix and commits the successor.
        helper
            .commit(retryable.transaction, &write_engine, &committer, &state)?
            .unwrap_committed();
        let expected_retry_copies: &[Version] = match fault {
            Fault::PrefixCopyIo => &[1, 2, 3],
            Fault::CopyIo => &[2, 3],
            _ => &[3],
        };
        assert_eq!(
            copies(&storage.events.lock().unwrap()),
            expected_retry_copies
        );
    }

    // THEN: the published files match their ratified sources and the successor is readable.
    for commit in pending {
        let bytes = engine
            .storage_handler()
            .read_files(vec![
                (commit.location().clone(), None),
                (commit.published_location().clone(), None),
            ])?
            .collect::<KernelResult<Vec<_>>>()?;
        assert_eq!(bytes[0], bytes[1]);
    }
    assert_eq!(
        Snapshot::builder_for("memory:///")
            .build(engine.as_ref())?
            .version(),
        4
    );
    Ok(())
}
