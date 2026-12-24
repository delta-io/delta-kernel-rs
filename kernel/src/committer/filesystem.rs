//! File system committer for non-catalog-managed tables.

use tracing::{info, instrument};
use url::Url;

use super::Committer;
use super::commit_types::{CommitMetadata, CommitResponse};
#[cfg(feature = "declarative-plans")]
use super::declarative::write_commit_json_declarative_with_channel;
use super::publish_types::PublishMetadata;
#[cfg(feature = "declarative-plans")]
use crate::coroutine::kernel::{
    Channel, StaticWorkflow, drive_with_plan_executor, static_workflow,
};
#[cfg(feature = "declarative-plans")]
use crate::plans::RelationRef;
use crate::{
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, Version,
    WinningCommits,
};

/// Writes commit files for path-based tables. The imperative path uses the Engine's JSON handler.
/// The declarative path sends a write plan to a plan executor or a connector-owned workflow driver.
///
/// SAFETY: it is _incorrect_ to use this committer for catalog-managed tables.
#[derive(Debug, Default)]
pub struct FileSystemCommitter;

impl FileSystemCommitter {
    /// Creates a filesystem committer for a path-based table.
    pub fn new() -> Self {
        Self {}
    }

    fn commit_response(
        result: KernelResult<FileMeta>,
        version: crate::Version,
    ) -> KernelResult<CommitResponse> {
        match result {
            Ok(file_meta) => {
                info!(
                    committed_version = version,
                    "Committed delta file via filesystem committer"
                );
                Ok(CommitResponse::Committed { file_meta })
            }
            Err(KernelError::FileAlreadyExists(_)) => {
                info!(
                    conflicting_version = version,
                    "Filesystem commit conflict: target version already exists"
                );
                Ok(CommitResponse::Conflict { version })
            }
            Err(e) => Err(e),
        }
    }

    /// Returns a lazy workflow that writes a declarative path-based commit.
    ///
    /// Supply action handles in commit order. The connector must execute the plan in the scope
    /// that owns those relations. If the write reports [`KernelError::FileAlreadyExists`], the
    /// workflow completes with [`CommitResponse::Conflict`].
    ///
    /// See [`crate::coroutine`] for how to drive the workflow.
    #[cfg(feature = "declarative-plans")]
    pub fn commit_declarative_workflow(
        actions: Vec<RelationRef>,
        commit_metadata: CommitMetadata,
    ) -> StaticWorkflow<CommitResponse> {
        static_workflow!(|channel| {
            Self::commit_declarative_with_channel(channel, actions, commit_metadata)
        })
    }

    #[cfg(feature = "declarative-plans")]
    #[instrument(
        name = "fs_committer.commit_declarative",
        skip_all,
        fields(version = commit_metadata.version()),
        err
    )]
    async fn commit_declarative_with_channel(
        channel: &Channel,
        actions: Vec<RelationRef>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version();
        let path = commit_metadata.published_commit_path()?;
        let result = write_commit_json_declarative_with_channel(channel, actions, path).await;
        Self::commit_response(result, version)
    }
}

impl Committer for FileSystemCommitter {
    #[instrument(
        name = "fs_committer.commit",
        skip_all,
        fields(version = commit_metadata.version()),
        err
    )]
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version();
        let published_commit_path = commit_metadata.published_commit_path()?;

        let result = engine
            .json_handler()
            .write_json_file(&published_commit_path, Box::new(actions), false)
            .map(|written_size| {
                FileMeta::new(
                    published_commit_path,
                    commit_metadata.in_commit_timestamp(),
                    written_size,
                )
            });
        Self::commit_response(result, version)
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let executor = engine.require_plan_executor()?;
        let workflow = Self::commit_declarative_workflow(Vec::from_iter(actions), commit_metadata);
        drive_with_plan_executor(executor.as_ref(), workflow)
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> crate::Result<WinningCommits> {
        let published_commits = super::list_published_commits(
            engine.storage_handler().as_ref(),
            table_root,
            conflict_version,
            None, // end_version: unbounded.
        )?;
        let end_version = published_commits
            .last()
            .ok_or(KernelError::EmptyLog)?
            .version();
        Ok(WinningCommits::try_new(
            table_root,
            conflict_version,
            end_version,
            published_commits,
        )?)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    /// The FileSystemCommitter should never be invoked to publish catalog commits. If it is,
    /// something has gone wrong upstream.
    fn publish(&self, _engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        if !publish_metadata.commits_to_publish().is_empty() {
            return Err(KernelError::generic(
                "The FilesystemCommitter does not support publishing catalog commits.",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use rstest::rstest;
    use test_utils::assert_result_error_with_message;
    use url::Url;

    use super::*;
    use crate::actions::{LOG_METADATA_SCHEMA, Metadata, Protocol};
    use crate::committer::{CommitProtocolMetadata, CommitType};
    #[cfg(feature = "declarative-plans")]
    use crate::engine::DelegatingEngine;
    #[cfg(feature = "declarative-plans")]
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::object_store::ObjectStoreExt as _;
    use crate::object_store::memory::InMemory;
    use crate::object_store::path::Path;
    use crate::path::LogRoot;
    use crate::schema::schema_ref;
    use crate::transaction::UpdateTableOperation;
    use crate::{EngineData, Error, KernelError, create_row};

    #[derive(Clone, Copy)]
    enum CommitStyle {
        Imperative,
        #[cfg(feature = "declarative-plans")]
        Declarative,
    }

    #[rstest]
    #[case::through_last_published(&[0, 1, 2], 1, None)]
    #[case::version_zero(&[0], 0, None)]
    #[case::gap(&[0, 2], 0, Some("Expected commit version 1, but the next available commit is 2."))]
    #[case::missing_start(&[0, 2], 1, Some("Start version 1 is not available"))]
    #[case::checkpoint_only(&[], 0, Some("No table version found"))]
    #[case::past_last_published(&[0], 1, Some("No table version found"))]
    #[tokio::test]
    async fn discovers_only_contiguous_published_winning_commits(
        #[case] versions: &[Version],
        #[case] start_version: Version,
        #[case] expected_error: Option<&str>,
    ) {
        // GIVEN: individual commits mixed with files that cannot establish winning history.
        let storage = Arc::new(InMemory::new());
        for version in versions {
            let path = Path::from(format!("_delta_log/{version:020}.json"));
            storage.put(&path, "not JSON".into()).await.unwrap();
        }
        for filename in [
            "00000000000000000002.checkpoint.parquet",
            "00000000000000000002.crc",
            "00000000000000000000.00000000000000000002.compacted.json",
            "_staged_commits/00000000000000000003.00000000-0000-4000-8000-000000000003.json",
        ] {
            let path = Path::from(format!("_delta_log/{filename}"));
            storage.put(&path, "not JSON".into()).await.unwrap();
        }
        let engine = SyncEngine::new_with_store(storage);
        let table_root = Url::parse("memory:///").unwrap();
        let committer: &dyn Committer = &FileSystemCommitter::new();

        // WHEN: discovery starts at the rejected version without reading commit JSON.
        let result = committer.get_winning_commits(&engine, &table_root, start_version);

        // THEN: only a complete range of individual published files is returned.
        if let Some(message) = expected_error {
            assert_result_error_with_message(result, message);
        } else {
            let winners = result.unwrap();
            assert_eq!(winners.start_version(), start_version);
            assert_eq!(winners.end_version(), *versions.last().unwrap());
            assert_eq!(winners.table_root(), &table_root);
            assert_eq!(
                winners
                    .commits()
                    .iter()
                    .map(|commit| commit.version())
                    .collect::<Vec<_>>(),
                versions
                    .iter()
                    .copied()
                    .filter(|version| *version >= start_version)
                    .collect::<Vec<_>>()
            );
            for commit in winners.commits() {
                let expected_path = table_root
                    .join(&format!("_delta_log/{:020}.json", commit.version()))
                    .unwrap();
                assert_eq!(commit.file_meta().location, expected_path);
            }
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[test]
    fn declarative_commit_without_executor_writes_no_files() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_root = Url::from_directory_path(table_dir.path()).unwrap();
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new())).without_plan_executor();
        let error = FileSystemCommitter::new()
            .commit_declarative(
                &engine,
                Box::new(std::iter::empty()),
                CommitMetadata::new_unchecked(table_root, 0).unwrap(),
            )
            .unwrap_err();

        assert!(matches!(
            error.without_backtrace(),
            KernelError::Unsupported(_)
        ));
        assert_eq!(std::fs::read_dir(table_dir.path()).unwrap().count(), 0);
    }

    #[cfg(feature = "declarative-plans")]
    #[test]
    fn declarative_commit_propagates_non_conflict_write_errors() {
        use crate::plans::{Operation, PlanExecutor, PlanResult};

        struct FailingPlanExecutor;

        impl PlanExecutor for FailingPlanExecutor {
            fn execute_op(&self, _op: Operation) -> KernelResult<PlanResult> {
                Err(KernelError::generic("simulated disk full"))
            }
        }

        // GIVEN: a declarative committer backed by a plan executor that fails with a non-conflict
        // error.
        let table_root = Url::parse("memory:///").unwrap();
        let engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
            .with_plan_executor(Arc::new(FailingPlanExecutor));
        let actions = RelationRef::new("commit-actions", LOG_METADATA_SCHEMA.clone());
        let commit_metadata = CommitMetadata::new_unchecked(table_root, 1).unwrap();

        // WHEN: committing declaratively.
        let result = FileSystemCommitter::new().commit_declarative(
            &engine,
            Box::new(std::iter::once(actions)),
            commit_metadata,
        );

        // THEN: the non-conflict error propagates instead of being treated as a commit conflict.
        assert_result_error_with_message(result, "simulated disk full");
    }

    fn commit_with_style(
        committer: &FileSystemCommitter,
        engine: &SyncEngine,
        storage: Arc<InMemory>,
        style: CommitStyle,
        action: Box<dyn EngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        #[cfg(not(feature = "declarative-plans"))]
        let _ = storage;
        match style {
            CommitStyle::Imperative => {
                let actions = Box::new(std::iter::once(Ok(
                    FilteredEngineData::with_all_rows_selected(action),
                )));
                committer.commit(engine, actions, commit_metadata)
            }
            #[cfg(feature = "declarative-plans")]
            CommitStyle::Declarative => {
                let batch = ArrowEngineData::try_from_engine_data(action)?.into();
                let executor = SyncPlanExecutor::new(Some(storage));
                let actions =
                    executor.create_ref("commit-actions", LOG_METADATA_SCHEMA.clone(), batch)?;
                let engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
                    .with_storage_handler(engine.storage_handler())
                    .with_plan_executor(Arc::new(executor));
                committer.commit_declarative(
                    &engine,
                    Box::new(std::iter::once(actions)),
                    commit_metadata,
                )
            }
        }
    }

    #[tokio::test]
    async fn disallow_filesystem_committer_for_catalog_managed_tables() {
        let storage = Arc::new(InMemory::new());
        let table_root = Url::parse("memory:///").unwrap();
        let engine = SyncEngine::new_with_store(storage.clone());

        let actions = [
            r#"{"commitInfo":{"timestamp":12345678900,"inCommitTimestamp":12345678900}}"#,
            r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["catalogManaged"],"writerFeatures":["catalogManaged","inCommitTimestamp"]}}"#,
            r#"{"metaData":{"id":"test-id","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"delta.enableInCommitTimestamps":"true"},"createdTime":1234567890}}"#,
        ].join("\n");

        let commit_path = Path::from("_delta_log/00000000000000000000.json");
        storage.put(&commit_path, actions.into()).await.unwrap();

        let snapshot = crate::snapshot::SnapshotBuilder::new_for(table_root)
            .with_max_catalog_version(0)
            .build(&engine)
            .unwrap();
        // Try to commit a transaction with FileSystemCommitter
        let committer = FileSystemCommitter::new();
        let err = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .build(&engine)
            .unwrap()
            .commit(&engine, &committer)
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Kernel(KernelError::Generic(e)) if e.contains("This table is catalog-managed and requires a catalog committer.")
        ));
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test]
    async fn test_filesystem_committer_returns_valid_commit_response(#[case] style: CommitStyle) {
        let storage = Arc::new(InMemory::new());
        let table_root = Url::parse("memory:///").unwrap();
        let engine = SyncEngine::new_with_store(storage.clone());

        let committer = FileSystemCommitter::new();
        let log_root = LogRoot::new(table_root).unwrap();
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let schema = schema_ref! {};
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, HashMap::new()).unwrap();
        let action = create_row(&engine, LOG_METADATA_SCHEMA.clone(), metadata.clone()).unwrap();
        let commit_metadata = CommitMetadata::new(
            log_root,
            1,
            CommitType::PathBasedWrite,
            12345,
            Some(0),
            CommitProtocolMetadata::try_new(Some(protocol), Some(metadata), None, None).unwrap(),
            vec![],
        );
        let result = commit_with_style(
            &committer,
            &engine,
            storage.clone(),
            style,
            action,
            commit_metadata,
        )
        .unwrap();
        let stored = storage
            .get(&Path::from("_delta_log/00000000000000000001.json"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let stored_action: serde_json::Value = serde_json::from_slice(&stored).unwrap();
        assert!(stored_action.get("metaData").is_some());

        match result {
            CommitResponse::Committed { file_meta } => {
                match style {
                    CommitStyle::Imperative => assert_eq!(file_meta.last_modified, 12345),
                    #[cfg(feature = "declarative-plans")]
                    CommitStyle::Declarative => {
                        let stored_meta = storage
                            .head(&Path::from("_delta_log/00000000000000000001.json"))
                            .await
                            .unwrap();
                        assert_eq!(
                            file_meta.last_modified,
                            stored_meta.last_modified.timestamp_millis()
                        );
                    }
                }
                assert!(file_meta.size > 0);
                assert_eq!(file_meta.size, stored.len() as u64);
                assert!(
                    file_meta
                        .location
                        .as_str()
                        .ends_with("00000000000000000001.json")
                );
            }
            CommitResponse::Conflict { .. } => panic!("Expected Committed, got Conflict"),
        }
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test]
    async fn test_filesystem_committer_returns_conflict_for_existing_version(
        #[case] style: CommitStyle,
    ) {
        let storage = Arc::new(InMemory::new());
        let table_root = Url::parse("memory:///").unwrap();
        let engine = SyncEngine::new_with_store(storage.clone());

        let committer = FileSystemCommitter::new();
        let protocol = Protocol::try_new_modern(Vec::<&str>::new(), Vec::<&str>::new()).unwrap();
        let schema = schema_ref! {};
        let metadata1 =
            Metadata::try_new(None, None, schema.clone(), vec![], 0, HashMap::new()).unwrap();
        let metadata2 = Metadata::try_new(None, None, schema, vec![], 0, HashMap::new()).unwrap();
        let first_action =
            create_row(&engine, LOG_METADATA_SCHEMA.clone(), metadata1.clone()).unwrap();
        let second_action =
            create_row(&engine, LOG_METADATA_SCHEMA.clone(), metadata2.clone()).unwrap();
        let first_metadata = CommitMetadata::new(
            LogRoot::new(table_root.clone()).unwrap(),
            1,
            CommitType::PathBasedWrite,
            12345,
            Some(0),
            CommitProtocolMetadata::try_new(Some(protocol.clone()), Some(metadata1), None, None)
                .unwrap(),
            vec![],
        );
        let second_metadata = CommitMetadata::new(
            LogRoot::new(table_root).unwrap(),
            1,
            CommitType::PathBasedWrite,
            12346,
            Some(0),
            CommitProtocolMetadata::try_new(Some(protocol), Some(metadata2), None, None).unwrap(),
            vec![],
        );

        let first = commit_with_style(
            &committer,
            &engine,
            storage.clone(),
            style,
            first_action,
            first_metadata,
        )
        .unwrap();
        assert!(matches!(first, CommitResponse::Committed { .. }));

        let second = commit_with_style(
            &committer,
            &engine,
            storage,
            style,
            second_action,
            second_metadata,
        )
        .unwrap();
        assert!(matches!(second, CommitResponse::Conflict { version: 1 }));
    }
}
