use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

#[cfg(feature = "declarative-plans")]
use delta_kernel::committer::write_commit_json_declarative;
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, CommitType, Committer, PublishMetadata, list_published_commits,
    merge_published_and_ratified_commits,
};
#[cfg(feature = "declarative-plans")]
use delta_kernel::plans::RelationRef;
use delta_kernel::table_properties::ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY;
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError as DeltaError, KernelResult,
    KernelResultIterator, Result, WinningCommit, WinningCommits,
};
use tracing::{debug, info};
use unity_catalog_delta_client_api::{
    Commit, DeltaTableRequirement, DeltaTableUpdate, Error as ClientError, LoadTableClient,
    TableIdentifier, UpdateTableClient, UpdateTableRequest,
};

use crate::constants::{
    CATALOG_MANAGED_FEATURE, CLUSTERING_DOMAIN_NAME, IN_COMMIT_TIMESTAMP_FEATURE, UC_TABLE_ID_KEY,
    VACUUM_PROTOCOL_CHECK_FEATURE,
};
use crate::errors;

/// Convenience macro: returns an error if a condition is not met.
macro_rules! require {
    ($cond:expr, $err:expr) => {
        if !($cond) {
            return Err($err);
        }
    };
}

/// A [UCCommitter] is a Unity Catalog [`Committer`] implementation for committing to a specific
/// delta table in UC.
///
/// Version 0 (table creation) writes the published commit directly to the delta log.
///
/// For version >= 1, the committer writes a staged commit and calls the UC `update_table` API
/// to ratify it.
///
/// Custom clients must implement both [`UpdateTableClient`] and [`LoadTableClient`]. Clients
/// without history-read support can return [`ClientError::UnsupportedOperation`] from `load_table`;
/// committing still works, but winning-history discovery is unavailable.
///
/// NOTE: this [`Committer`] requires a multi-threaded tokio runtime. That is, whatever
/// implementation consumes the Committer to commit to the table, must call `commit` from within a
/// multi-threaded tokio runtime context. Since the default engine uses tokio, this is compatible,
/// but must ensure that the multi-threaded runtime is used. This applies to `commit`,
/// `commit_declarative`, and `get_winning_commits`.
#[derive(Debug, Clone)]
pub struct UCCommitter<C: UpdateTableClient + LoadTableClient> {
    table_client: Arc<C>,
    table_id: String,
    table: TableIdentifier,
}

impl<C: UpdateTableClient + LoadTableClient> UCCommitter<C> {
    /// Build a committer that issues commits for the UC-managed table `table` via
    /// `table_client`.
    pub fn new(table_client: Arc<C>, table_id: impl Into<String>, table: TableIdentifier) -> Self {
        UCCommitter {
            table_client,
            table_id: table_id.into(),
            table,
        }
    }

    /// Fetches this table's ratified catalog tail and latest version from UC.
    ///
    /// Both come from one validated [`LoadTableClient::load_table`] response, which must include
    /// a nonnegative `latest_table_version` even when its commit list is empty.
    async fn get_catalog_commits(
        &self,
        table_root: &url::Url,
    ) -> delta_kernel::Result<(Vec<delta_kernel::LogPath>, delta_kernel::Version)> {
        let loaded_table = self
            .table_client
            .load_table(&self.table.catalog, &self.table.schema, &self.table.table)
            .await
            .map_err(errors::CatalogError::from)?;
        require!(
            loaded_table.metadata.table_uuid == self.table_id,
            errors::CatalogError::TableIdMismatch {
                expected_table_id: self.table_id.clone(),
                actual_table_id: loaded_table.metadata.table_uuid.clone(),
            }
            .into()
        );
        let latest_table_version = loaded_table
            .latest_table_version
            .ok_or(errors::CatalogError::MissingLatestVersion)?;
        let max_catalog_version = u64::try_from(latest_table_version).map_err(|error| {
            delta_kernel::DeltaError::invalid_version(latest_table_version, Some(Box::new(error)))
        })?;
        let ratified_commit_tail =
            crate::log_tail_from_commits(&loaded_table.commits, table_root.clone())?;
        Ok((ratified_commit_tail, max_catalog_version))
    }

    /// Returns true if the commit metadata has the `catalogManaged` feature in both reader and
    /// writer features.
    fn has_catalog_managed_feature(commit_metadata: &CommitMetadata) -> bool {
        commit_metadata.has_writer_feature(CATALOG_MANAGED_FEATURE)
            && commit_metadata.has_reader_feature(CATALOG_MANAGED_FEATURE)
    }

    /// Validates that protocol features and metadata properties are correct for a UC
    /// catalog-managed table.
    fn validate_catalog_managed_state(&self, commit_metadata: &CommitMetadata) -> Result<()> {
        require!(
            commit_metadata.commit_type() != CommitType::UpgradeToCatalogManaged,
            errors::upgrade_downgrade_unsupported("upgrade").into()
        );
        require!(
            commit_metadata.commit_type() != CommitType::DowngradeToPathBased,
            errors::upgrade_downgrade_unsupported("downgrade").into()
        );
        require!(
            Self::has_catalog_managed_feature(commit_metadata),
            errors::missing_feature(CATALOG_MANAGED_FEATURE).into()
        );
        // UC mandates vacuumProtocolCheck for its catalog-managed tables.
        require!(
            commit_metadata.has_writer_feature(VACUUM_PROTOCOL_CHECK_FEATURE)
                && commit_metadata.has_reader_feature(VACUUM_PROTOCOL_CHECK_FEATURE),
            errors::missing_feature(VACUUM_PROTOCOL_CHECK_FEATURE).into()
        );
        require!(
            commit_metadata.has_writer_feature(IN_COMMIT_TIMESTAMP_FEATURE),
            errors::missing_feature(IN_COMMIT_TIMESTAMP_FEATURE).into()
        );

        let config = commit_metadata
            .metadata_configuration()
            .ok_or_else(errors::missing_metadata_configuration)?;
        let table_id = config
            .get_raw(UC_TABLE_ID_KEY)
            .ok_or_else(|| errors::missing_property(UC_TABLE_ID_KEY))?;
        require!(
            table_id == self.table_id,
            errors::table_id_mismatch(&self.table_id, table_id).into()
        );
        require!(
            config.get_effective(&ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY)?,
            errors::ict_not_enabled().into()
        );
        Ok(())
    }

    /// Validates that this commit does not include ALTER TABLE changes (protocol, metadata,
    /// or clustering column changes).
    fn validate_no_alter_table_changes(commit_metadata: &CommitMetadata) -> KernelResult<()> {
        require!(
            !commit_metadata.has_protocol_change(),
            errors::alter_table_unsupported("protocol")
        );
        require!(
            !commit_metadata.has_metadata_change(),
            errors::alter_table_unsupported("metadata")
        );
        require!(
            !commit_metadata.has_domain_metadata_change(CLUSTERING_DOMAIN_NAME),
            errors::alter_table_unsupported("clustering columns")
        );
        Ok(())
    }

    /// Commit version 0 (table creation). Validates that all required UC properties are present,
    /// then writes the version 0 commit file directly to the published commit path.
    fn commit_version_0(
        &self,
        commit_metadata: &CommitMetadata,
        write: impl FnOnce(&url::Url) -> KernelResult<FileMeta>,
    ) -> Result<CommitResponse> {
        debug_assert!(
            commit_metadata.version() == 0,
            "commit_version_0 called with version {}",
            commit_metadata.version()
        );
        self.validate_catalog_managed_state(commit_metadata)?;
        let published_commit_path = commit_metadata.published_commit_path()?;
        match write(&published_commit_path) {
            Ok(written_file) => {
                info!("wrote version 0 commit file for UC table creation");
                let file_meta = FileMeta::new(
                    published_commit_path,
                    commit_metadata.in_commit_timestamp(),
                    written_file.size,
                );
                Ok(CommitResponse::Committed { file_meta })
            }
            Err(DeltaError::FileAlreadyExists(_)) => {
                info!("version 0 commit conflict: commit file already exists");
                Ok(CommitResponse::Conflict { version: 0 })
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Commit version >= 1. Validates catalog-managed status hasn't changed, writes a staged
    /// commit file, and calls the UC commit API to ratify it.
    fn commit_version_non_zero(
        &self,
        commit_metadata: CommitMetadata,
        write: impl FnOnce(&url::Url) -> KernelResult<FileMeta>,
    ) -> Result<CommitResponse>
    where
        C: 'static,
    {
        debug_assert!(
            commit_metadata.version() != 0,
            "commit_version_non_zero called with version 0"
        );
        self.validate_catalog_managed_state(&commit_metadata)?;
        Self::validate_no_alter_table_changes(&commit_metadata)?;
        let staged_commit_path = commit_metadata.generate_staged_commit_path()?;
        let committed = write(&staged_commit_path)?;
        debug!("wrote staged commit file: {:?}", committed);

        let mut updates = vec![DeltaTableUpdate::AddCommit {
            commit: Commit {
                version: u64_to_wire_i64(commit_metadata.version(), "commit version")?,
                timestamp: commit_metadata.in_commit_timestamp(),
                file_name: staged_commit_file_name(&staged_commit_path)?,
                file_size: u64_to_wire_i64(committed.size, "committed size")?,
                file_modification_timestamp: committed.last_modified,
            },
        }];
        if let Some(max_pub) = commit_metadata.max_published_version() {
            updates.push(DeltaTableUpdate::SetLatestBackfilledVersion {
                latest_published_version: u64_to_wire_i64(max_pub, "max published version")?,
            });
        }
        let update_req = UpdateTableRequest::new(
            vec![DeltaTableRequirement::AssertTableUuid {
                uuid: self.table_id.clone(),
            }],
            updates,
        )
        .map_err(|e| DeltaError::generic(format!("invalid UC update_table request: {e}")))?;
        let result = with_tokio_blocking_context(|handle| {
            handle.block_on(async {
                self.table_client
                    .update_table(&self.table, update_req)
                    .await
            })
        })?;
        match result {
            Ok(_) => Ok(CommitResponse::Committed {
                file_meta: committed,
            }),
            Err(ClientError::CommitVersionConflict { version })
                if u64::try_from(version).ok() == Some(commit_metadata.version()) =>
            {
                Ok(CommitResponse::Conflict {
                    version: commit_metadata.version(),
                })
            }
            Err(e) => Err(DeltaError::Generic(format!("UC update_table error: {e}")).into()),
        }
    }
}

impl<C: UpdateTableClient + LoadTableClient + 'static> Committer for UCCommitter<C> {
    /// Commit the given `actions` to the delta table in UC.
    ///
    /// For version 0 (table creation), the committer writes `000.json` directly to the published
    /// commit path; the caller finalizes the table in UC via the create-table API. For version >=
    /// 1, connectors should publish staged commits to the delta log immediately after writing;
    /// UC expects to be informed of the last known published version during commit.
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> Result<CommitResponse> {
        if commit_metadata.version() == 0 {
            return self.commit_version_0(&commit_metadata, |path| {
                let file_size =
                    engine
                        .json_handler()
                        .write_json_file(path, Box::new(actions), false)?;
                Ok(FileMeta::new(
                    path.clone(),
                    commit_metadata.in_commit_timestamp(),
                    file_size,
                ))
            });
        }
        self.commit_version_non_zero(commit_metadata, |path| {
            engine
                .json_handler()
                .write_json_file(path, Box::new(actions), false)?;
            engine.storage_handler().head(path)
        })
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> Result<CommitResponse> {
        let executor = engine.require_plan_executor()?;
        if commit_metadata.version() == 0 {
            return self.commit_version_0(&commit_metadata, |path| {
                write_commit_json_declarative(executor.as_ref(), actions, path.clone())
            });
        }
        self.commit_version_non_zero(commit_metadata, |path| {
            write_commit_json_declarative(executor.as_ref(), actions, path.clone())
        })
    }

    /// Loads winning history from published files and catalog-ratified staged commits.
    ///
    /// Call this method from within a multi-threaded Tokio runtime.
    ///
    /// Returns [`delta_kernel::KernelError::Unsupported`] if the client's
    /// [`LoadTableClient::load_table`] returns [`ClientError::UnsupportedOperation`].
    ///
    /// Fetches and validates catalog history first, without listing storage when the catalog
    /// covers the requested range. Otherwise, lists published commits once through the catalog's
    /// latest version and merges them with the catalog tail.
    ///
    /// Returns [`delta_kernel::KernelError::InvalidTransactionState`] for a version 0 conflict:
    /// a failed create cannot be rebased onto another table.
    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &url::Url,
        conflict_version: delta_kernel::Version,
    ) -> delta_kernel::Result<WinningCommits> {
        require!(
            conflict_version != 0,
            DeltaError::invalid_transaction_state(
                "A create-table conflict cannot be rebased onto another table"
            )
            .into()
        );
        let (ratified_commit_tail, max_catalog_version) = with_tokio_blocking_context(|handle| {
            handle.block_on(self.get_catalog_commits(table_root))
        })??;
        require!(
            conflict_version <= max_catalog_version,
            DeltaError::MaxCatalogVersion(format!(
                "Requested version {conflict_version} exceeds max catalog version \
                 {max_catalog_version}"
            ))
            .into()
        );
        if let Some(first_catalog_commit) = ratified_commit_tail.first() {
            let catalog_start_version = WinningCommit::new(first_catalog_commit.clone()).version();
            // Validate from the later of the conflict and the first catalog commit, so the tail
            // alone covers the range. A missing published prefix is listed below before
            // the final merge starts at conflict_version. Invalid catalog history must
            // fail before any LIST.
            let catalog_winning_commits = merge_published_and_ratified_commits(
                table_root,
                conflict_version.max(catalog_start_version),
                &[],
                &ratified_commit_tail,
                max_catalog_version,
            )?;
            if catalog_start_version <= conflict_version {
                return Ok(catalog_winning_commits);
            }
        }
        let published_commits = tokio::task::block_in_place(|| {
            list_published_commits(
                engine.storage_handler().as_ref(),
                table_root,
                conflict_version,
                Some(max_catalog_version),
            )
        })?;
        merge_published_and_ratified_commits(
            table_root,
            conflict_version,
            &published_commits,
            &ratified_commit_tail,
            max_catalog_version,
        )
    }

    fn is_catalog_committer(&self) -> bool {
        true
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        if publish_metadata.commits_to_publish().is_empty() {
            return Ok(());
        }

        for catalog_commit in publish_metadata.commits_to_publish() {
            let src = catalog_commit.location();
            let dest = catalog_commit.published_location();
            match engine.storage_handler().copy_atomic(src, dest) {
                Ok(_) => (),
                Err(DeltaError::FileAlreadyExists(_)) => (),
                Err(e) => return Err(e),
            }
        }

        Ok(())
    }
}

fn with_tokio_blocking_context<T>(
    operation: impl FnOnce(&tokio::runtime::Handle) -> T,
) -> KernelResult<T> {
    // TODO(#4476): revisit committer runtime/panic error classification and FFI mapping.
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|_| DeltaError::generic("UCCommitter may only be used within a tokio runtime"))?;
    // The FFI runtime can appear single-threaded even when block_in_place is supported, so
    // runtime_flavor cannot reliably replace catching this runtime precondition failure.
    catch_unwind(AssertUnwindSafe(|| {
        tokio::task::block_in_place(|| operation(&handle))
    }))
    .map_err(|panic| {
        let msg = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        DeltaError::generic(format!(
            "UCCommitter catalog call panicked (requires a multi-threaded tokio runtime): {msg}"
        ))
    })
}

/// Convert a `u64` to the `i64` the UC wire types use, erroring if it does not fit.
fn u64_to_wire_i64(value: u64, field: &str) -> KernelResult<i64> {
    value
        .try_into()
        .map_err(|_| DeltaError::generic(format!("{field} does not fit into i64 for UC commit")))
}

fn staged_commit_file_name(path: &url::Url) -> KernelResult<String> {
    path.path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|segment| !segment.is_empty())
        .map(str::to_string)
        .ok_or_else(|| DeltaError::generic("staged commit path has no file name"))
}

#[cfg(test)]
mod tests {
    use std::backtrace::Backtrace;
    use std::collections::HashMap;
    use std::error::Error as _;
    use std::fs;
    use std::future::Future;
    use std::io::Error as IoError;
    use std::ptr::{eq as ptr_eq, from_ref};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use delta_kernel::arrow::array::{Array, RecordBatch, StringArray};
    use delta_kernel::committer::{CatalogCommit, CommitMetadata};
    use delta_kernel::engine::CountingEngine;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::engine::DelegatingEngine;
    use delta_kernel::engine::arrow_data::ArrowEngineData;
    use delta_kernel::engine::sync::SyncEngine;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::engine::sync::plan::SyncPlanExecutor;
    use delta_kernel::object_store::local::LocalFileSystem;
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::plans::{PlanBuilder, PlanExecutor};
    #[cfg(feature = "declarative-plans")]
    use delta_kernel::schema::schema_ref;
    use delta_kernel::table_properties::{InvalidBoolean, TablePropertyError};
    use delta_kernel::{
        EngineData, Error, EvaluationHandler, FilteredEngineData, JsonHandler, ParquetHandler,
        StorageHandler, Version,
    };
    use delta_kernel_default_engine::DefaultEngine;
    use rstest::rstest;
    use unity_catalog_delta_client_api::error::Result as ApiResult;
    use unity_catalog_delta_client_api::{InMemoryUpdateTableClient, LoadTableResponse, TableData};
    use url::Url;

    use super::*;

    struct PanickingStorageEngine(SyncEngine);

    impl Engine for PanickingStorageEngine {
        fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
            self.0.evaluation_handler()
        }

        fn storage_handler(&self) -> Arc<dyn StorageHandler> {
            panic!("engine storage panicked");
        }

        fn json_handler(&self) -> Arc<dyn JsonHandler> {
            self.0.json_handler()
        }

        fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
            self.0.parquet_handler()
        }
    }

    #[derive(Default)]
    enum MockUpdateTableOutcome {
        #[default]
        Success,
        VersionConflict(i64),
        Unknown,
    }

    #[derive(Default)]
    struct MockCatalogClient {
        requests: Mutex<Vec<UpdateTableRequest>>,
        response: MockUpdateTableOutcome,
        panic_on_construction: bool,
        history: Mutex<MockHistory>,
        history_calls: AtomicUsize,
    }

    #[derive(Default)]
    struct MockHistory {
        response: Option<LoadTableResponse>,
        error: Option<ClientError>,
    }

    impl LoadTableClient for MockCatalogClient {
        fn load_table(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> impl Future<Output = ApiResult<LoadTableResponse>> {
            assert!(
                !self.panic_on_construction,
                "Catalog future construction panicked"
            );
            async {
                self.history_calls.fetch_add(1, Ordering::SeqCst);
                let mut history = self.history.lock().unwrap();
                if let Some(error) = history.error.take() {
                    return Err(error);
                }
                history.response.clone().ok_or_else(|| {
                    ClientError::UnsupportedOperation("Commit history unavailable".into())
                })
            }
        }
    }

    impl UpdateTableClient for MockCatalogClient {
        fn update_table(
            &self,
            _: &TableIdentifier,
            request: UpdateTableRequest,
        ) -> impl Future<Output = ApiResult<()>> {
            assert!(
                !self.panic_on_construction,
                "Catalog future construction panicked"
            );
            async move {
                self.requests.lock().unwrap().push(request);
                match &self.response {
                    MockUpdateTableOutcome::Success => Ok(()),
                    MockUpdateTableOutcome::VersionConflict(version) => {
                        Err(ClientError::CommitVersionConflict { version: *version })
                    }
                    MockUpdateTableOutcome::Unknown => {
                        Err(ClientError::Generic("Unknown acceptance".to_string()))
                    }
                }
            }
        }
    }

    fn catalog_table_response(
        table_uuid: &str,
        latest_version: Option<i64>,
        commits: Vec<Commit>,
    ) -> LoadTableResponse {
        let client = InMemoryUpdateTableClient::new();
        client.insert_table(
            table_uuid,
            TableData {
                max_ratified_version: latest_version.unwrap_or(0),
                catalog_commits: commits,
            },
        );
        let mut response = client
            .load_table_response(table_uuid, "memory:///")
            .unwrap();
        response.latest_table_version = latest_version;
        response
    }

    fn staged_commit(version: Version) -> Commit {
        let path = test_utils::staged_commit_path_for_version(version);
        let file_name = path.filename().unwrap().to_owned();
        Commit::new(version as i64, 0, file_name, 1, 42)
    }

    fn test_committer() -> UCCommitter<MockCatalogClient> {
        test_committer_with_response(MockUpdateTableOutcome::Success)
    }

    fn test_committer_with_response(
        response: MockUpdateTableOutcome,
    ) -> UCCommitter<MockCatalogClient> {
        UCCommitter::new(
            Arc::new(MockCatalogClient {
                response,
                ..Default::default()
            }),
            "test-table-id",
            TableIdentifier::new("test_catalog", "test_schema", "test_table"),
        )
    }

    /// Creates a valid catalog-managed CommitMetadata with all required UC features and properties.
    fn catalog_managed_commit_metadata(table_root: url::Url, version: Version) -> CommitMetadata {
        CommitMetadata::new_unchecked_with(
            table_root,
            version,
            vec!["catalogManaged", "vacuumProtocolCheck"],
            vec!["catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"],
            HashMap::from([
                (
                    "io.unitycatalog.tableId".to_string(),
                    "test-table-id".to_string(),
                ),
                (
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                ),
            ]),
        )
        .unwrap()
    }

    #[derive(Clone, Copy)]
    enum CommitStyle {
        Imperative,
        #[cfg(feature = "declarative-plans")]
        Declarative,
    }

    fn commit_with_style<C: UpdateTableClient + LoadTableClient + 'static>(
        committer: &UCCommitter<C>,
        engine: &dyn Engine,
        style: CommitStyle,
        commit_metadata: CommitMetadata,
    ) -> Result<CommitResponse> {
        commit_with_values(committer, engine, style, commit_metadata, &["value"])
    }

    fn commit_with_values<C: UpdateTableClient + LoadTableClient + 'static>(
        committer: &UCCommitter<C>,
        engine: &dyn Engine,
        style: CommitStyle,
        commit_metadata: CommitMetadata,
        values: &[&str],
    ) -> Result<CommitResponse> {
        match style {
            CommitStyle::Imperative => {
                let actions = values.iter().map(|value| {
                    let action: Box<dyn EngineData> = Box::new(ArrowEngineData::new(
                        RecordBatch::try_from_iter(vec![(
                            "test",
                            Arc::new(StringArray::from(vec![*value])) as Arc<dyn Array>,
                        )])
                        .unwrap(),
                    ));
                    Ok(FilteredEngineData::with_all_rows_selected(action))
                });
                let actions = Box::new(actions);
                committer.commit(engine, actions, commit_metadata)
            }
            #[cfg(feature = "declarative-plans")]
            CommitStyle::Declarative => {
                let executor = SyncPlanExecutor::default();
                let actions = values
                    .iter()
                    .enumerate()
                    .map(|(i, value)| {
                        let source = PlanBuilder::values(
                            schema_ref! { nullable "test": STRING },
                            vec![vec![(*value).into()]],
                        )?
                        .build()?;
                        executor.execute_and_retain(&format!("actions-{i}"), source)
                    })
                    .collect::<delta_kernel::KernelResult<Vec<_>>>()?;
                let commit_engine = DelegatingEngine::new(Arc::new(SyncEngine::new()))
                    .with_storage_handler(engine.storage_handler())
                    .with_plan_executor(Arc::new(executor));
                committer.commit_declarative(
                    &commit_engine,
                    Box::new(actions.into_iter()),
                    commit_metadata,
                )
            }
        }
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    fn declarative_commit_without_an_engine_executor_has_no_side_effects(
        #[values(0, 1)] version: Version,
    ) {
        let table_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(table_dir.path()).unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        let error = committer
            .commit_declarative(
                &engine,
                Box::new(std::iter::empty()),
                catalog_managed_commit_metadata(table_root, version),
            )
            .unwrap_err();

        assert!(matches!(
            &error,
            Error::Kernel(error) if matches!(error.without_backtrace(), DeltaError::Unsupported(_))
        ));
        assert!(committer.table_client.requests.lock().unwrap().is_empty());
        assert_eq!(fs::read_dir(table_dir.path()).unwrap().count(), 0);
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test(flavor = "multi_thread")]
    async fn only_matching_catalog_version_rejections_become_conflicts(
        #[case] style: CommitStyle,
        #[values(Some(1), Some(2), Some(-1), None)] rejected_version: Option<i64>,
    ) {
        // GIVEN: the catalog rejects a proposal at version 1 with a typed or opaque error.
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir_all(tmp_dir.path().join("_delta_log/_staged_commits")).unwrap();
        let committer = test_committer_with_response(match rejected_version {
            Some(version) => MockUpdateTableOutcome::VersionConflict(version),
            None => MockUpdateTableOutcome::Unknown,
        });
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        // WHEN: the committer submits one attempt without fetching catalog history.
        let result = commit_with_style(
            &committer,
            &engine,
            style,
            catalog_managed_commit_metadata(table_root, 1),
        );

        // THEN: only a confirmed rejection at the submitted version permits conflict recovery.
        if rejected_version == Some(1) {
            assert!(matches!(
                result,
                Ok(CommitResponse::Conflict { version: 1 })
            ));
        } else {
            assert!(result.is_err());
        }
        assert_eq!(committer.table_client.requests.lock().unwrap().len(), 1);
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            0
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_conflict_discovers_published_and_staged_winners(
        #[case] style: CommitStyle,
        #[values(0, 1, 2, 3)] published_through: Version,
        #[values(1, 2, 3)] conflict_version: Version,
    ) {
        // GIVEN: a catalog-managed table with accepted staged winners.
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir_all(tmp_dir.path().join("_delta_log/_staged_commits")).unwrap();
        let client = Arc::new(InMemoryUpdateTableClient::new());
        client.create_table("test-table-id").unwrap();
        let table = TableIdentifier::new("test_catalog", "test_schema", "test_table");
        client
            .register_table_name(table.clone(), "test-table-id")
            .unwrap();
        let committer = UCCommitter::new(client.clone(), "test-table-id", table);
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        let mut ratified_paths = Vec::new();
        for version in 1..=3 {
            let result = commit_with_style(
                &committer,
                &engine,
                style,
                catalog_managed_commit_metadata(table_root.clone(), version),
            )
            .unwrap();
            let CommitResponse::Committed { file_meta } = result else {
                panic!("expected a ratified commit");
            };
            ratified_paths.push(file_meta);
        }
        // WHEN: another proposal conflicts before the caller requests history.
        let result = commit_with_style(
            &committer,
            &engine,
            style,
            catalog_managed_commit_metadata(table_root.clone(), conflict_version),
        )
        .unwrap();
        // THEN: the catalog confirms a conflicting proposal at the requested version.
        assert!(matches!(
            result,
            CommitResponse::Conflict { version } if version == conflict_version
        ));

        // WHEN: a prefix is published and those descriptors leave the catalog tail.
        let commits = ratified_paths
            .iter()
            .take(published_through as usize)
            .enumerate()
            .map(|(index, file)| {
                let version = index as Version + 1;
                CatalogCommit::new_unchecked(
                    version,
                    file.location.clone(),
                    published_commit_url(&table_root, version),
                )
            })
            .collect();
        if published_through > 0 {
            committer
                .publish(
                    &engine,
                    PublishMetadata::try_new(published_through, commits).unwrap(),
                )
                .unwrap();
        }
        client.insert_table(
            "test-table-id",
            TableData {
                max_ratified_version: 3,
                catalog_commits: client
                    .load_table_response("test-table-id", "memory:///")
                    .unwrap()
                    .commits
                    .into_iter()
                    .filter(|commit| commit.version > published_through as i64)
                    .collect(),
            },
        );
        // Versions newer than the catalog read are outside the pinned history.
        fs::write(
            tmp_dir.path().join("_delta_log/00000000000000000004.json"),
            "not ratified",
        )
        .unwrap();
        // WHEN: the caller explicitly requests history after the confirmed conflict.
        let discovery_engine = CountingEngine::new_only_storage_io(Arc::new(engine));
        let winners = committer
            .get_winning_commits(&discovery_engine, &table_root, conflict_version)
            .unwrap();
        // THEN: only missing published history requires a LIST, bounded by the catalog version.
        assert_eq!(
            discovery_engine.storage.op_count(),
            u64::from(published_through >= conflict_version),
        );
        assert_eq!(winners.start_version(), conflict_version);
        assert_eq!(winners.end_version(), 3);
        assert_eq!(
            winners
                .commits()
                .iter()
                .map(|winner| winner.version())
                .collect::<Vec<_>>(),
            (conflict_version..=3).collect::<Vec<_>>(),
        );
        for (winner, ratified) in winners.commits().iter().zip(
            ratified_paths
                .into_iter()
                .skip(conflict_version as usize - 1),
        ) {
            let expected_path = if winner.version() <= published_through {
                published_commit_url(&table_root, winner.version())
            } else {
                ratified.location
            };
            assert_eq!(
                winner.file_meta(),
                &discovery_engine
                    .storage_handler()
                    .head(&expected_path)
                    .unwrap(),
            );
        }
    }

    #[rstest]
    #[case::gapped_tail(vec![1, 3], 3, 1, "not contiguous")]
    #[case::gapped_tail_after_conflict(vec![3, 5], 5, 1, "not contiguous")]
    #[case::duplicate_tail(vec![1, 1], 1, 1, "not contiguous")]
    #[case::short_tail(vec![1, 2], 3, 1, "does not match max catalog version")]
    #[case::reversed_bounds(vec![1], 1, 2, "exceeds max catalog version")]
    #[case::empty_tail_reversed_bounds(vec![], 1, 2, "exceeds max catalog version")]
    #[tokio::test(flavor = "multi_thread")]
    async fn invalid_catalog_tail_does_not_list_storage(
        #[case] versions: Vec<Version>,
        #[case] latest_version: i64,
        #[case] conflict_version: Version,
        #[case] expected_message: &str,
    ) {
        // GIVEN: a catalog response whose tail or version bound is invalid.
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(latest_version),
            versions.into_iter().map(staged_commit).collect(),
        ));
        let table_root = Url::parse("memory:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));

        // WHEN: the caller requests winning history.
        let result = committer.get_winning_commits(&engine, &table_root, conflict_version);

        // THEN: validation fails without trying to repair the catalog response through storage.
        test_utils::assert_result_error_with_message(result, expected_message);
    }

    #[rstest]
    #[case::empty(vec![], vec![], "No table version found")]
    #[case::missing_start(vec![], vec![3], "Start version 1 is not available")]
    #[case::missing_middle(
        vec![1], vec![3], "Expected commit version 2, but the next available commit is 3."
    )]
    #[case::missing_end(vec![1], vec![], "Table version 2 is missing")]
    #[tokio::test(flavor = "multi_thread")]
    async fn missing_published_history_is_not_relisted(
        #[case] published_versions: Vec<Version>,
        #[case] catalog_versions: Vec<Version>,
        #[case] expected_message: &str,
    ) {
        // GIVEN: a valid catalog tail with a missing published prefix.
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();
        for version in published_versions {
            fs::write(
                tmp_dir
                    .path()
                    .join(format!("_delta_log/{version:020}.json")),
                "{}",
            )
            .unwrap();
        }
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(3),
            catalog_versions.into_iter().map(staged_commit).collect(),
        ));
        let engine = CountingEngine::new_only_storage_io(Arc::new(
            DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build(),
        ));

        // WHEN: the caller requests winning history.
        let result = committer.get_winning_commits(&engine, &table_root, 1);

        // THEN: one LIST is sufficient to report missing history without a recovery LIST.
        test_utils::assert_result_error_with_message(result, expected_message);
        assert_eq!(engine.storage.op_count(), 1);
    }

    #[rstest]
    #[case::wrong_table("different-table-id", Some(1), "different table")]
    #[case::negative_bound("test-table-id", Some(-1), "provided version (-1) is not a valid version")]
    #[case::missing_bound("test-table-id", None, "omitted latest-table-version")]
    #[tokio::test(flavor = "multi_thread")]
    async fn winning_history_rejects_invalid_catalog_state(
        #[case] actual_table_uuid: &str,
        #[case] latest_version: Option<i64>,
        #[case] expected_message: &str,
    ) {
        // GIVEN: a catalog response with an invalid table identity or latest version.
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            actual_table_uuid,
            latest_version,
            vec![],
        ));
        let table_root = url::Url::parse("file:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));

        // WHEN: the caller requests winning history.
        let result = committer.get_winning_commits(&engine, &table_root, 1);

        // THEN: the response fails with the expected error classification and diagnostic source.
        if latest_version.is_some_and(|version| version < 0) {
            let delta_kernel::Error::Delta(error) = result.as_ref().unwrap_err() else {
                panic!("expected an invalid-version Delta error, got: {result:?}");
            };
            assert!(error.source().unwrap().is::<std::num::TryFromIntError>());
        } else {
            assert!(matches!(
                &result,
                Err(delta_kernel::Error::Kernel(error))
                    if matches!(error.without_backtrace(), DeltaError::CatalogError { .. })
            ));
            if actual_table_uuid != "test-table-id" {
                let message = result.as_ref().unwrap_err().to_string();
                assert!(message.contains("expected 'test-table-id'"));
                assert!(message.contains(&format!("found '{actual_table_uuid}'")));
            }
        }
        test_utils::assert_result_error_with_message(result, expected_message);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[should_panic(expected = "engine storage panicked")]
    async fn engine_storage_panics_are_not_translated_into_catalog_errors() {
        // GIVEN: valid catalog history that requires LIST through a panicking engine.
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response =
            Some(catalog_table_response("test-table-id", Some(1), vec![]));
        let table_root = Url::parse("memory:///table/").unwrap();
        let engine = PanickingStorageEngine(SyncEngine::in_memory());

        // WHEN: discovery requests the missing published history.
        // THEN: the engine panic escapes instead of becoming a catalog error.
        let _ = committer.get_winning_commits(&engine, &table_root, 1);
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_future_construction_panics_return_errors(
        #[values(false, true)] read_history: bool,
    ) {
        // GIVEN: an allowed client implementation panics before it returns its future.
        let tmp_dir = tempfile::tempdir().unwrap();
        let root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir_all(tmp_dir.path().join("_delta_log/_staged_commits")).unwrap();
        let committer = UCCommitter::new(
            Arc::new(MockCatalogClient {
                panic_on_construction: true,
                ..Default::default()
            }),
            "test-table-id",
            TableIdentifier::new("catalog", "schema", "table"),
        );
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        // WHEN: the committer constructs a client future during submission or history discovery.
        let result = if read_history {
            committer.get_winning_commits(&engine, &root, 1).map(|_| ())
        } else {
            commit_with_style(
                &committer,
                &engine,
                CommitStyle::Imperative,
                catalog_managed_commit_metadata(root, 1),
            )
            .map(|_| ())
        };

        // THEN: construction stays inside the same panic boundary as polling the future.
        assert!(matches!(
            &result,
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::Generic(_))
        ));
        test_utils::assert_result_error_with_message(
            result,
            concat!(
                "UCCommitter catalog call panicked (requires a multi-threaded tokio runtime): ",
                "Catalog future construction panicked"
            ),
        );
    }

    #[test]
    fn create_conflict_returns_invalid_state_without_reading_history() {
        let committer = test_committer();
        let root = url::Url::parse("file:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        assert!(matches!(
            committer.get_winning_commits(&engine, &root, 0),
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::InvalidTransactionState(_))
        ));
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            0
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unsupported_history_is_not_wrapped_as_catalog_error() {
        let committer = test_committer();
        let root = Url::parse("memory:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        assert!(matches!(
            committer.get_winning_commits(&engine, &root, 1),
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::Unsupported(_))
        ));
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            1
        );
    }

    #[test]
    fn winning_history_without_runtime_returns_error_before_catalog_read() {
        let committer = test_committer();
        let root = Url::parse("memory:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        test_utils::assert_result_error_with_message(
            committer.get_winning_commits(&engine, &root, 1),
            "UCCommitter may only be used within a tokio runtime",
        );
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            0
        );
    }

    #[rstest]
    #[case::unavailable(ClientError::ServiceUnavailable("Read failed".into()))]
    #[case::missing_table(ClientError::TableNotFound("table".into()))]
    #[case::authentication(ClientError::AuthenticationFailed)]
    #[tokio::test(flavor = "multi_thread")]
    async fn failed_discovery_can_be_retried_without_resubmitting_the_commit(
        #[case] client_error: ClientError,
    ) {
        // GIVEN: complete catalog history and a read that fails once.
        let root = Url::parse("memory:///table/").unwrap();
        let committer = test_committer();
        let expected_error = std::mem::discriminant(&client_error);
        *committer.table_client.history.lock().unwrap() = MockHistory {
            response: Some(catalog_table_response(
                "test-table-id",
                Some(1),
                vec![staged_commit(1)],
            )),
            error: Some(client_error),
        };
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));

        // WHEN: the first catalog read fails.
        let result = committer.get_winning_commits(&engine, &root, 1);

        // THEN: the catalog error preserves the original client error as its source.
        let error = result.as_ref().unwrap_err();
        let source = error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<ClientError>()
            .unwrap();
        assert_eq!(std::mem::discriminant(source), expected_error);
        assert!(matches!(
            error,
            delta_kernel::Error::Kernel(inner)
                if matches!(inner.without_backtrace(), DeltaError::CatalogError { .. })
        ));
        test_utils::assert_result_error_with_message(result, "UC commit-history read failed");

        // WHEN: the caller retries fetching the history.
        let first = committer.get_winning_commits(&engine, &root, 1).unwrap();

        // THEN: the retry returns the original winning history.
        assert_eq!(first.end_version(), 1);

        // GIVEN: the catalog advances after the first successful fetch.
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(2),
            vec![staged_commit(1), staged_commit(2)],
        ));

        // WHEN: the caller explicitly refreshes its winning history.
        let refreshed = committer.get_winning_commits(&engine, &root, 1).unwrap();

        // THEN: each fetch reaches the catalog and none submits transaction actions.
        assert_eq!(refreshed.end_version(), 2);
        assert_eq!(
            committer.table_client.history_calls.load(Ordering::SeqCst),
            3
        );
        assert!(committer.table_client.requests.lock().unwrap().is_empty());
    }

    #[rstest]
    #[case::absolute_location("file:///other-table/_delta_log/00000000000000000001.json")]
    #[case::parent_location("../00000000000000000001.json")]
    #[tokio::test(flavor = "multi_thread")]
    async fn winning_history_rejects_invalid_locations(#[case] file_name: &str) {
        let committer = test_committer();
        committer.table_client.history.lock().unwrap().response = Some(catalog_table_response(
            "test-table-id",
            Some(1),
            vec![Commit::new(1, 0, file_name, 1, 0)],
        ));
        let table_root = url::Url::parse("file:///table/").unwrap();
        let engine = CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory()));
        assert!(matches!(
            committer.get_winning_commits(&engine, &table_root, 1),
            Err(delta_kernel::Error::Kernel(error))
                if matches!(error.without_backtrace(), DeltaError::InvalidLogPath(_)),
        ));
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_0_writes_published_commit(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = catalog_managed_commit_metadata(table_root.clone(), 0);
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        // Create the _delta_log directory
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        let result = commit_with_style(&committer, &engine, style, commit_metadata).unwrap();
        match result {
            CommitResponse::Committed { file_meta } => {
                assert!(
                    file_meta
                        .location
                        .as_str()
                        .ends_with("00000000000000000000.json"),
                    "expected published path for version 0, got: {}",
                    file_meta.location
                );
                let commit_path = tmp_dir.path().join("_delta_log/00000000000000000000.json");
                let stored_size = fs::metadata(&commit_path).unwrap().len();
                assert!(file_meta.size > 0);
                assert_eq!(file_meta.size, stored_size);
                assert_eq!(
                    fs::read_to_string(commit_path).unwrap(),
                    "{\"test\":\"value\"}\n"
                );
            }
            CommitResponse::Conflict { .. } => {
                panic!("expected Committed for version 0, got Conflict")
            }
        }
        assert!(committer.table_client.requests.lock().unwrap().is_empty());
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test(flavor = "multi_thread")]
    async fn commit_version_non_zero_writes_staged_commit_and_ratifies(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        fs::create_dir_all(tmp_dir.path().join("_delta_log/_staged_commits")).unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        let response = commit_with_values(
            &committer,
            &engine,
            style,
            catalog_managed_commit_metadata(table_root, 1),
            &["first", "second"],
        )
        .unwrap();
        let CommitResponse::Committed { file_meta } = response else {
            panic!("expected a committed response");
        };
        assert!(file_meta.location.as_str().contains("/_staged_commits/"));
        assert_eq!(
            fs::read_to_string(file_meta.location.to_file_path().unwrap()).unwrap(),
            "{\"test\":\"first\"}\n{\"test\":\"second\"}\n"
        );
        assert_eq!(
            file_meta.size,
            fs::metadata(file_meta.location.to_file_path().unwrap())
                .unwrap()
                .len()
        );

        let requests = committer.table_client.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.table_uuid(), Some("test-table-id"));
        let staged = request.staged_commit().unwrap();
        assert_eq!(staged.version, 1);
        assert_eq!(staged.timestamp, 0);
        assert_eq!(staged.file_size, file_meta.size as i64);
        assert_eq!(staged.file_modification_timestamp, file_meta.last_modified);
        assert_eq!(
            staged.file_name,
            staged_commit_file_name(&file_meta.location).unwrap()
        );
    }

    #[rstest]
    #[case::io(false)]
    #[case::backtraced_io(true)]
    fn commit_version_0_preserves_write_error(#[case] with_backtrace: bool) {
        // GIVEN: valid catalog metadata and a write failure with an owned diagnostic source.
        let metadata = catalog_managed_commit_metadata(Url::parse("memory:///").unwrap(), 0);
        let committer = test_committer();
        let source = IoError::other("commit write failed");
        let original_source = from_ref(source.get_ref().unwrap());
        let error = DeltaError::IOError(source);
        let error = if with_backtrace {
            DeltaError::Backtraced {
                source: Box::new(error),
                backtrace: Box::new(Backtrace::force_capture()),
            }
        } else {
            error
        };

        // WHEN: the version-zero write fails before a commit response can be produced.
        let error = committer
            .commit_version_0(&metadata, |_| Err(error))
            .unwrap_err();

        // THEN: the public envelope preserves the I/O classification, source and backtrace.
        let Error::Kernel(error) = error else {
            panic!("expected a Kernel I/O error");
        };
        assert_eq!(
            matches!(&error, DeltaError::Backtraced { .. }),
            with_backtrace
        );
        let DeltaError::IOError(source) = error.without_backtrace() else {
            panic!("expected the original I/O failure, got {error:?}");
        };
        assert!(ptr_eq(source.get_ref().unwrap(), original_source));
        assert_eq!(source.to_string(), "commit write failed");
        assert!(committer.table_client.requests.lock().unwrap().is_empty());
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_0_conflict_when_file_exists(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        // Pre-create the commit file to trigger a conflict
        let delta_log = tmp_dir.path().join("_delta_log");
        fs::create_dir_all(&delta_log).unwrap();
        fs::write(delta_log.join("00000000000000000000.json"), "existing").unwrap();

        let commit_metadata = catalog_managed_commit_metadata(table_root, 0);
        let result = commit_with_style(&committer, &engine, style, commit_metadata).unwrap();
        assert!(
            matches!(result, CommitResponse::Conflict { version: 0 }),
            "expected Conflict for version 0 when file exists, got: {result:?}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_0_rejects_missing_catalog_managed_feature(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = CommitMetadata::new_unchecked(table_root, 0).unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        let err = commit_with_style(&committer, &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("catalogManaged"),
            "expected catalogManaged error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_0_rejects_missing_table_id(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        // Has features but missing io.unitycatalog.tableId in config
        let commit_metadata = CommitMetadata::new_unchecked_with(
            table_root,
            0,
            vec!["catalogManaged", "vacuumProtocolCheck"],
            vec!["catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"],
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        let err = commit_with_style(&committer, &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("io.unitycatalog.tableId"),
            "expected tableId error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_0_requires_valid_ict_enablement(
        #[case] style: CommitStyle,
        #[values(
            (None, false),
            (Some("true"), true),
            (Some("TRUE"), false),
            (Some("TrUe"), false),
            (Some("false"), false),
            (Some("FALSE"), false),
            (Some("invalid"), false),
        )]
        setting: (Option<&str>, bool),
    ) {
        // GIVEN: catalog-managed metadata has a possibly missing or malformed ICT setting.
        let (value, should_succeed) = setting;
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let mut properties = HashMap::from([(
            "io.unitycatalog.tableId".to_string(),
            "test-table-id".to_string(),
        )]);
        if let Some(value) = value {
            properties.insert(
                ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY.key().to_string(),
                value.to_string(),
            );
        }
        let commit_metadata = CommitMetadata::new_unchecked_with(
            table_root,
            0,
            vec!["catalogManaged", "vacuumProtocolCheck"],
            vec!["catalogManaged", "inCommitTimestamp", "vacuumProtocolCheck"],
            properties,
        )
        .unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        // WHEN: either commit API validates the catalog-managed state.
        let result = commit_with_style(&committer, &engine, style, commit_metadata);

        // THEN: all enabled spellings succeed; absent, disabled, and invalid values fail.
        if should_succeed {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("enableInCommitTimestamps"),
                "expected ICT enablement error, got: {error}"
            );
            if let Some(expected_cause) =
                value.and_then(|value| ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY.parse(value).err())
            {
                let Error::Kernel(DeltaError::InvalidTableProperty { source }) = &error else {
                    panic!("expected a typed property error, got: {error:?}");
                };
                let context = source.downcast_ref::<TablePropertyError>().unwrap();
                assert_eq!(context.key, ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY.key());
                assert_eq!(Some(context.value.as_str()), value);
                let actual = context.source.as_ref().source().unwrap();
                let expected = expected_cause.source().unwrap();
                assert!(actual.is::<InvalidBoolean>());
                assert!(expected.is::<InvalidBoolean>());
                assert_eq!(actual.to_string(), expected.to_string());
            }
            assert_eq!(
                fs::read_dir(tmp_dir.path().join("_delta_log"))
                    .unwrap()
                    .count(),
                0
            );
            assert!(committer.table_client.requests.lock().unwrap().is_empty());
        }
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_non_zero_rejects_non_catalog_managed_table(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        // Version >= 1 but without catalogManaged feature (simulates downgrade attempt)
        let commit_metadata = CommitMetadata::new_unchecked(table_root, 1).unwrap();
        let committer = test_committer();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        let err = commit_with_style(&committer, &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("catalogManaged"),
            "expected catalogManaged error, got: {err}"
        );
    }

    // A default `#[tokio::test]` is a current-thread runtime. `block_in_place` would panic there,
    // so the committer must reject the flavor with an error instead.
    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    #[tokio::test]
    async fn commit_version_non_zero_rejects_current_thread_runtime(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = catalog_managed_commit_metadata(table_root, 1);
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        fs::create_dir_all(tmp_dir.path().join("_delta_log")).unwrap();

        let err =
            commit_with_style(&test_committer(), &engine, style, commit_metadata).unwrap_err();
        assert!(
            matches!(&err, Error::Kernel(error) if matches!(error.without_backtrace(), DeltaError::Generic(_)))
        );
        assert!(
            err.to_string().contains("multi-threaded"),
            "expected a multi-threaded-runtime error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_non_zero_rejects_protocol_change(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = catalog_managed_commit_metadata(table_root, 1).with_protocol_change();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        let err =
            commit_with_style(&test_committer(), &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("table protocol"),
            "expected protocol change error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_non_zero_rejects_metadata_change(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = catalog_managed_commit_metadata(table_root, 1).with_metadata_change();
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        let err =
            commit_with_style(&test_committer(), &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("table metadata"),
            "expected metadata change error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_non_zero_rejects_clustering_change(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata =
            catalog_managed_commit_metadata(table_root, 1).with_domain_change("delta.clustering");
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        let err =
            commit_with_style(&test_committer(), &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("clustering columns"),
            "expected clustering change error, got: {err}"
        );
    }

    #[rstest]
    #[case::imperative(CommitStyle::Imperative)]
    #[cfg_attr(
        feature = "declarative-plans",
        case::declarative(CommitStyle::Declarative)
    )]
    fn commit_version_non_zero_rejects_mismatched_table_id(#[case] style: CommitStyle) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let commit_metadata = catalog_managed_commit_metadata(table_root, 1);
        // Committer initialized with a different table ID than what's in the metadata.
        let committer = UCCommitter::new(
            Arc::new(MockCatalogClient::default()),
            "different-table-id",
            TableIdentifier::new("test_catalog", "test_schema", "test_table"),
        );
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();

        let err = commit_with_style(&committer, &engine, style, commit_metadata).unwrap_err();
        assert!(
            err.to_string().contains("table ID mismatch"),
            "expected table ID mismatch error, got: {err}"
        );
    }

    fn staged_commit_url(table_root: &url::Url, version: Version) -> url::Url {
        table_root
            .join(&format!(
                "_delta_log/_staged_commits/{version:020}.uuid.json"
            ))
            .unwrap()
    }

    fn published_commit_url(table_root: &url::Url, version: Version) -> url::Url {
        table_root
            .join(&format!("_delta_log/{version:020}.json"))
            .unwrap()
    }

    #[tokio::test]
    async fn test_publish() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_root = url::Url::from_directory_path(tmp_dir.path()).unwrap();
        let staged_dir = tmp_dir.path().join("_delta_log/_staged_commits");
        let versions = [10u64, 11, 12];

        // ===== GIVEN =====
        // Create catalog commits
        let catalog_commits: Vec<CatalogCommit> = versions
            .into_iter()
            .map(|v| {
                CatalogCommit::new_unchecked(
                    v,
                    staged_commit_url(&table_root, v),
                    published_commit_url(&table_root, v),
                )
            })
            .collect();

        // Write staged commit files to disk
        fs::create_dir_all(&staged_dir).unwrap();
        for commit in &catalog_commits {
            let path = commit.location().to_file_path().unwrap();
            fs::write(&path, format!("version: {}", commit.version())).unwrap();
        }

        // Write 10.json file to disk (should be skipped, not error)
        let existing_published = published_commit_url(&table_root, 10)
            .to_file_path()
            .unwrap();
        fs::create_dir_all(existing_published.parent().unwrap()).unwrap();
        fs::write(&existing_published, "version: 10").unwrap();

        // ===== WHEN =====
        let publish_metadata = PublishMetadata::try_new(12, catalog_commits).unwrap();
        let committer = UCCommitter::new(
            Arc::new(MockCatalogClient::default()),
            "testUcTableId",
            TableIdentifier::new("test_catalog", "test_schema", "test_table"),
        );
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        committer.publish(&engine, publish_metadata).unwrap();

        // ===== THEN =====
        for v in versions {
            let path = published_commit_url(&table_root, v).to_file_path().unwrap();
            assert!(path.exists());
            assert_eq!(fs::read_to_string(&path).unwrap(), format!("version: {v}"));
        }
    }
}
